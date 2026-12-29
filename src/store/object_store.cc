#include "store/object_store.h"

#include <algorithm>
#include <charconv>
#include <filesystem>
#include <random>
#include <system_error>
#include <utility>

namespace ostore::store {
namespace {

using data::Error;
using data::ErrorCode;
using data::FoundRecord;
using data::Range;
using data::RecordFile;
using data::Result;
using metadata::Entry;
using metadata::Location;

constexpr auto kMetadata = "metadata";
constexpr std::string_view kSuffix = ".data";

std::string file_name(std::uint64_t number) {
    return std::to_string(number).append(kSuffix);
}

// The numbers of the data files in this directory. Skips anything else.
Result<std::vector<std::uint64_t>> list_files(const std::string& directory) {
    std::vector<std::uint64_t> numbers;
    std::error_code error;
    std::filesystem::directory_iterator entry(directory, error);
    for (; !error && entry != std::filesystem::directory_iterator(); entry.increment(error)) {
        const auto name = entry->path().filename().string();
        std::uint64_t number = 0;
        std::from_chars(name.data(), name.data() + name.size(), number);
        if (number != 0 && name == file_name(number)) numbers.push_back(number);
    }
    if (error) {
        return std::unexpected(Error{ErrorCode::io, "list " + directory + ": " + error.message()});
    }
    return numbers;
}

// Numbers from a later file are always higher, even than those of records that can no longer be
// read. A file of 1 GiB holds fewer than 2^32 records, because each takes at least 4 KiB.
std::uint64_t first_change(std::uint64_t file) { return file << 32; }

std::uint64_t random_id() {
    std::random_device random;
    return std::uint64_t{random()} << 32 | random();
}

Entry entry_for(std::uint64_t file, const data::Change& change, Range range) {
    if (change.removed) return {change.number, std::nullopt};
    return {change.number, Location{file, range}};
}

}  // namespace

ObjectStore::ObjectStore(std::string directory, System system)
    : directory_(std::move(directory)), system_(std::move(system)) {}

ObjectStore::~ObjectStore() {
    if (!finisher_.joinable()) return;
    {
        std::lock_guard lock(mutex_);
        closing_ = true;
        changed_.notify_all();
    }
    finisher_.join();
}

Result<std::unique_ptr<ObjectStore>> ObjectStore::open(const std::string& directory,
                                                       System system) {
    const auto numbers = list_files(directory);
    if (!numbers) return std::unexpected(numbers.error());
    if (auto made = data::create_directory(directory, kMetadata); !made) {
        return std::unexpected(made.error());
    }
    // Data files are only made after the metadata, so if there are any, it must be there too.
    auto metadata = metadata::MetadataStore::open(directory + "/" + kMetadata, numbers->empty(),
                                                  system.env);
    if (!metadata) return std::unexpected(metadata.error());

    std::unique_ptr<ObjectStore> store(new ObjectStore(directory, std::move(system)));
    store->metadata_ = std::move(*metadata);
    std::map<std::uint64_t, data::ScanResult> scans;
    std::uint64_t highest = 0;
    for (const auto number : *numbers) {
        highest = std::max(highest, number);
        auto file = data::open_file(directory, file_name(number));
        if (!file) return std::unexpected(file.error());
        const auto size = (*file)->size();
        if (!size) return std::unexpected(size.error());
        const auto finished = store->metadata_->is_finished(number);
        if (!finished) return std::unexpected(finished.error());
        auto scan = *finished ? data::ScanResult() : data::scan(**file);
        auto opened = RecordFile::open(std::move(*file));
        if (!scan || !opened) {
            // Its objects cannot be checked, so a GET for one of them returns an error.
            store->problems_.push_back(
                {Problem::Kind::unreadable_file, number, {0, *size}, std::nullopt});
            continue;
        }
        if (!*finished) scans.emplace(number, std::move(*scan));
        store->files_.emplace(number, DataFile{number, std::move(*opened), 0});
    }
    if (auto restored = store->restore(scans); !restored) {
        return std::unexpected(restored.error());
    }

    // Old files take no more changes, because their last flush may have failed.
    auto current = store->create_file(highest);
    if (!current) return std::unexpected(current.error());
    store->current_ = &store->files_.emplace(current->number, std::move(*current)).first->second;

    // Making that file also saved every restored location outside the log. A file with problems
    // stays unmarked, so that they are found again on every start.
    for (const auto& [number, scan] : scans) {
        const auto in_file = [&](const Problem& problem) { return problem.file == number; };
        if (scan.read_error || std::ranges::any_of(store->problems_, in_file)) continue;
        if (auto marked = store->metadata_->mark_finished(number); !marked) {
            return std::unexpected(marked.error());
        }
    }
    store->finisher_ = std::thread([&store = *store] { store.finish_files(); });
    return store;
}

Result<ObjectStore::DataFile> ObjectStore::create_file(std::uint64_t highest) {
    const auto number = metadata_->next_file(highest);
    if (!number) return std::unexpected(number.error());
    auto file = system_.create_file(directory_, file_name(*number));
    if (!file) return std::unexpected(file.error());
    auto records = RecordFile::create(std::move(*file), random_id(), system_.file_size_limit);
    if (!records) return std::unexpected(records.error());
    return DataFile{*number, std::move(*records), first_change(*number)};
}

Result<void> ObjectStore::restore(const std::map<std::uint64_t, data::ScanResult>& scans) {
    // Only the last change to each name matters.
    std::map<std::string_view, Entry> last;
    for (const auto& [file, scan] : scans) {
        for (const auto& record : scan.records) {
            const auto entry = entry_for(file, record.change, record.range);
            const auto [found, added] = last.try_emplace(record.change.name, entry);
            if (!added && found->second.change < entry.change) found->second = entry;
        }
    }
    for (const auto& [name, entry] : last) {
        const auto saved = metadata_->get(name);
        if (!saved) return std::unexpected(saved.error());
        if (*saved && (*saved)->change >= entry.change) continue;
        if (auto restored = metadata_->save(name, entry); !restored) return restored;
    }

    for (const auto& [file, scan] : scans) {
        for (const auto& [range, record] : scan.suspects) {
            if (!record) {
                problems_.push_back({Problem::Kind::suspect, file, range, std::nullopt});
                continue;
            }
            const auto saved = metadata_->get(record->change.name);
            if (!saved) return std::unexpected(saved.error());
            const auto change = *saved ? (*saved)->change : 0;
            if (change > record->change.number) continue;  // replaced or deleted since
            // A location is saved only once the object is complete, so it was damaged later.
            const auto kind = change == record->change.number ? Problem::Kind::damaged
                                                              : Problem::Kind::suspect;
            problems_.push_back({kind, file, range, record->change.name});
        }
    }
    return {};
}

Result<void> ObjectStore::put(std::string_view name, std::span<const std::byte> bytes) {
    return change(name, false, bytes);
}

Result<void> ObjectStore::remove(std::string_view name) { return change(name, true, {}); }

Result<void> ObjectStore::change(std::string_view name, bool removed,
                                 std::span<const std::byte> bytes) {
    if (name.empty()) return std::unexpected(Error{ErrorCode::invalid, "the name is empty"});
    // One change to a name at a time. Otherwise the one with the lower number could be saved
    // last, and a restore would then choose the other.
    std::unique_lock lock(mutex_);
    changed_.wait(lock, [&] { return !locked_.contains(name); });
    const auto locked = locked_.emplace(name).first;

    Result<void> result;
    while (true) {
        changed_.wait(lock, [&] { return !replacing_; });
        DataFile& file = *current_;
        const data::Change change{++file.last_change, std::string(name), removed};
        ++file.changing;
        lock.unlock();
        result = append_and_save(change, bytes, file);
        lock.lock();
        --file.changing;
        changed_.notify_all();

        const auto code = result ? std::nullopt : std::optional(result.error().code);
        if (code == ErrorCode::full) {
            // Another change may have replaced the file already.
            changed_.wait(lock, [&] { return !replacing_; });
            if (current_ == &file) result = replace_current(lock);
            if (result || current_ != &file) continue;
        } else if (code && code != ErrorCode::invalid) {
            file.failed = true;
        }
        break;
    }
    locked_.erase(locked);
    changed_.notify_all();
    return result;
}

Result<void> ObjectStore::append_and_save(const data::Change& change,
                                          std::span<const std::byte> bytes, DataFile& file) {
    const auto range = file.records->append(change, bytes);
    if (!range) return std::unexpected(range.error());
    return metadata_->save(change.name, entry_for(file.number, change, *range));
}

Result<void> ObjectStore::replace_current(std::unique_lock<std::mutex>& lock) {
    DataFile& old = *current_;
    replacing_ = true;
    lock.unlock();
    auto made = create_file(old.number);
    lock.lock();
    replacing_ = false;
    changed_.notify_all();
    if (!made) return std::unexpected(made.error());
    const auto number = made->number;
    current_ = &files_.emplace(number, std::move(*made)).first->second;
    full_.push_back(&old);
    return {};
}

void ObjectStore::finish_files() {
    // A change in progress may still save its location.
    const auto is_ready = [](const DataFile* file) { return file->changing == 0; };
    std::unique_lock lock(mutex_);
    while (true) {
        changed_.wait(lock, [&] { return closing_ || std::ranges::any_of(full_, is_ready); });
        std::vector<std::uint64_t> ready;
        for (const auto* file : full_) {
            if (is_ready(file) && !file->failed) ready.push_back(file->number);
        }
        std::erase_if(full_, is_ready);
        if (ready.empty()) {
            if (closing_) return;
            continue;
        }
        lock.unlock();
        // If this fails, the files are scanned on the next start.
        if (metadata_->save_outside_log()) {
            for (const auto number : ready) {
                if (!metadata_->mark_finished(number)) break;
            }
        }
        lock.lock();
    }
}

Result<std::optional<std::vector<std::byte>>> ObjectStore::get(std::string_view name) const {
    if (name.empty()) return std::unexpected(Error{ErrorCode::invalid, "the name is empty"});
    const auto entry = metadata_->get(name);
    if (!entry) return std::unexpected(entry.error());
    if (!*entry || !(*entry)->location) return std::nullopt;
    const auto& location = *(*entry)->location;
    const RecordFile* file = nullptr;
    {
        std::lock_guard lock(mutex_);
        const auto found = files_.find(location.file);
        if (found != files_.end()) file = found->second.records.get();
    }
    if (file == nullptr) {
        const auto message = file_name(location.file) + " is missing or its start is damaged";
        return std::unexpected(Error{ErrorCode::corrupt, message});
    }
    auto bytes = file->read(location.range, {0, location.range.size});
    if (!bytes) return std::unexpected(bytes.error());
    return std::move(*bytes);
}

}  // namespace ostore::store
