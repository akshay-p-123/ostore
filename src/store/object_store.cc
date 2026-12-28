#include "store/object_store.h"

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

Entry entry_for(std::uint64_t file, const FoundRecord& record) {
    if (record.change.removed) return {record.change.number, std::nullopt};
    return {record.change.number, Location{file, record.range}};
}

}  // namespace

ObjectStore::~ObjectStore() = default;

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

    std::unique_ptr<ObjectStore> store(new ObjectStore());
    store->metadata_ = std::move(*metadata);
    std::map<std::uint64_t, data::ScanResult> scans;
    std::uint64_t highest = 0;
    for (const auto number : *numbers) {
        highest = std::max(highest, number);
        auto file = data::open_file(directory, file_name(number));
        if (!file) return std::unexpected(file.error());
        const auto size = (*file)->size();
        if (!size) return std::unexpected(size.error());
        auto scan = data::scan(**file);
        auto opened = RecordFile::open(std::move(*file));
        if (!scan || !opened) {
            // Its objects cannot be checked, so a GET for one of them returns an error.
            store->problems_.push_back(
                {Problem::Kind::unreadable_file, number, {0, *size}, std::nullopt});
            continue;
        }
        scans.emplace(number, std::move(*scan));
        store->files_.emplace(number, std::move(*opened));
    }
    if (auto restored = store->restore(scans); !restored) {
        return std::unexpected(restored.error());
    }

    // Old files take no more changes, because their last flush may have failed.
    const auto next = store->metadata_->next_file(highest);
    if (!next) return std::unexpected(next.error());
    auto file = system.create_file(directory, file_name(*next));
    if (!file) return std::unexpected(file.error());
    auto created = RecordFile::create(std::move(*file), random_id());
    if (!created) return std::unexpected(created.error());
    store->files_.emplace(*next, std::move(*created));
    store->current_ = *next;
    store->last_change_ = first_change(*next);
    return store;
}

Result<void> ObjectStore::restore(const std::map<std::uint64_t, data::ScanResult>& scans) {
    // Only the last change to each name matters.
    std::map<std::string_view, Entry> last;
    for (const auto& [file, scan] : scans) {
        for (const auto& record : scan.records) {
            const auto entry = entry_for(file, record);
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
    unlocked_.wait(lock, [&] { return !locked_.contains(name); });
    const auto locked = locked_.emplace(name).first;
    lock.unlock();

    const FoundRecord record{{++last_change_, std::string(name), removed}, {}};
    auto result = [&]() -> Result<void> {
        const auto range = files_.at(current_)->append(record.change, bytes);
        if (!range) return std::unexpected(range.error());
        return metadata_->save(name, entry_for(current_, {record.change, *range}));
    }();

    lock.lock();
    locked_.erase(locked);
    unlocked_.notify_all();
    return result;
}

Result<std::optional<std::vector<std::byte>>> ObjectStore::get(std::string_view name) const {
    if (name.empty()) return std::unexpected(Error{ErrorCode::invalid, "the name is empty"});
    const auto entry = metadata_->get(name);
    if (!entry) return std::unexpected(entry.error());
    if (!*entry || !(*entry)->location) return std::nullopt;
    const auto& location = *(*entry)->location;
    const auto file = files_.find(location.file);
    if (file == files_.end()) {
        const auto message = file_name(location.file) + " is missing or its start is damaged";
        return std::unexpected(Error{ErrorCode::corrupt, message});
    }
    auto bytes = file->second->read(location.range, {0, location.range.size});
    if (!bytes) return std::unexpected(bytes.error());
    return std::move(*bytes);
}

}  // namespace ostore::store
