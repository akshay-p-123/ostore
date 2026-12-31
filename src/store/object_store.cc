#include "store/object_store.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <limits>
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
std::uint64_t file_of(std::uint64_t change) { return change >> 32; }

std::uint64_t random_id() {
    std::random_device random;
    return std::uint64_t{random()} << 32 | random();
}

// Where the part is in an object of this size. Its size is 0 if it has none of the object's bytes.
Range range_of(const Part& part, std::uint64_t object_size) {
    if (const auto* last = std::get_if<Last>(&part)) {
        const auto count = std::min(last->count, object_size);
        return {object_size - count, count};
    }
    const auto& [first, last] = std::get<FromTo>(part);
    if (first >= object_size || last < first) return {0, 0};
    return {first, std::min(last, object_size - 1) - first + 1};
}

Entry entry_for(std::uint64_t file, const data::Change& change, Range range) {
    if (change.removed) return {change.number, std::nullopt};
    return {change.number, Location{file, range, change.etag}};
}

}  // namespace

ObjectStore::ObjectStore(std::string directory, System system)
    : directory_(std::move(directory)), system_(std::move(system)) {}

ObjectStore::~ObjectStore() {
    {
        std::lock_guard lock(mutex_);
        closing_ = true;
        closing_changed_.notify_all();
    }
    // This must end first. A copy that is saved in a file after the file was marked as finished
    // could not be found again if RocksDB lost its location.
    if (reclaimer_.joinable()) reclaimer_.join();
    if (!finisher_.joinable()) return;
    {
        std::lock_guard lock(mutex_);
        full_.push_back(current_);
        if (copies_ != nullptr) full_.push_back(copies_);
        all_full_ = true;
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
        auto file = store->system_.open_file(directory, file_name(number));
        if (!file) return std::unexpected(file.error());
        const auto size = (*file)->size();
        if (!size) return std::unexpected(size.error());
        const auto finished = store->metadata_->is_finished(number);
        if (!finished) return std::unexpected(finished.error());
        // The scan can read bytes that were written before the program stopped, but never flushed.
        // Flush them first: a saved location must point to bytes that survive a power failure.
        auto scan = *finished ? data::ScanResult()
                              : (*file)->flush().and_then([&] { return data::scan(**file); });
        auto opened = RecordFile::open(std::move(*file));
        if (!scan || !opened) {
            // Its objects cannot be checked, so a GET for one of them returns an error.
            store->problems_.push_back(
                {Problem::Kind::unreadable_file, number, {0, *size}, std::nullopt});
            if (!*finished) store->unknown_copies_ = true;
            continue;
        }
        if (!*finished) scans.emplace(number, std::move(*scan));
        DataFile added{number, std::move(*opened), 0};
        added.finished = *finished;
        store->files_.emplace(number, std::move(added));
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
        if (scan.read_error || std::ranges::any_of(store->problems_, in_file)) {
            // Copies have numbers from other files, and are never in a file with other records.
            const auto is_own = [&](const FoundRecord& record) {
                return file_of(record.change.number) == number;
            };
            const auto is_own_suspect = [&](const auto& suspect) {
                return suspect.record && is_own(*suspect.record);
            };
            if (std::ranges::none_of(scan.records, is_own) &&
                std::ranges::none_of(scan.suspects, is_own_suspect)) {
                store->unknown_copies_ = true;
            }
            continue;
        }
        if (auto marked = store->metadata_->mark_finished(number); !marked) {
            return std::unexpected(marked.error());
        }
        store->files_.at(number).finished = true;
    }
    store->finisher_ = std::thread([&store = *store] { store.finish_files(); });
    store->reclaimer_ = std::thread([&store = *store] { store.reclaim_when_full(); });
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
            if (!added && found->second.change <= entry.change) found->second = entry;
        }
    }
    for (const auto& [name, entry] : last) {
        const auto saved = metadata_->get(name);
        if (!saved) return std::unexpected(saved.error());
        if (*saved && (*saved)->change > entry.change) continue;
        // With the same number, this is the saved object itself or a copy of it. The copy may not
        // have been flushed. It must have been if the original was deleted, so use it only then.
        if (*saved && (*saved)->change == entry.change &&
            (!(*saved)->location || files_.contains((*saved)->location->file))) {
            continue;
        }
        // RocksDB holds all there is to know about a deletion, so only an object needs a copy.
        const auto restored = entry.location ? restore_object(std::string(name), entry)
                                             : metadata_->save(name, entry);
        if (!restored) return restored;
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
            // An unfinished copy of an object that is still in its old place does no harm.
            const auto& location = *saved ? (*saved)->location : std::nullopt;
            if (change == record->change.number && location && location->file != file &&
                files_.contains(location->file)) {
                continue;
            }
            // A location is saved only once the object is complete, so it was damaged later.
            const auto kind = change == record->change.number ? Problem::Kind::damaged
                                                              : Problem::Kind::suspect;
            problems_.push_back({kind, file, range, record->change.name});
        }
    }
    return {};
}

Result<void> ObjectStore::restore_object(const std::string& name, const Entry& entry) {
    // The bytes may be only in memory. If a flush of them failed before the program stopped, Linux
    // no longer tries to save them, and a later flush reports success without doing so. Only bytes
    // that this run has written and flushed itself are certain to be on the disk.
    const auto& [file, range, etag] = *entry.location;
    const auto bytes = files_.at(file).records->read(range, {0, range.size});
    if (!bytes) return std::unexpected(bytes.error());
    while (true) {
        if (copies_ == nullptr) {
            auto made = create_file(files_.rbegin()->first);
            if (!made) return std::unexpected(made.error());
            const auto number = made->number;
            copies_ = &files_.emplace(number, std::move(*made)).first->second;
        }
        copies_->copied.insert(name);
        // The copy keeps its number, because it is not a new change.
        const auto copy = copies_->records->append({entry.change, name, etag}, *bytes);
        if (copy) return metadata_->save(name, {entry.change, Location{copies_->number, *copy, etag}});
        if (copy.error().code != ErrorCode::full) return std::unexpected(copy.error());
        full_.push_back(copies_);
        copies_ = nullptr;
    }
}

Result<void> ObjectStore::put(std::string_view name, std::span<const std::byte> bytes,
                              std::string_view etag) {
    const std::string one(name);
    return change(std::span(&one, 1), false, bytes, etag);
}

Result<void> ObjectStore::remove(std::string_view name) {
    const std::string one(name);
    return change(std::span(&one, 1), true, {}, {});
}

Result<void> ObjectStore::remove_all(std::span<const std::string> names) {
    std::vector<std::string> different(names.begin(), names.end());
    std::ranges::sort(different);
    const auto repeated = std::ranges::unique(different);
    different.erase(repeated.begin(), repeated.end());
    if (different.empty()) return {};
    return change(different, true, {}, {});
}

Result<void> ObjectStore::change(std::span<const std::string> names, bool removed,
                                 std::span<const std::byte> bytes, std::string_view etag) {
    if (std::ranges::contains(names, "")) {
        return std::unexpected(Error{ErrorCode::invalid, "the name is empty"});
    }
    // One change to a name at a time. Otherwise the one with the lower number could be saved
    // last, and a restore would then choose the other. All names are locked in one step: a call
    // that held some while it waited for others could wait forever for a call that does the same.
    const auto is_locked = [&](const std::string& name) { return locked_.contains(name); };
    std::unique_lock lock(mutex_);
    changed_.wait(lock, [&] { return std::ranges::none_of(names, is_locked); });
    locked_.insert(names.begin(), names.end());

    Result<void> result;
    while (true) {
        changed_.wait(lock, [&] { return !replacing_; });
        DataFile& file = *current_;
        const auto number = file.number;
        std::vector<data::Record> records;
        records.reserve(names.size());
        for (const auto& name : names) {
            records.push_back({{++file.last_change, name, std::string(etag), removed}, bytes});
        }
        ++file.changing;
        lock.unlock();
        result = append_and_save(records, file);
        lock.lock();
        --file.changing;
        changed_.notify_all();

        const auto code = result ? std::nullopt : std::optional(result.error().code);
        if (code == ErrorCode::full) {
            // Another change may have replaced the file already. It may even be deleted by now, so
            // `file` must not be used here.
            changed_.wait(lock, [&] { return !replacing_; });
            if (current_->number == number) result = replace_current(lock);
            if (result || current_->number != number) continue;
        } else if (code && code != ErrorCode::invalid) {
            file.failed = true;
        }
        break;
    }
    for (const auto& name : names) locked_.erase(name);
    changed_.notify_all();
    return result;
}

Result<void> ObjectStore::append_and_save(std::span<const data::Record> records, DataFile& file) {
    const auto ranges = file.records->append(records);
    if (!ranges) return std::unexpected(ranges.error());
    std::vector<std::pair<std::string, Entry>> entries;
    entries.reserve(records.size());
    for (std::size_t i = 0; i < records.size(); ++i) {
        const auto& change = records[i].change;
        entries.emplace_back(change.name, entry_for(file.number, change, (*ranges)[i]));
    }
    return metadata_->save(entries);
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
        changed_.wait(lock, [&] { return all_full_ || std::ranges::any_of(full_, is_ready); });
        std::vector<std::uint64_t> ready;
        for (const auto* file : full_) {
            if (is_ready(file) && !file->failed) ready.push_back(file->number);
        }
        std::erase_if(full_, is_ready);
        if (ready.empty()) {
            if (all_full_) return;
            continue;
        }
        lock.unlock();
        // If this fails, the files are scanned on the next start.
        std::size_t marked = 0;
        if (metadata_->save_outside_log()) {
            while (marked < ready.size() && metadata_->mark_finished(ready[marked])) ++marked;
        }
        lock.lock();
        for (std::size_t i = 0; i < marked; ++i) {
            auto& file = files_.at(ready[i]);
            file.finished = true;
            file.copied.clear();
        }
    }
}

void ObjectStore::reclaim_when_full() {
    using Clock = std::chrono::steady_clock;
    Clock::duration pause = system_.check_interval;
    std::unique_lock lock(mutex_);
    while (!closing_changed_.wait_for(lock, pause, [&] { return closing_; })) {
        lock.unlock();
        pause = system_.check_interval;
        const auto full = is_disk_full();
        Result<void> result;
        if (!full) {
            result = std::unexpected(full.error());
        } else if (*full) {
            const auto start = Clock::now();
            result = reclaim();
            // Leaves most of the disk's time to clients, however slow the disk is.
            pause = std::max(pause, 10 * (Clock::now() - start));
        }
        lock.lock();
        if (!result) {
            reclaim_error_ = result.error();
        } else if (*full) {
            reclaim_error_.reset();
        }
    }
}

std::optional<Error> ObjectStore::reclaim_error() const {
    std::lock_guard lock(mutex_);
    return reclaim_error_;
}

Result<bool> ObjectStore::is_disk_full() const {
    const auto used = system_.used_share(directory_);
    if (!used) return std::unexpected(used.error());
    return *used > 0.75;
}

bool ObjectStore::is_closing() const {
    std::lock_guard lock(mutex_);
    return closing_;
}

Result<void> ObjectStore::reclaim() {
    std::lock_guard one_at_a_time(reclaiming_);
    // Which files are finished must be known before the scan. In any other file, an object could
    // get its location after the scan has passed its name, and would look dead.
    std::map<std::uint64_t, std::uint64_t> live;  // the size of the live records in each file
    auto first_unfinished = std::numeric_limits<std::uint64_t>::max();
    std::set<std::string, std::less<>> copied;  // names in unfinished files for copies
    {
        std::lock_guard lock(mutex_);
        for (const auto& [number, file] : files_) {
            if (file.finished) {
                live.emplace(number, 0);
            } else {
                first_unfinished = std::min(first_unfinished, number);
                copied.insert(file.copied.begin(), file.copied.end());
            }
        }
    }

    // A restart scans only unfinished files. Older changes to a name are in the file of the last
    // one or in a file with a lower number, so if all of those are finished, none can come back.
    // Only copies can be in a later file.
    std::vector<std::pair<std::string, Entry>> deleted;
    const auto scanned = metadata_->for_each([&](std::string_view name, const Entry& entry) {
        if (entry.location) {
            const auto file = live.find(entry.location->file);
            if (file == live.end()) return;
            file->second += RecordFile::record_size(
                name.size(), entry.location->etag.size(), entry.location->range.size);
        } else if (file_of(entry.change) < first_unfinished && !unknown_copies_ &&
                   !copied.contains(name)) {
            deleted.emplace_back(name, entry);
        }
    });
    if (!scanned) return scanned;  // a file may only look dead

    Result<void> result;
    std::erase_if(live, [&](const auto& file) {
        if (file.second != 0) return false;
        if (auto removed = delete_file(file.first); !removed && result) result = removed;
        return true;
    });
    if (auto done = copy_from_files(live); !done && result) result = done;
    constexpr std::size_t kGroup = 1000;  // names that share a flush
    for (std::span rest(deleted); !rest.empty() && !is_closing();) {
        const auto group = rest.first(std::min(kGroup, rest.size()));
        rest = rest.subspan(group.size());
        if (auto forgotten = forget(group); !forgotten) return forgotten;
    }
    return result;
}

Result<void> ObjectStore::copy_from_files(const std::map<std::uint64_t, std::uint64_t>& live) {
    struct Candidate {
        std::uint64_t number, live, size;
        std::vector<std::pair<std::string, Entry>> objects = {};
        // Copying from such a file writes at most half a byte for each byte it frees.
        bool is_mostly_dead() const { return 3 * live <= size; }
    };
    const auto find_records = [&](std::uint64_t number) -> std::shared_ptr<const RecordFile> {
        std::lock_guard lock(mutex_);
        const auto found = files_.find(number);
        return found == files_.end() ? nullptr : found->second.records;
    };

    // On a full disk, a file is worth copying from if a third of it is dead. That writes at most
    // two bytes for each byte it frees.
    const auto full = is_disk_full();
    if (!full) return std::unexpected(full.error());
    Result<void> result;
    std::vector<Candidate> candidates;
    for (const auto& [number, live_size] : live) {
        const auto records = find_records(number);
        if (!records) continue;
        const auto size = records->records_size();
        if (!size) {
            if (result) result = std::unexpected(size.error());
            continue;
        }
        const Candidate file{number, live_size, *size};
        if (file.is_mostly_dead() || (*full && 3 * live_size <= 2 * *size)) {
            candidates.push_back(file);
        }
    }
    if (candidates.empty()) return result;
    std::ranges::sort(candidates, {}, [](const Candidate& file) {
        return static_cast<double>(file.live) / static_cast<double>(file.size);
    });

    std::map<std::uint64_t, Candidate*> by_number;
    for (auto& file : candidates) by_number.emplace(file.number, &file);
    const auto scanned = metadata_->for_each([&](std::string_view name, const Entry& entry) {
        if (!entry.location) return;
        const auto found = by_number.find(entry.location->file);
        if (found != by_number.end()) found->second->objects.emplace_back(name, entry);
    });
    if (!scanned) return scanned;  // a file may only look empty

    for (const auto& file : candidates) {
        if (!file.is_mostly_dead()) {
            const auto still_full = is_disk_full();
            if (!still_full) return std::unexpected(still_full.error());
            if (!*still_full) break;
        }
        bool emptied = true;
        for (const auto& [name, entry] : file.objects) {
            if (is_closing()) return result;  // the file still has objects, so it must stay
            const auto range = entry.location->range;
            // This checks the bytes, so a damaged object stays where it is.
            const auto bytes = find_records(file.number)->read(range, {0, range.size});
            if (!bytes) {
                if (result) result = std::unexpected(bytes.error());
                emptied = false;
                continue;
            }
            if (auto moved = move_object(name, entry, *bytes); !moved) return moved;
        }
        if (!emptied) continue;
        if (auto removed = delete_file(file.number); !removed && result) result = removed;
    }
    return result;
}

Result<void> ObjectStore::move_object(const std::string& name, const Entry& entry,
                                      std::span<const std::byte> bytes) {
    std::unique_lock lock(mutex_);
    while (true) {
        if (copies_ == nullptr) {
            if (auto made = create_file_for_copies(lock); !made) return made;
        }
        DataFile& file = *copies_;
        file.copied.insert(name);
        ++file.changing;
        lock.unlock();
        // The copy keeps its number, because it is not a new change.
        const auto range = file.records->append({entry.change, name, entry.location->etag}, bytes);
        lock.lock();

        Result<void> result;
        if (range) {
            // Clients can change the object while it is copied, but not from here on.
            changed_.wait(lock, [&] { return !locked_.contains(name); });
            const auto locked = locked_.emplace(name).first;
            lock.unlock();
            const auto now = metadata_->get(name);
            if (!now) {
                result = std::unexpected(now.error());
            } else if (*now == entry) {
                result = metadata_->save(name, {entry.change, Location{file.number, *range, entry.location->etag}});
            }
            lock.lock();
            locked_.erase(locked);
        } else {
            result = std::unexpected(range.error());
        }
        --file.changing;
        changed_.notify_all();
        if (result) return result;

        copies_ = nullptr;
        if (range || range.error().code != ErrorCode::full) {
            file.failed = true;
            return result;
        }
        full_.push_back(&file);
    }
}

Result<void> ObjectStore::create_file_for_copies(std::unique_lock<std::mutex>& lock) {
    // One file is made at a time, so that no two get the same number.
    changed_.wait(lock, [&] { return !replacing_; });
    const auto highest = files_.rbegin()->first;
    replacing_ = true;
    lock.unlock();
    auto made = create_file(highest);
    lock.lock();
    replacing_ = false;
    changed_.notify_all();
    if (!made) return std::unexpected(made.error());
    const auto number = made->number;
    copies_ = &files_.emplace(number, std::move(*made)).first->second;
    return {};
}

Result<void> ObjectStore::delete_file(std::uint64_t number) {
    std::unique_lock lock(mutex_);
    const auto found = files_.find(number);
    // GETs share the file only under the lock, so if none has it now, none can get it later.
    if (found == files_.end() || found->second.records.use_count() > 1) return {};
    auto file = files_.extract(found);
    lock.unlock();
    // A power failure can bring the file back. It stays marked as finished, so that it is not
    // scanned then: the names deleted from it may be forgotten.
    auto removed = system_.remove_file(directory_, file_name(number));
    if (!removed) {
        lock.lock();
        files_.insert(std::move(file));  // for a later call
    }
    return removed;
}

Result<void> ObjectStore::forget(std::span<const std::pair<std::string, Entry>> deleted) {
    std::vector<std::string> names;
    {
        std::lock_guard lock(mutex_);
        for (const auto& [name, entry] : deleted) {
            // A name that is being changed can wait for a later call.
            if (locked_.insert(name).second) names.push_back(name);
        }
    }
    const auto locked = names;

    Result<void> result;
    std::map<std::string_view, const Entry*> seen;
    for (const auto& [name, entry] : deleted) seen.emplace(name, &entry);
    std::erase_if(names, [&](const std::string& name) {
        const auto now = metadata_->get(name);
        if (!now && result) result = std::unexpected(now.error());
        return !now || *now != *seen.at(name);
    });
    if (result && !names.empty()) result = metadata_->forget(names);

    std::lock_guard lock(mutex_);
    for (const auto& name : locked) locked_.erase(name);
    changed_.notify_all();
    return result;
}

Result<std::optional<Object>> ObjectStore::get(
    std::string_view name, Part part,
    std::optional<std::string_view> only_if) const {
    if (name.empty()) return std::unexpected(Error{ErrorCode::invalid, "the name is empty"});
    std::optional<Entry> last;
    while (true) {
        const auto entry = metadata_->get(name);
        if (!entry) return std::unexpected(entry.error());
        if (!*entry || !(*entry)->location) return std::nullopt;
        const auto& location = *(*entry)->location;
        system_.after_lookup();
        std::shared_ptr<const RecordFile> file;  // keeps the file from being deleted
        {
            std::lock_guard lock(mutex_);
            const auto found = files_.find(location.file);
            if (found != files_.end()) file = found->second.records;
        }
        if (file) {
            // The size and the ETag come from the same lookup as the location, so all three are of
            // one version.
            const bool as_expected = !only_if || *only_if == location.etag;
            const auto wanted = range_of(as_expected ? part : FromTo{}, location.range.size);
            auto bytes = file->read(location.range, wanted);
            if (!bytes) return std::unexpected(bytes.error());
            return Object{std::move(*bytes), location.etag, wanted.offset, location.range.size};
        }
        // The file is deleted only after the name has changed, so look up the name again. If it
        // has not changed, the file is lost.
        if (last == *entry) {
            const auto message = file_name(location.file) + " is missing or its start is damaged";
            return std::unexpected(Error{ErrorCode::corrupt, message});
        }
        last = *entry;
    }
}

}  // namespace ostore::store
