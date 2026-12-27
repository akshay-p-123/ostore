#include "metadata/metadata_store.h"

#include <algorithm>
#include <charconv>
#include <random>
#include <ranges>
#include <set>

namespace ostore {
namespace {

std::string log_name(std::uint64_t number) { return "log-" + std::to_string(number); }
std::string sorted_file_name(std::uint64_t number) { return std::to_string(number) + ".sst"; }

std::unexpected<Error> corrupt(std::string message) {
    return std::unexpected(Error{ErrorCode::corrupt, std::move(message)});
}

std::unexpected<Error> error_in(const std::string& file, const Error& error) {
    return std::unexpected(Error{error.code, file + ": " + error.message});
}

// The number in a file name, if it is exactly a name that `name_of` makes.
std::optional<std::uint64_t> number_in(const std::string& name,
                                       std::string (*name_of)(std::uint64_t)) {
    std::size_t digits = name.find_first_of("0123456789");
    if (digits == std::string::npos) return std::nullopt;
    std::uint64_t number = 0;
    std::from_chars(name.data() + digits, name.data() + name.size(), number);
    if (name_of(number) != name) return std::nullopt;
    return number;
}

struct StoreFiles {
    std::set<std::uint64_t> logs;
    std::set<std::uint64_t> sorted_files;
};

Result<StoreFiles> find_files(Directory& directory) {
    auto names = directory.list();
    if (!names) return std::unexpected(names.error());
    StoreFiles files;
    for (const std::string& name : *names) {
        if (auto number = number_in(name, log_name)) files.logs.insert(*number);
        if (auto number = number_in(name, sorted_file_name)) files.sorted_files.insert(*number);
    }
    return files;
}

Result<void> remove_leftovers(Directory& directory, const StoreFiles& files,
                              const Manifest& manifest) {
    for (std::uint64_t number : files.logs) {
        if (number >= manifest.first_log && number <= manifest.last_log) continue;
        if (auto done = directory.remove(log_name(number)); !done) return done;
    }
    for (std::uint64_t number : files.sorted_files) {
        if (std::ranges::contains(manifest.sorted_files, number)) continue;
        if (auto done = directory.remove(sorted_file_name(number)); !done) return done;
    }
    return {};
}

}  // namespace

// On success the log's name and header are permanent, so the manifest may name it.
Result<MetadataStore::Log> MetadataStore::create_log(Directory& directory, std::uint64_t number) {
    auto file = directory.create(log_name(number));
    if (!file) return std::unexpected(file.error());
    std::uint32_t id = std::random_device{}();
    if (auto done = (*file)->append(encode_log_header(id)); !done) {
        return std::unexpected(done.error());
    }
    if (auto done = (*file)->flush(); !done) return std::unexpected(done.error());
    return Log{std::move(*file), id};
}

// Creates a store where there is no manifest. No change is accepted before the manifest
// exists, so a crash during creation leaves at most log-1 without any records. Anything more
// means that the manifest was lost.
Result<Manifest> MetadataStore::create_store(Directory& directory) {
    auto files = find_files(directory);
    if (!files) return std::unexpected(files.error());
    bool interrupted = files->logs == std::set<std::uint64_t>{1};
    if (!files->sorted_files.empty() || (!files->logs.empty() && !interrupted)) {
        return corrupt("the manifest is missing, but the store has other files");
    }
    if (interrupted) {
        auto log = directory.open(log_name(1));
        if (!log) return std::unexpected(log.error());
        auto size = (*log)->size();
        if (!size) return std::unexpected(size.error());
        if (*size > kLogHeaderSize) return corrupt("the manifest is missing, but log-1 has data");
        if (auto done = directory.remove(log_name(1)); !done) return std::unexpected(done.error());
    }

    if (auto log = create_log(directory, 1); !log) return std::unexpected(log.error());
    Manifest manifest{1, 1, {}};
    if (auto done = write_manifest(directory, manifest); !done) return std::unexpected(done.error());
    return manifest;
}

Result<std::unique_ptr<MetadataStore>> MetadataStore::open(std::shared_ptr<Directory> directory,
                                                           std::size_t log_limit) {
    // An earlier run may have stopped between renaming the manifest and flushing the directory.
    // Make what we are about to read permanent before relying on it.
    if (auto done = directory->flush(); !done) return std::unexpected(done.error());

    auto found = read_manifest(*directory);
    if (!found) return std::unexpected(found.error());
    if (!*found) {
        auto created = create_store(*directory);
        if (!created) return std::unexpected(created.error());
        *found = std::move(*created);
    }
    const Manifest& manifest = **found;
    auto files = find_files(*directory);
    if (!files) return std::unexpected(files.error());
    std::unique_ptr<MetadataStore> store(new MetadataStore(directory, log_limit, manifest));

    for (std::uint64_t number : manifest.sorted_files) {
        std::string name = sorted_file_name(number);
        if (!files->sorted_files.contains(number)) return corrupt(name + " is missing");
        auto file = directory->open(name);
        if (!file) return std::unexpected(file.error());
        auto sorted_file = SortedFile::open(std::move(*file));
        if (!sorted_file) return error_in(name, sorted_file.error());
        store->sorted_files_.push_back(std::make_shared<SortedFile>(std::move(*sorted_file)));
    }

    // A log is named in the manifest before its first record is written, so a newer one that is
    // not named can only be left over from a crash if it has no records.
    for (std::uint64_t number : files->logs) {
        if (number <= manifest.last_log) continue;
        auto file = directory->open(log_name(number));
        if (!file) return std::unexpected(file.error());
        auto size = (*file)->size();
        if (!size) return std::unexpected(size.error());
        if (*size > kLogHeaderSize) {
            return corrupt(log_name(number) + " has data, but the manifest does not name it");
        }
    }

    // Replay the logs, oldest first. Nothing is changed until all of them have been checked.
    for (std::uint64_t number = manifest.first_log; number <= manifest.last_log; ++number) {
        std::string name = log_name(number);
        if (!files->logs.contains(number)) return corrupt(name + " is missing");
        auto file = directory->open(name);
        if (!file) return std::unexpected(file.error());
        auto bytes = (*file)->read_all();
        if (!bytes) return std::unexpected(bytes.error());
        auto recovered = recover(*bytes);
        if (!recovered) return error_in(name, recovered.error());
        if (!recovered->log_id) return corrupt(name + ": damaged log header");

        if (recovered->valid_size < bytes->size()) {
            // A log is complete before the manifest names the next one, so a crash can only
            // leave an unfinished record in the last log.
            if (number != manifest.last_log) {
                return corrupt(name + ": damaged end, but a newer log follows");
            }
            // New records must follow the last valid one, or the next restart would see damage.
            if (auto done = (*file)->truncate(recovered->valid_size); !done) {
                return std::unexpected(done.error());
            }
        }
        for (Change& change : recovered->changes) {
            store->entries_.insert_or_assign(std::move(change.name), std::move(change.value));
        }
        store->log_bytes_ += recovered->valid_size - kLogHeaderSize;
        store->log_ = Log{std::move(*file), *recovered->log_id};
    }

    // The last record may have been written but not flushed before the crash. Flush it now,
    // because from here on readers can see it.
    if (auto done = store->log_.file->flush(); !done) return std::unexpected(done.error());
    if (auto done = remove_leftovers(*directory, *files, manifest); !done) {
        return std::unexpected(done.error());
    }
    if (!manifest.sorted_files.empty()) {
        store->next_sorted_file_ = std::ranges::max(manifest.sorted_files) + 1;
    }
    store->switcher_ =
        std::jthread([&store = *store](std::stop_token stop) { store.run_switches(stop); });
    store->merger_ =
        std::jthread([&store = *store](std::stop_token stop) { store.run_merges(stop); });
    return store;
}

Result<void> MetadataStore::put(std::string name, std::string value) {
    return commit({std::move(name), std::move(value)});
}

Result<void> MetadataStore::remove(std::string name) {
    return commit({std::move(name), std::nullopt});
}

Result<void> MetadataStore::commit(Change change) {
    std::unique_lock lock(mutex_);
    // Once the log is full, nothing may be added to it: the background thread is about to name
    // the next log in the manifest, and from then on this one must stay complete.
    changed_.wait(lock, [&] { return failed_ || log_bytes_ < log_limit_; });
    if (failed_) {
        return std::unexpected(
            Error{ErrorCode::read_only, "an earlier write or flush failed: " + failed_->message});
    }
    auto record = encode(change, log_.id);
    if (!record) return std::unexpected(record.error());
    auto done = log_.file->append(*record);
    if (done) done = log_.file->flush();
    if (!done) {
        failed_ = done.error();
        changed_.notify_all();
        return done;
    }
    // Only now is the change safe, so only now may readers see it.
    entries_.insert_or_assign(std::move(change.name), std::move(change.value));
    log_bytes_ += record->size();
    if (log_bytes_ >= log_limit_) changed_.notify_all();
    return {};
}

void MetadataStore::fail(const Error& error) {
    if (!failed_) failed_ = error;
    changed_.notify_all();
}

void MetadataStore::run_switches(std::stop_token stop) {
    std::unique_lock lock(mutex_);
    while (true) {
        // After a failed write the log may end in part of a record, so never switch then.
        changed_.wait(lock, stop, [&] { return !failed_ && log_bytes_ >= log_limit_; });
        if (stop.stop_requested()) return;
        lock.unlock();
        auto done = switch_log();
        lock.lock();
        // The manifest on disk may be the old or the new one. A restart will tell.
        if (!done) fail(done.error());
    }
}

void MetadataStore::run_merges(std::stop_token stop) {
    std::unique_lock lock(mutex_);
    while (true) {
        std::optional<MergeRange> range;
        changed_.wait(lock, stop, [&] {
            std::vector<std::uint64_t> sizes;
            for (const auto& file : sorted_files_) sizes.push_back(file->size());
            range = pick_merge(sizes);
            return !failed_ && range;
        });
        if (stop.stop_requested()) return;
        auto files = sorted_files_;
        lock.unlock();
        auto done = merge(*range, std::span(files).subspan(range->first, range->count));
        files.clear();
        lock.lock();
        if (!done) fail(done.error());
    }
}

Result<void> MetadataStore::update_manifest(const std::function<void(Manifest&)>& change) {
    std::lock_guard lock(manifest_mutex_);
    change(manifest_);
    return write_manifest(*directory_, manifest_);
}

std::optional<MergeRange> pick_merge(std::span<const std::uint64_t> sizes) {
    constexpr std::size_t kFewest = 4;
    for (std::size_t end = sizes.size(); end >= kFewest; --end) {
        std::size_t first = end - 1;
        std::uint64_t total = sizes[first];
        while (first > 0 && sizes[first - 1] <= total + total / 4) total += sizes[--first];
        if (end - first >= kFewest) return MergeRange{first, end - first};
    }
    return std::nullopt;
}

// Changes, reads and log switches continue meanwhile. Until the manifest is replaced, the old
// files are the ones that count, and a restart deletes the new one.
Result<void> MetadataStore::merge(MergeRange range,
                                  std::span<const std::shared_ptr<const SortedFile>> files) {
    const std::uint64_t number = next_sorted_file_++;
    auto file = directory_->create(sorted_file_name(number));
    if (!file) return std::unexpected(file.error());
    const bool includes_oldest = range.first == 0;
    if (auto done = merge_sorted_files(files, includes_oldest, **file); !done) return done;
    // This checks the whole file, while the old ones still exist.
    auto merged = SortedFile::open(std::move(*file));
    if (!merged) return error_in(sorted_file_name(number), merged.error());

    // Puts the new file in the place of the old ones.
    auto replace_range = [&](auto& list, auto replacement) {
        auto first = list.begin() + static_cast<std::ptrdiff_t>(range.first);
        *first = std::move(replacement);
        list.erase(first + 1, first + static_cast<std::ptrdiff_t>(range.count));
    };

    // The commit point: from here on the new file replaces the old ones.
    std::vector<std::uint64_t> old_numbers;
    auto done = update_manifest([&](Manifest& manifest) {
        auto old = std::span(manifest.sorted_files).subspan(range.first, range.count);
        old_numbers.assign(old.begin(), old.end());
        replace_range(manifest.sorted_files, number);
    });
    if (!done) return done;

    {
        std::lock_guard lock(mutex_);
        replace_range(sorted_files_, std::make_shared<const SortedFile>(std::move(*merged)));
    }
    for (std::uint64_t old : old_numbers) {
        // A read that already uses the file can finish: the data stays until the file is closed.
        // If this fails, the next start deletes the file.
        (void)directory_->remove(sorted_file_name(old));
    }
    return {};
}

// Until the new log is in use, commit() waits. After that, changes continue.
Result<void> MetadataStore::switch_log() {
    const std::uint64_t old_first_log = manifest_.first_log;
    const std::uint64_t next_log = manifest_.last_log + 1;
    auto log = create_log(*directory_, next_log);
    if (!log) return std::unexpected(log.error());
    auto named = update_manifest([&](Manifest& manifest) { manifest.last_log = next_log; });
    if (!named) return named;

    std::shared_ptr<const Entries> frozen;
    {
        std::lock_guard lock(mutex_);
        frozen = std::make_shared<const Entries>(std::exchange(entries_, {}));
        frozen_ = frozen;
        log_ = std::move(*log);
        log_bytes_ = 0;
    }
    changed_.notify_all();

    const std::uint64_t number = next_sorted_file_++;
    auto file = directory_->create(sorted_file_name(number));
    if (!file) return std::unexpected(file.error());
    if (auto done = write_sorted_file(**file, *frozen); !done) return done;
    auto sorted_file = SortedFile::open(std::move(*file));
    if (!sorted_file) return error_in(sorted_file_name(number), sorted_file.error());

    // The commit point: from here on the sorted file replaces the old logs.
    auto replaced = update_manifest([&](Manifest& manifest) {
        manifest.first_log = next_log;
        manifest.sorted_files.push_back(number);
    });
    if (!replaced) return replaced;

    {
        // Together, so that readers always find these entries in exactly one place.
        std::lock_guard lock(mutex_);
        sorted_files_.push_back(std::make_shared<SortedFile>(std::move(*sorted_file)));
        frozen_.reset();
    }
    changed_.notify_all();  // there may be enough files for a merge now
    for (std::uint64_t old = old_first_log; old < next_log; ++old) {
        // If this fails, the next start deletes the log.
        (void)directory_->remove(log_name(old));
    }
    return {};
}

Result<std::optional<std::string>> MetadataStore::get(std::string_view name) const {
    std::unique_lock lock(mutex_);
    if (auto entry = entries_.find(name); entry != entries_.end()) return entry->second;
    auto frozen = frozen_;
    auto sorted_files = sorted_files_;
    lock.unlock();

    // Newest first. Stop at the first place that mentions the name, even as deleted.
    if (frozen) {
        if (auto entry = frozen->find(name); entry != frozen->end()) return entry->second;
    }
    for (const auto& file : std::views::reverse(sorted_files)) {
        auto change = file->get(name);
        if (!change) return std::unexpected(change.error());
        if (*change) return std::move((*change)->value);
    }
    return std::nullopt;
}

Result<std::vector<std::pair<std::string, std::string>>> MetadataStore::list(
    std::string_view prefix) const {
    auto add_matching = [&](const Entries& from, Entries& to) {
        for (auto entry = from.lower_bound(prefix);
             entry != from.end() && entry->first.starts_with(prefix); ++entry) {
            to.insert_or_assign(entry->first, entry->second);
        }
    };
    Entries newest;
    std::unique_lock lock(mutex_);
    add_matching(entries_, newest);
    auto frozen = frozen_;
    auto sorted_files = sorted_files_;
    lock.unlock();

    // Oldest first, so that newer entries replace older ones.
    Entries merged;
    for (const auto& file : sorted_files) {
        auto changes = file->list(prefix);
        if (!changes) return std::unexpected(changes.error());
        for (Change& change : *changes) {
            merged.insert_or_assign(std::move(change.name), std::move(change.value));
        }
    }
    if (frozen) add_matching(*frozen, merged);
    add_matching(newest, merged);

    std::vector<std::pair<std::string, std::string>> found;
    for (auto& [name, value] : merged) {
        if (value) found.emplace_back(name, std::move(*value));
    }
    return found;
}

}  // namespace ostore
