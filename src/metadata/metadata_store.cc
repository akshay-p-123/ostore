#include "metadata/metadata_store.h"

#include <algorithm>
#include <charconv>
#include <random>
#include <ranges>
#include <set>

#include "metadata/manifest.h"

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

// Writes the header of an empty log and flushes it. Returns the log's id.
Result<std::uint32_t> start_log(File& log) {
    std::uint32_t id = std::random_device{}();
    if (auto done = log.append(encode_log_header(id)); !done) return std::unexpected(done.error());
    if (auto done = log.flush(); !done) return std::unexpected(done.error());
    return id;
}

// Creates a store where there is no manifest. No change is accepted before the manifest
// exists, so a crash during creation leaves at most log-1 without any records. Anything more
// means that the manifest was lost.
Result<Manifest> create_store(Directory& directory) {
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

    auto log = directory.create(log_name(1));
    if (!log) return std::unexpected(log.error());
    if (auto id = start_log(**log); !id) return std::unexpected(id.error());
    Manifest manifest{1, {}};
    if (auto done = write_manifest(directory, manifest); !done) return std::unexpected(done.error());
    return manifest;
}

Result<void> remove_leftovers(Directory& directory, const StoreFiles& files,
                              const Manifest& manifest) {
    for (std::uint64_t number : files.logs) {
        if (number >= manifest.first_log) continue;
        if (auto done = directory.remove(log_name(number)); !done) return done;
    }
    for (std::uint64_t number : files.sorted_files) {
        if (std::ranges::contains(manifest.sorted_files, number)) continue;
        if (auto done = directory.remove(sorted_file_name(number)); !done) return done;
    }
    return {};
}

}  // namespace

Result<std::unique_ptr<MetadataStore>> MetadataStore::open(std::shared_ptr<Directory> directory) {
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

    std::vector<SortedFile> sorted_files;
    for (std::uint64_t number : manifest.sorted_files) {
        std::string name = sorted_file_name(number);
        if (!files->sorted_files.contains(number)) return corrupt(name + " is missing");
        auto file = directory->open(name);
        if (!file) return std::unexpected(file.error());
        auto sorted_file = SortedFile::open(std::move(*file));
        if (!sorted_file) return error_in(name, sorted_file.error());
        sorted_files.push_back(std::move(*sorted_file));
    }

    // Replay the logs, oldest first. Nothing is changed until all of them have been checked.
    std::uint64_t newest = files->logs.empty() ? 0 : *files->logs.rbegin();
    newest = std::max(newest, manifest.first_log);
    Entries entries;
    std::unique_ptr<File> log;
    std::optional<std::uint32_t> log_id;
    for (std::uint64_t number = manifest.first_log; number <= newest; ++number) {
        std::string name = log_name(number);
        if (!files->logs.contains(number)) return corrupt(name + " is missing");
        auto file = directory->open(name);
        if (!file) return std::unexpected(file.error());
        log = std::move(*file);
        auto bytes = log->read_all();
        if (!bytes) return std::unexpected(bytes.error());
        auto recovered = recover(*bytes);
        if (!recovered) return error_in(name, recovered.error());

        // A log's header is flushed before the manifest names it as the first log, and a log is
        // complete before the next one is created.
        bool unfinished = recovered->valid_size < bytes->size();
        if (!recovered->log_id && number == manifest.first_log) {
            return corrupt(name + ": damaged log header");
        }
        if (number != newest && (unfinished || !recovered->log_id)) {
            return corrupt(name + ": damaged end, but a newer log follows");
        }
        if (unfinished) {
            // New records must follow the last valid one, or the next restart would see damage.
            if (auto done = log->truncate(recovered->valid_size); !done) {
                return std::unexpected(done.error());
            }
        }
        log_id = recovered->log_id;
        for (Change& change : recovered->changes) {
            entries.insert_or_assign(std::move(change.name), std::move(change.value));
        }
    }

    if (!log_id) {
        auto id = start_log(*log);
        if (!id) return std::unexpected(id.error());
        log_id = *id;
    } else if (auto done = log->flush(); !done) {
        // The last record may have been written but not flushed before the crash. Flush it now,
        // because from here on readers can see it.
        return std::unexpected(done.error());
    }
    if (auto done = remove_leftovers(*directory, *files, manifest); !done) {
        return std::unexpected(done.error());
    }
    return std::unique_ptr<MetadataStore>(
        new MetadataStore(std::move(directory), std::move(sorted_files), std::move(log), *log_id,
                          std::move(entries)));
}

Result<void> MetadataStore::put(std::string name, std::string value) {
    return commit({std::move(name), std::move(value)});
}

Result<void> MetadataStore::remove(std::string name) {
    return commit({std::move(name), std::nullopt});
}

Result<void> MetadataStore::commit(Change change) {
    auto record = encode(change, log_id_);
    if (!record) return std::unexpected(record.error());

    std::lock_guard lock(mutex_);
    if (failed_) {
        return std::unexpected(Error{ErrorCode::read_only, "an earlier write or flush failed"});
    }
    auto done = log_->append(*record);
    if (done) done = log_->flush();
    if (!done) {
        failed_ = true;
        return done;
    }
    // Only now is the change safe, so only now may readers see it.
    entries_.insert_or_assign(std::move(change.name), std::move(change.value));
    return {};
}

Result<std::optional<std::string>> MetadataStore::get(std::string_view name) const {
    {
        std::lock_guard lock(mutex_);
        auto entry = entries_.find(name);
        if (entry != entries_.end()) return entry->second;
    }
    // Newest first. Stop at the first file that mentions the name, even as deleted.
    for (const SortedFile& file : std::views::reverse(sorted_files_)) {
        auto change = file.get(name);
        if (!change) return std::unexpected(change.error());
        if (*change) return std::move((*change)->value);
    }
    return std::nullopt;
}

Result<std::vector<std::pair<std::string, std::string>>> MetadataStore::list(
    std::string_view prefix) const {
    // Oldest first, so that newer entries replace older ones.
    Entries merged;
    for (const SortedFile& file : sorted_files_) {
        auto changes = file.list(prefix);
        if (!changes) return std::unexpected(changes.error());
        for (Change& change : *changes) {
            merged.insert_or_assign(std::move(change.name), std::move(change.value));
        }
    }
    {
        std::lock_guard lock(mutex_);
        for (auto entry = entries_.lower_bound(prefix);
             entry != entries_.end() && entry->first.starts_with(prefix); ++entry) {
            merged.insert_or_assign(entry->first, entry->second);
        }
    }
    std::vector<std::pair<std::string, std::string>> found;
    for (auto& [name, value] : merged) {
        if (value) found.emplace_back(name, std::move(*value));
    }
    return found;
}

}  // namespace ostore
