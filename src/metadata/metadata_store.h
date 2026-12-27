#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "metadata/error.h"
#include "metadata/file.h"
#include "metadata/log.h"
#include "metadata/manifest.h"
#include "metadata/sorted_file.h"

namespace ostore {

// Neighbors in the list of sorted files.
struct MergeRange {
    std::size_t first;
    std::size_t count;

    bool operator==(const MergeRange&) const = default;
};

// Chooses which sorted files to merge, given their sizes, oldest first. Returns nothing if no
// merge is worth it yet.
//
// It starts at the newest file and adds older ones while each is at most 1.25 times the size of
// all those added before it. Four files are enough for a merge. Otherwise it starts again one
// file older. Files of similar size are merged this way, so a big file is not rewritten for a
// few small ones.
[[nodiscard]] std::optional<MergeRange> pick_merge(std::span<const std::uint64_t> sizes);

// A sorted map from names to values that survives crashes. Safe to use from several threads.
//
// Its directory holds logs (log-1, log-2, ...), sorted files (1.sst, 2.sst, ...) and a manifest
// that says which of them count.
//
// Changes go to the last log and to the memtable. When the logs behind the memtable reach a size
// limit, a background thread starts a new log, writes the memtable to a sorted file and deletes
// the old logs. A second background thread merges sorted files, so that reads have fewer to check.
class MetadataStore {
public:
    static constexpr std::size_t kDefaultLogLimit = 4 << 20;

    // Opens the store in a directory, or creates one if the directory has no store files.
    // Drops an unfinished last record in the newest log, and deletes files left over from a
    // crash. If anything else is damaged or missing, it fails and changes nothing.
    [[nodiscard]] static Result<std::unique_ptr<MetadataStore>> open(
        std::shared_ptr<Directory> directory, std::size_t log_limit = kDefaultLogLimit);

    // Success means the change survives a crash. After an error it may or may not be there
    // following a restart. After any failure to write, here or in the background, all later
    // changes fail with read_only. May wait while the background thread starts a new log.
    [[nodiscard]] Result<void> put(std::string name, std::string value);
    [[nodiscard]] Result<void> remove(std::string name);

    // Both show only changes that are on permanent storage. They fail if a sorted file cannot
    // be read, rather than leave something out.
    [[nodiscard]] Result<std::optional<std::string>> get(std::string_view name) const;
    [[nodiscard]] Result<std::vector<std::pair<std::string, std::string>>> list(
        std::string_view prefix) const;

private:
    struct Log {
        std::unique_ptr<File> file;
        std::uint32_t id;
    };

    MetadataStore(std::shared_ptr<Directory> directory, std::size_t log_limit, Manifest manifest)
        : directory_(std::move(directory)), log_limit_(log_limit), manifest_(std::move(manifest)) {}

    [[nodiscard]] static Result<Log> create_log(Directory& directory, std::uint64_t number);
    [[nodiscard]] static Result<Manifest> create_store(Directory& directory);

    [[nodiscard]] Result<void> commit(Change change);

    // The two background threads.
    void run_switches(std::stop_token stop);
    void run_merges(std::stop_token stop);

    [[nodiscard]] Result<void> switch_log();
    // `files` are the ones in the range, and `range` is their place in the list.
    [[nodiscard]] Result<void> merge(MergeRange range,
                                     std::span<const std::shared_ptr<const SortedFile>> files);

    // Makes a change to the manifest permanent.
    [[nodiscard]] Result<void> update_manifest(const std::function<void(Manifest&)>& change);
    // Refuses changes from now on. The caller holds mutex_.
    void fail(const Error& error);

    const std::shared_ptr<Directory> directory_;  // keeps other processes out
    const std::size_t log_limit_;
    std::atomic<std::uint64_t> next_sorted_file_ = 1;  // each number is used once

    // Held while the manifest is written, which is slow. Never held together with mutex_, so
    // changes and reads do not wait for it.
    std::mutex manifest_mutex_;
    Manifest manifest_;  // only the thread that switches logs changes the log numbers

    mutable std::mutex mutex_;  // guards everything below, except the threads
    std::condition_variable_any changed_;  // log_bytes_, failed_ or sorted_files_ changed
    Log log_;
    std::size_t log_bytes_ = 0;    // size of the logs that hold the memtable's changes
    std::optional<Error> failed_;  // why changes are refused

    //memtable
    Entries entries_;
    std::shared_ptr<const Entries> frozen_;  // an older memtable being written to a sorted file
    // Oldest first, as in the manifest. One thread only adds at the end and the other only
    // replaces a range, so a file's position stays valid while it is being merged.
    std::vector<std::shared_ptr<const SortedFile>> sorted_files_;

    // Last, so that they stop before the rest is destroyed.
    std::jthread switcher_;
    std::jthread merger_;
};

}  // namespace ostore
