#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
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

// A sorted map from names to values that survives crashes. Safe to use from several threads.
//
// Its directory holds logs (log-1, log-2, ...), sorted files (1.sst, 2.sst, ...) and a manifest
// that says which of them count.
//
// Changes go to the last log and to the memtable. When the logs behind the memtable reach a size
// limit, a background thread starts a new log, writes the memtable to a sorted file and deletes
// the old logs.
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

    // The background thread.
    void run(std::stop_token stop);
    [[nodiscard]] Result<void> switch_log();

    const std::shared_ptr<Directory> directory_;  // keeps other processes out
    const std::size_t log_limit_;
    Manifest manifest_;  // used only by the background thread once the store is open

    mutable std::mutex mutex_;  // guards everything below, except the thread
    std::condition_variable_any changed_;  // log_bytes_ or failed_ changed
    Log log_;
    std::size_t log_bytes_ = 0;    // size of the logs that hold the memtable's changes
    std::optional<Error> failed_;  // why changes are refused

    //memtable
    Entries entries_;
    std::shared_ptr<const Entries> frozen_;  // an older memtable being written to a sorted file
    std::vector<std::shared_ptr<const SortedFile>> sorted_files_;  // oldest first

    std::jthread worker_;  // last, so that it stops before the rest is destroyed
};

}  // namespace ostore
