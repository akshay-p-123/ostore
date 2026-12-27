#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "metadata/error.h"
#include "metadata/file.h"
#include "metadata/log.h"
#include "metadata/sorted_file.h"

namespace ostore {

// A sorted map from names to values that survives crashes. Safe to use from several threads.
//
// Its directory holds logs (log-1, log-2, ...), sorted files (1.sst, 2.sst, ...) and a manifest
// that says which of them count.
class MetadataStore {
public:
    // Opens the store in a directory, or creates one if the directory has no store files.
    // Drops an unfinished last record in the newest log, and deletes files left over from a
    // crash. If anything else is damaged or missing, it fails and changes nothing.
    [[nodiscard]] static Result<std::unique_ptr<MetadataStore>> open(
        std::shared_ptr<Directory> directory);

    // Success means the change survives a crash. After an error it may or may not be there
    // following a restart. After an io error, all later changes fail with read_only.
    [[nodiscard]] Result<void> put(std::string name, std::string value);
    [[nodiscard]] Result<void> remove(std::string name);

    // Both show only changes that are on permanent storage. They fail if a sorted file cannot
    // be read, rather than leave something out.
    [[nodiscard]] Result<std::optional<std::string>> get(std::string_view name) const;
    [[nodiscard]] Result<std::vector<std::pair<std::string, std::string>>> list(
        std::string_view prefix) const;

private:
    MetadataStore(std::shared_ptr<Directory> directory, std::vector<SortedFile> sorted_files,
                  std::unique_ptr<File> log, std::uint32_t log_id, Entries entries)
        : directory_(std::move(directory)), sorted_files_(std::move(sorted_files)),
          log_id_(log_id), log_(std::move(log)), entries_(std::move(entries)) {}

    [[nodiscard]] Result<void> commit(Change change);

    const std::shared_ptr<Directory> directory_;  // keeps other processes out
    const std::vector<SortedFile> sorted_files_;  // oldest first
    const std::uint32_t log_id_;
    mutable std::mutex mutex_;  // guards everything below
    std::unique_ptr<File> log_;
    bool failed_ = false;

    //memtable
    Entries entries_;
};

}  // namespace ostore
