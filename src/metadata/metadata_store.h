#pragma once

#include <cstdint>
#include <functional>
#include <map>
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

namespace ostore {

// Names and values in sorted order, kept in memory and rebuilt from a log on restart.
// Safe to use from several threads.
class MetadataStore {
public:
    // Reads the log and drops an unfinished last record. Fails if the log is damaged elsewhere.
    [[nodiscard]] static Result<std::unique_ptr<MetadataStore>> open(std::unique_ptr<File> log);

    // Success means the change survives a crash. After an error it may or may not be there
    // following a restart. After an io error, all later changes fail with read_only.
    [[nodiscard]] Result<void> put(std::string name, std::string value);
    [[nodiscard]] Result<void> remove(std::string name);

    // Both show only changes that are on permanent storage.
    std::optional<std::string> get(std::string_view name) const;
    std::vector<std::pair<std::string, std::string>> list(std::string_view prefix) const;

private:
    MetadataStore(std::unique_ptr<File> log, std::uint32_t log_id)
        : log_id_(log_id), log_(std::move(log)) {}

    [[nodiscard]] Result<void> commit(Change change);

    const std::uint32_t log_id_;
    mutable std::mutex mutex_;  // guards everything below
    std::unique_ptr<File> log_;
    bool failed_ = false;
    // No value marks a deleted name. std::less<> allows lookups by string_view.
    
    //memtable
    std::map<std::string, std::optional<std::string>, std::less<>> entries_;
};

}  // namespace ostore
