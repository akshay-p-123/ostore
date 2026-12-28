#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "data/data_file.h"
#include "data/error.h"

namespace rocksdb {
class DB;
class Env;
class Status;
}  // namespace rocksdb

namespace ostore::metadata {

// Where an object's bytes are on this node.
struct Location {
    std::uint64_t file;  // the number of the data file
    data::Range range;

    bool operator==(const Location&) const = default;
};

// The last change to a name. A deleted name keeps its entry, so that it cannot be mistaken for
// one whose location was lost.
struct Entry {
    std::uint64_t change;              // a higher number is a later change
    std::optional<Location> location;  // nothing if the object was deleted

    bool operator==(const Entry&) const = default;
};

// Finds objects by name. A location is here only if its object is complete, so saving it is the
// moment a PUT takes effect. Several threads may use it at the same time.
class MetadataStore {
public:
    // Opens the store in this directory, or makes a new one if the directory is empty. The
    // directory must exist, so that one that was deleted by mistake is not replaced by an empty
    // store. Refuses if saved changes are damaged or a log is missing, except for an unfinished
    // last change, which was never acknowledged. If the newest log was cut short, that looks the
    // same as an unfinished change.
    // Tests pass an `env` that can fail. It must outlive the store.
    [[nodiscard]] static data::Result<std::unique_ptr<MetadataStore>> open(
        const std::string& directory, rocksdb::Env* env = nullptr);
    ~MetadataStore();

    // Replaces the name's entry. The bytes at its location must already be on permanent storage.
    // Does not compare change numbers: of two overlapping calls, the one saved last wins.
    //
    // Returns once the change is on permanent storage. After an error the change may still
    // appear after a restart, and all later changes are refused until then.
    [[nodiscard]] data::Result<void> save(std::string_view name, const Entry& entry);

    // Returns nothing if the name was never saved. Works even if changes are refused.
    [[nodiscard]] data::Result<std::optional<Entry>> get(std::string_view name) const;

    // Once this returns, losing the log no longer loses the changes saved before the call.
    // An error also makes the store refuse all later changes until a restart.
    [[nodiscard]] data::Result<void> save_outside_log();

private:
    MetadataStore(std::unique_ptr<rocksdb::Env> env, std::unique_ptr<rocksdb::DB> db);
    [[nodiscard]] data::Result<void> check_accepting() const;
    [[nodiscard]] data::Result<void> finish(const rocksdb::Status& status);

    const std::unique_ptr<rocksdb::Env> env_;  // used by db_, so it must be destroyed after it
    const std::unique_ptr<rocksdb::DB> db_;
    std::atomic<bool> failed_ = false;  // a change has failed. Never cleared
};

}  // namespace ostore::metadata
