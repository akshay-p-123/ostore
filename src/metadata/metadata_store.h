#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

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
    std::string etag;  // the same as in the record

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
    // Opens the store in this directory. If there is none, makes a new one if `create` is set and
    // refuses otherwise. Refuses if saved changes are damaged or an older log is missing. The
    // newest log may be missing or end early, which can lose acknowledged changes: the caller
    // must restore them from the data files.
    // Tests pass an `env` that can fail. It must outlive the store.
    [[nodiscard]] static data::Result<std::unique_ptr<MetadataStore>> open(
        const std::string& directory, bool create, rocksdb::Env* env = nullptr);
    ~MetadataStore();

    // Returns a number for a new data file, higher than `highest` and than every number returned
    // before, even if the log is lost.
    [[nodiscard]] data::Result<std::uint64_t> next_file(std::uint64_t highest);

    // A finished file takes no more changes, and none of its locations is only in the log. It
    // need not be scanned again.
    [[nodiscard]] data::Result<void> mark_finished(std::uint64_t file);
    [[nodiscard]] data::Result<bool> is_finished(std::uint64_t file) const;

    // Replaces the entry of the name, which must not be empty. The bytes at its location must already be on permanent storage.
    // Does not compare change numbers: of two overlapping calls, the one saved last wins.
    //
    // Returns once the change is on permanent storage. After an error the change may still
    // appear after a restart, and all later changes are refused until then.
    [[nodiscard]] data::Result<void> save(std::string_view name, const Entry& entry);
    // The same for several names, with one flush. A restart finds all of the changes or none.
    [[nodiscard]] data::Result<void> save(std::span<const std::pair<std::string, Entry>> entries);

    // Returns nothing if the name was never saved. Works even if changes are refused.
    [[nodiscard]] data::Result<std::optional<Entry>> get(std::string_view name) const;

    // Calls `use` for every entry, in order of name, as they were when the call started. Changes
    // can continue meanwhile. After an error, some entries were not seen.
    [[nodiscard]] data::Result<void> for_each(
        const std::function<void(std::string_view name, const Entry& entry)>& use) const;

    // Removes the entries of these names, all or none. Returns and fails like `save`.
    [[nodiscard]] data::Result<void> forget(const std::vector<std::string>& names);

    // Once this returns, losing the log no longer loses the changes saved before the call.
    // An error also makes the store refuse all later changes until a restart.
    [[nodiscard]] data::Result<void> save_outside_log();

private:
    explicit MetadataStore(std::unique_ptr<rocksdb::DB> db);
    [[nodiscard]] data::Result<void> check_accepting() const;
    [[nodiscard]] data::Result<void> finish(const rocksdb::Status& status);

    const std::unique_ptr<rocksdb::DB> db_;
    std::atomic<bool> failed_ = false;  // a change has failed. Never cleared
};

}  // namespace ostore::metadata
