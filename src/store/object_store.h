#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include "data/data_file.h"
#include "data/error.h"
#include "data/file.h"
#include "data/record_file.h"
#include "metadata/metadata_store.h"

namespace rocksdb {
class Env;
}

namespace ostore::store {

// Something wrong that was found while opening. It does not stop the store from opening.
struct Problem {
    enum class Kind {
        damaged,          // an acknowledged object. A GET for it returns an error
        suspect,          // an unfinished change, or a damaged one whose location was lost
        unreadable_file,  // no record in this file can be checked
    };
    Kind kind;
    std::uint64_t file;
    data::Range range;                // the part of the file
    std::optional<std::string> name;  // if it could be read
};

// The bytes from `first` to `last`, both included and counted from 0.
struct FromTo {
    std::uint64_t first = 0;
    std::uint64_t last = std::numeric_limits<std::uint64_t>::max();
};
// The last `count` bytes.
struct Last {
    std::uint64_t count;
};
// Which bytes of an object to read. Whatever lies past the object's end is left out.
using Part = std::variant<FromTo, Last>;

struct Object {
    std::vector<std::byte> bytes;  // of the part that was asked for
    std::string etag;              // as given to the PUT of this object
    std::uint64_t offset = 0;      // where `bytes` starts in the object
    std::uint64_t size = 0;        // of the whole object

    bool operator==(const Object&) const = default;
};

// The objects on one node. Several threads may use it at the same time. While the disk is more than
// 75% full, the store reclaims space by itself.
class ObjectStore {
public:
    // Tests replace these with versions that can fail.
    struct System {
        rocksdb::Env* env = nullptr;  // must outlive the store. Null means the real one
        std::function<data::Result<std::unique_ptr<data::File>>(const std::string& directory,
                                                                const std::string& name)>
            create_file = data::create_file;
        std::function<data::Result<std::unique_ptr<data::File>>(const std::string& directory,
                                                                const std::string& name)>
            open_file = data::open_file;
        std::function<data::Result<void>(const std::string& directory, const std::string& name)>
            remove_file = data::remove_file;
        std::function<data::Result<double>(const std::string& directory)> used_share =
            data::used_share;
        // Runs in a GET, between finding the object's location and using it.
        std::function<void()> after_lookup = [] {};
        std::uint64_t file_size_limit = data::DataFile::kSizeLimit;
        // How often the store checks whether the disk is full enough to reclaim space.
        std::chrono::milliseconds check_interval = std::chrono::minutes(1);
    };

    // Opens the store in this directory, or makes a new one if the directory is empty. Restores
    // object locations that were lost. Refuses if there are data files but no metadata.
    [[nodiscard]] static data::Result<std::unique_ptr<ObjectStore>> open(
        const std::string& directory, System system);
    [[nodiscard]] static data::Result<std::unique_ptr<ObjectStore>> open(
        const std::string& directory) {
        return open(directory, System{});
    }
    // Stops reclaiming space after the current object. Finishes the data files, so that the next
    // start does not scan them.
    ~ObjectStore();

    // Both return once the change is on permanent storage. After an error, the change may still
    // appear after a restart.
    [[nodiscard]] data::Result<void> put(std::string_view name, std::span<const std::byte> bytes,
                                         std::string_view etag);
    [[nodiscard]] data::Result<void> remove(std::string_view name);
    // Removes all these names, which need not exist, with shared flushes. Removes none if one of
    // them is not allowed. After any other error, some of them may be gone after a restart.
    [[nodiscard]] data::Result<void> remove_all(std::span<const std::string> names);

    // Returns nothing if there is no such object, and an error if the part is damaged. Everything
    // returned belongs to one version of the object. If `only_if` is given and is not the ETag of
    // that version, returns the whole object instead of the part.
    [[nodiscard]] data::Result<std::optional<Object>> get(
        std::string_view name, Part part = FromTo{},
        std::optional<std::string_view> only_if = std::nullopt) const;

    // Deletes the data files that hold no object any more, and forgets deleted names that no
    // restart could bring back. Also empties files that are mostly dead, by copying their objects
    // to another file. A file that a GET is reading stays until a later call. After an error every
    // object is still correct, and a later call tries again.
    [[nodiscard]] data::Result<void> reclaim();

    // Why the store could not reclaim space by itself, until it succeeds.
    [[nodiscard]] std::optional<data::Error> reclaim_error() const;

    [[nodiscard]] const std::vector<Problem>& problems() const { return problems_; }

private:
    // The members from `records` on are protected by `mutex_`, but not the file it points to.
    struct DataFile {
        std::uint64_t number;
        std::shared_ptr<data::RecordFile> records;  // shared with every GET that uses the file
        std::uint64_t last_change;
        int changing = 0;       // changes in progress
        bool failed = false;    // a change may be in the file without being saved in RocksDB
        bool finished = false;  // marked so in RocksDB
        // Names of objects that were copied to this file, until it is finished.
        std::set<std::string, std::less<>> copied = {};
    };

    ObjectStore(std::string directory, System system);
    // Makes the same change to all these names, which must be different.
    [[nodiscard]] data::Result<void> change(std::span<const std::string> names, bool removed,
                                            std::span<const std::byte> bytes,
                                            std::string_view etag);
    [[nodiscard]] data::Result<void> append_and_save(std::span<const data::Record> records,
                                                     DataFile& file);
    // Saves the locations and deletions that RocksDB lost, and collects problems.
    [[nodiscard]] data::Result<void> restore(
        const std::map<std::uint64_t, data::ScanResult>& scans);
    // Copies an object that a scan found to the file for copies, and saves the location of the copy.
    // Only for use before other threads can use the store.
    [[nodiscard]] data::Result<void> restore_object(const std::string& name,
                                                    const metadata::Entry& entry);
    // Makes the file that takes new changes. Its number will be higher than `highest`.
    [[nodiscard]] data::Result<DataFile> create_file(std::uint64_t highest);
    // Replaces the current file, which is full. Releases the lock while it works.
    [[nodiscard]] data::Result<void> replace_current(std::unique_lock<std::mutex>& lock);
    // Empties and deletes files that are dead enough, until the store closes. `live` has the size
    // of the live records in each file.
    [[nodiscard]] data::Result<void> copy_from_files(
        const std::map<std::uint64_t, std::uint64_t>& live);
    // Copies an object to the file for copies, and saves its new location unless the object has
    // been replaced or deleted. `entry` is what the object's entry was before.
    [[nodiscard]] data::Result<void> move_object(const std::string& name,
                                                 const metadata::Entry& entry,
                                                 std::span<const std::byte> bytes);
    // Makes the file for copies.
    [[nodiscard]] data::Result<void> create_file_for_copies(std::unique_lock<std::mutex>& lock);
    // Deletes a data file that holds no object, unless a GET is using it.
    [[nodiscard]] data::Result<void> delete_file(std::uint64_t number);
    // Forgets these deleted names, except those that have changed since they were read.
    [[nodiscard]] data::Result<void> forget(
        std::span<const std::pair<std::string, metadata::Entry>> deleted);
    // Marks full files as finished, until there will be no more of them.
    void finish_files();
    // Calls `reclaim` while the disk is full, until the store closes.
    void reclaim_when_full();
    [[nodiscard]] data::Result<bool> is_disk_full() const;
    [[nodiscard]] bool is_closing() const;

    const std::string directory_;
    const System system_;
    std::unique_ptr<metadata::MetadataStore> metadata_;
    std::vector<Problem> problems_;
    // A file with problems may hold copies of any object. It is scanned again on the next start, so
    // no deleted name can be forgotten.
    bool unknown_copies_ = false;
    std::mutex reclaiming_;  // held during a call to `reclaim`

    mutable std::mutex mutex_;
    std::condition_variable changed_;
    std::map<std::uint64_t, DataFile> files_;    // without those being deleted
    DataFile* current_ = nullptr;                // takes new changes
    DataFile* copies_ = nullptr;                 // takes copies. Made when it is needed
    bool replacing_ = false;                     // a new file is being made
    std::vector<DataFile*> full_;                // not yet marked as finished
    std::set<std::string, std::less<>> locked_;  // names with a change in progress
    std::optional<data::Error> reclaim_error_;
    bool closing_ = false;
    std::condition_variable closing_changed_;  // apart, so that changes do not wake `reclaimer_`
    bool all_full_ = false;                    // no file will be added to `full_`
    std::thread finisher_, reclaimer_;
};

}  // namespace ostore::store
