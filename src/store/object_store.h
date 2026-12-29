#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <thread>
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

// The objects on one node. Several threads may use it at the same time.
class ObjectStore {
public:
    // Tests replace these with versions that can fail.
    struct System {
        rocksdb::Env* env = nullptr;  // must outlive the store. Null means the real one
        std::function<data::Result<std::unique_ptr<data::File>>(const std::string& directory,
                                                                const std::string& name)>
            create_file = data::create_file;
        std::uint64_t file_size_limit = data::DataFile::kSizeLimit;
    };

    // Opens the store in this directory, or makes a new one if the directory is empty. Restores
    // object locations that were lost. Refuses if there are data files but no metadata.
    [[nodiscard]] static data::Result<std::unique_ptr<ObjectStore>> open(
        const std::string& directory, System system);
    [[nodiscard]] static data::Result<std::unique_ptr<ObjectStore>> open(
        const std::string& directory) {
        return open(directory, System{});
    }
    ~ObjectStore();

    // Both return once the change is on permanent storage. After an error, the change may still
    // appear after a restart.
    [[nodiscard]] data::Result<void> put(std::string_view name, std::span<const std::byte> bytes);
    [[nodiscard]] data::Result<void> remove(std::string_view name);

    // Returns nothing if there is no such object, and an error if it is damaged.
    [[nodiscard]] data::Result<std::optional<std::vector<std::byte>>> get(
        std::string_view name) const;

    [[nodiscard]] const std::vector<Problem>& problems() const { return problems_; }

private:
    // The members after `records` are protected by `mutex_`.
    struct DataFile {
        std::uint64_t number;
        std::unique_ptr<data::RecordFile> records;
        std::uint64_t last_change;
        int changing = 0;     // changes in progress
        bool failed = false;  // a change may be in the file without being saved in RocksDB
    };

    ObjectStore(std::string directory, System system);
    [[nodiscard]] data::Result<void> change(std::string_view name, bool removed,
                                            std::span<const std::byte> bytes);
    [[nodiscard]] data::Result<void> append_and_save(const data::Change& change,
                                                     std::span<const std::byte> bytes,
                                                     DataFile& file);
    // Saves the locations and deletions that RocksDB lost, and collects problems.
    [[nodiscard]] data::Result<void> restore(
        const std::map<std::uint64_t, data::ScanResult>& scans);
    // Makes the file that takes new changes. Its number will be higher than `highest`.
    [[nodiscard]] data::Result<DataFile> create_file(std::uint64_t highest);
    // Replaces the current file, which is full. Releases the lock while it works.
    [[nodiscard]] data::Result<void> replace_current(std::unique_lock<std::mutex>& lock);
    // Marks full files as finished, until the store closes.
    void finish_files();

    const std::string directory_;
    const System system_;
    std::unique_ptr<metadata::MetadataStore> metadata_;
    std::vector<Problem> problems_;

    mutable std::mutex mutex_;
    std::condition_variable changed_;
    std::map<std::uint64_t, DataFile> files_;    // none is ever removed
    DataFile* current_ = nullptr;                // takes new changes
    bool replacing_ = false;                     // a new current file is being made
    std::vector<DataFile*> full_;                // not yet marked as finished
    std::set<std::string, std::less<>> locked_;  // names with a change in progress
    bool closing_ = false;
    std::thread finisher_;
};

}  // namespace ostore::store
