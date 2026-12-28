#pragma once

#include <rocksdb/file_system.h>

#include <memory>
#include <string>

namespace ostore::metadata {

// RocksDB opens without complaint if its newest log is gone, and the changes in it are lost.
// This file system saves the name of each new log in a small file before RocksDB may use the
// log, so that a missing one is noticed.
//
// RocksDB creates each log before it deletes the one before, so the saved log always exists
// unless something else removed it.
class LogTracker : public rocksdb::FileSystemWrapper {
public:
    // The directory is the one the database is in.
    LogTracker(std::shared_ptr<rocksdb::FileSystem> files, std::string directory);
    const char* Name() const override { return "LogTracker"; }

    // Call before opening the database. Refuses if the newest log is missing, or if anything
    // else shows that this is not the whole database. An empty directory is a new database.
    [[nodiscard]] rocksdb::Status check();

    rocksdb::IOStatus NewWritableFile(const std::string& path, const rocksdb::FileOptions& options,
                                      std::unique_ptr<rocksdb::FSWritableFile>* file,
                                      rocksdb::IODebugContext* debug) override;

private:
    [[nodiscard]] rocksdb::IOStatus save(const std::string& log);
    [[nodiscard]] rocksdb::IOStatus flush_directory();
    [[nodiscard]] std::string path_of(const std::string& name) const;

    const std::string directory_;
};

}  // namespace ostore::metadata
