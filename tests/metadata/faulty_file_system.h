#pragma once

#include <rocksdb/env.h>
#include <rocksdb/file_system.h>
#include <sys/stat.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

// Which names a power failure leaves in a directory. Only a directory flush makes them certain,
// but the disk may have saved any of them earlier.
enum class Names {
    flushed,  // only those in the last directory flush
    all,
};

// The real file system, except that flushes can wait or fail, and a copy can be made of what a
// power failure would leave.
class FaultyFileSystem : public rocksdb::FileSystemWrapper {
public:
    FaultyFileSystem() : FileSystemWrapper(rocksdb::FileSystem::Default()) {}
    const char* Name() const override { return "FaultyFileSystem"; }

    void hold_log_flushes(bool hold) {
        std::lock_guard lock(mutex_);
        hold_ = hold;
        changed_.notify_all();
    }
    // Flushes of files whose name contains this fail. Empty means none do.
    void fail_flushes(const std::string& name) {
        std::lock_guard lock(mutex_);
        failing_ = name;
    }
    // While set, reads of the files that hold saved entries fail, except of what is in memory.
    std::atomic<bool> fail_reads = false;
    // While set, nothing can be written, as if the program had stopped at that moment.
    std::atomic<bool> stopped = false;
    std::uint64_t log_flushes() const {
        std::lock_guard lock(mutex_);
        return log_flushes_;
    }
    // Called after each file is created, flushed, renamed or deleted, and after each directory
    // flush. RocksDB's own threads may call it too. Set it only while no database is open.
    std::function<void()> on_step;

    // Copies the directory, keeping only the bytes of each file that were flushed.
    void copy_after_power_loss(const std::string& from, const std::string& to, Names names) {
        std::lock_guard lock(mutex_);
        std::filesystem::create_directories(to);
        const auto source = names == Names::all ? from : links(from);
        if (std::filesystem::exists(source)) {
            for (const auto& entry : std::filesystem::directory_iterator(source)) {
                copy_flushed(entry.path(), to);
            }
        }
        link_names(to);
    }

    rocksdb::IOStatus NewWritableFile(const std::string& name, const rocksdb::FileOptions& options,
                                      std::unique_ptr<rocksdb::FSWritableFile>* result,
                                      rocksdb::IODebugContext* debug) override {
        if (stopped) return rocksdb::IOStatus::IOError("simulated stop");
        {
            std::lock_guard lock(mutex_);
            auto status = target()->NewWritableFile(name, options, result, debug);
            if (!status.ok()) return status;
            const auto id = file_id(name);
            flushed_[id] = 0;
            *result = std::make_unique<FaultyFile>(std::move(*result), *this, name, id);
        }
        return step(rocksdb::IOStatus::OK());
    }

    rocksdb::IOStatus NewRandomAccessFile(const std::string& name,
                                          const rocksdb::FileOptions& options,
                                          std::unique_ptr<rocksdb::FSRandomAccessFile>* result,
                                          rocksdb::IODebugContext* debug) override {
        auto status = target()->NewRandomAccessFile(name, options, result, debug);
        if (status.ok()) *result = std::make_unique<UnreadableFile>(std::move(*result), *this);
        return status;
    }

    rocksdb::IOStatus RenameFile(const std::string& from, const std::string& to,
                                 const rocksdb::IOOptions& options,
                                 rocksdb::IODebugContext* debug) override {
        std::unique_lock lock(mutex_);
        auto status = target()->RenameFile(from, to, options, debug);
        lock.unlock();
        return step(status);
    }

    rocksdb::IOStatus DeleteFile(const std::string& name, const rocksdb::IOOptions& options,
                                 rocksdb::IODebugContext* debug) override {
        std::unique_lock lock(mutex_);
        auto status = target()->DeleteFile(name, options, debug);
        lock.unlock();
        return step(status);
    }

    rocksdb::IOStatus NewDirectory(const std::string& name, const rocksdb::IOOptions& options,
                                   std::unique_ptr<rocksdb::FSDirectory>* result,
                                   rocksdb::IODebugContext* debug) override {
        auto status = target()->NewDirectory(name, options, result, debug);
        if (status.ok()) {
            *result = std::make_unique<FaultyDirectory>(std::move(*result), *this, name);
        }
        return status;
    }

private:
    class UnreadableFile : public rocksdb::FSRandomAccessFileOwnerWrapper {
    public:
        UnreadableFile(std::unique_ptr<rocksdb::FSRandomAccessFile> file,
                       const FaultyFileSystem& system)
            : FSRandomAccessFileOwnerWrapper(std::move(file)), system_(system) {}

        rocksdb::IOStatus Read(std::uint64_t offset, std::size_t size,
                               const rocksdb::IOOptions& options, rocksdb::Slice* result,
                               char* scratch, rocksdb::IODebugContext* debug) const override {
            if (system_.fail_reads) return rocksdb::IOStatus::IOError("simulated failure");
            return FSRandomAccessFileOwnerWrapper::Read(offset, size, options, result, scratch,
                                                        debug);
        }

    private:
        const FaultyFileSystem& system_;
    };

    class FaultyFile : public rocksdb::FSWritableFileOwnerWrapper {
    public:
        FaultyFile(std::unique_ptr<rocksdb::FSWritableFile> file, FaultyFileSystem& system,
                   std::string name, std::uint64_t id)
            : FSWritableFileOwnerWrapper(std::move(file)),
              system_(system),
              name_(std::move(name)),
              id_(id) {}

        rocksdb::IOStatus Append(const rocksdb::Slice& bytes, const rocksdb::IOOptions& options,
                                 rocksdb::IODebugContext* debug) override {
            if (system_.stopped) return rocksdb::IOStatus::IOError("simulated stop");
            return FSWritableFileOwnerWrapper::Append(bytes, options, debug);
        }
        rocksdb::IOStatus Append(const rocksdb::Slice& bytes, const rocksdb::IOOptions& options,
                                 const rocksdb::DataVerificationInfo&,
                                 rocksdb::IODebugContext* debug) override {
            return Append(bytes, options, debug);
        }
        rocksdb::IOStatus Sync(const rocksdb::IOOptions& options,
                               rocksdb::IODebugContext* debug) override {
            return flush(options, debug);
        }
        rocksdb::IOStatus Fsync(const rocksdb::IOOptions& options,
                                rocksdb::IODebugContext* debug) override {
            return flush(options, debug);
        }

    private:
        rocksdb::IOStatus flush(const rocksdb::IOOptions& options, rocksdb::IODebugContext* debug) {
            const auto size = GetFileSize(options, debug);
            {
                std::unique_lock lock(system_.mutex_);
                if (name_.ends_with(".log")) {
                    ++system_.log_flushes_;
                    system_.changed_.wait(lock, [&] { return !system_.hold_; });
                }
                if (!system_.failing_.empty() && name_.contains(system_.failing_)) {
                    auto error = rocksdb::IOStatus::IOError("simulated failure");
                    error.SetRetryable(true);  // the kind RocksDB would recover from by itself
                    return error;
                }
            }
            auto status = FSWritableFileOwnerWrapper::Fsync(options, debug);
            if (status.ok()) {
                std::lock_guard lock(system_.mutex_);
                system_.flushed_[id_] = size;
            }
            return system_.step(status);
        }

        FaultyFileSystem& system_;
        const std::string name_;
        const std::uint64_t id_;
    };

    class FaultyDirectory : public rocksdb::FSDirectoryWrapper {
    public:
        FaultyDirectory(std::unique_ptr<rocksdb::FSDirectory> directory, FaultyFileSystem& system,
                        std::string name)
            : FSDirectoryWrapper(std::move(directory)), system_(system), name_(std::move(name)) {}

        rocksdb::IOStatus Fsync(const rocksdb::IOOptions& options,
                                rocksdb::IODebugContext* debug) override {
            {
                std::lock_guard lock(system_.mutex_);
                auto status = FSDirectoryWrapper::Fsync(options, debug);
                if (!status.ok()) return status;
                system_.link_names(name_);
            }
            return system_.step(rocksdb::IOStatus::OK());
        }
        rocksdb::IOStatus FsyncWithDirOptions(const rocksdb::IOOptions& options,
                                              rocksdb::IODebugContext* debug,
                                              const rocksdb::DirFsyncOptions&) override {
            return Fsync(options, debug);
        }

    private:
        FaultyFileSystem& system_;
        const std::string name_;
    };

    rocksdb::IOStatus step(rocksdb::IOStatus status) {
        if (on_step) on_step();
        return status;
    }

    // Stays the same when a file is renamed.
    static std::uint64_t file_id(const std::string& path) {
        struct stat info{};
        return ::stat(path.c_str(), &info) == 0 ? info.st_ino : 0;
    }

    // Holds a second name for every file that was in the directory when it was last flushed, so
    // that a file deleted or replaced since then can still be copied.
    static std::string links(const std::string& directory) { return directory + ".flushed"; }

    static void link_names(const std::string& directory) {
        std::filesystem::remove_all(links(directory));
        std::filesystem::create_directory(links(directory));
        for (const auto& entry : std::filesystem::directory_iterator(directory)) {
            std::filesystem::create_hard_link(
                entry.path(), std::filesystem::path(links(directory)) / entry.path().filename());
        }
    }

    void copy_flushed(const std::filesystem::path& file, const std::string& to) {
        const auto copy = std::filesystem::path(to) / file.filename();
        std::filesystem::copy_file(file, copy, std::filesystem::copy_options::overwrite_existing);
        const auto flushed = flushed_.find(file_id(file.string()));
        if (flushed != flushed_.end()) std::filesystem::resize_file(copy, flushed->second);
        flushed_.erase(file_id(copy.string()));  // all of the copy is safe
    }

    mutable std::mutex mutex_;
    std::condition_variable changed_;
    std::map<std::uint64_t, std::uint64_t> flushed_;  // how much of each file is safe, by id
    std::uint64_t log_flushes_ = 0;
    std::string failing_;
    bool hold_ = false;
};
