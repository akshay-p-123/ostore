#include "metadata/log_tracker.h"

#include <string_view>
#include <utility>
#include <vector>

namespace ostore::metadata {
namespace {

using rocksdb::IOStatus;
using rocksdb::Status;

constexpr auto kSaved = "NEWEST_LOG";
constexpr auto kUnfinished = "NEWEST_LOG.tmp";
constexpr std::string_view kNoLogYet = "none";

}  // namespace

LogTracker::LogTracker(std::shared_ptr<rocksdb::FileSystem> files, std::string directory)
    : FileSystemWrapper(std::move(files)), directory_(std::move(directory)) {}

Status LogTracker::check() {
    std::vector<std::string> names;
    if (auto status = target()->GetChildren(directory_, {}, &names, nullptr); !status.ok()) {
        return status;
    }
    bool saved = false;
    bool others = false;
    for (const auto& name : names) {
        if (name == kSaved) {
            saved = true;
        } else if (name != kUnfinished && name != "." && name != "..") {
            others = true;
        }
    }
    if (!saved) {
        if (others) return Status::Corruption("the file that names the newest log is missing");
        // Saved before RocksDB makes any file. Otherwise a crash during the first open would
        // look like a database that has lost this file.
        return save(std::string(kNoLogYet));
    }

    std::string text;
    if (auto status = rocksdb::ReadFileToString(target(), path_of(kSaved), &text); !status.ok()) {
        return status;
    }
    if (text.empty() || text.back() != '\n') {
        return Status::Corruption("the file that names the newest log is damaged");
    }
    text.pop_back();
    if (text == kNoLogYet) return Status::OK();
    if (!text.ends_with(".log")) {
        return Status::Corruption("the file that names the newest log is damaged");
    }
    const auto status = target()->FileExists(path_of(text), {}, nullptr);
    if (status.IsNotFound()) return Status::Corruption("the newest log is missing", text);
    return status;
}

IOStatus LogTracker::NewWritableFile(const std::string& path, const rocksdb::FileOptions& options,
                                     std::unique_ptr<rocksdb::FSWritableFile>* file,
                                     rocksdb::IODebugContext* debug) {
    auto status = target()->NewWritableFile(path, options, file, debug);
    if (!status.ok() || !path.ends_with(".log")) return status;
    // The log's own name must be safe first. Otherwise a power failure could leave the name of a
    // log that is not there, and the database would refuse to open although nothing was lost.
    status = flush_directory();
    if (status.ok()) status = save(path.substr(path.rfind('/') + 1));
    if (!status.ok()) file->reset();
    return status;
}

IOStatus LogTracker::save(const std::string& log) {
    auto status = rocksdb::WriteStringToFile(target(), log + "\n", path_of(kUnfinished), true);
    if (status.ok()) {
        status = target()->RenameFile(path_of(kUnfinished), path_of(kSaved), {}, nullptr);
    }
    if (status.ok()) status = flush_directory();
    return status;
}

IOStatus LogTracker::flush_directory() {
    std::unique_ptr<rocksdb::FSDirectory> directory;
    auto status = target()->NewDirectory(directory_, {}, &directory, nullptr);
    if (status.ok()) status = directory->Fsync({}, nullptr);
    return status;
}

std::string LogTracker::path_of(const std::string& name) const { return directory_ + "/" + name; }

}  // namespace ostore::metadata
