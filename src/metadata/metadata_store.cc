#include "metadata/metadata_store.h"

#include <rocksdb/db.h>
#include <rocksdb/env.h>

#include <cstddef>
#include <utility>

#include "metadata/log_tracker.h"

namespace ostore::metadata {
namespace {

using data::Error;
using data::ErrorCode;
using data::Result;

// A saved entry is a format number, then the change number, then the location's file, offset and
// size. A deleted name has no location. Numbers are lowest byte first.
constexpr char kFormat = 2;
constexpr std::size_t kNumberSize = 8;
constexpr std::size_t kDeletedSize = 1 + kNumberSize;
constexpr std::size_t kLocatedSize = 1 + 4 * kNumberSize;

std::string encode(const Entry& entry) {
    std::string bytes(1, kFormat);
    const auto append = [&](std::uint64_t number) {
        for (std::size_t i = 0; i < kNumberSize; ++i) {
            bytes.push_back(static_cast<char>(number >> (8 * i) & 0xff));
        }
    };
    append(entry.change);
    if (entry.location) {
        append(entry.location->file);
        append(entry.location->range.offset);
        append(entry.location->range.size);
    }
    return bytes;
}

std::optional<Entry> decode(std::string_view bytes) {
    const bool deleted = bytes.size() == kDeletedSize;
    if ((!deleted && bytes.size() != kLocatedSize) || bytes[0] != kFormat) return std::nullopt;
    const auto number = [&](std::size_t index) {
        std::uint64_t value = 0;
        for (std::size_t i = 0; i < kNumberSize; ++i) {
            const auto byte = static_cast<unsigned char>(bytes[1 + index * kNumberSize + i]);
            value |= std::uint64_t{byte} << (8 * i);
        }
        return value;
    };
    if (deleted) return Entry{number(0), std::nullopt};
    return Entry{number(0), Location{number(1), {number(2), number(3)}}};
}

rocksdb::Slice slice(std::string_view text) { return {text.data(), text.size()}; }

// RocksDB's default does not wait for permanent storage.
rocksdb::WriteOptions durable() {
    rocksdb::WriteOptions options;
    options.sync = true;
    return options;
}

std::unexpected<Error> to_error(const rocksdb::Status& status) {
    const auto code = status.IsCorruption() ? ErrorCode::corrupt : ErrorCode::io;
    return std::unexpected(Error{code, "metadata: " + status.ToString()});
}

}  // namespace

Result<std::unique_ptr<MetadataStore>> MetadataStore::open(const std::string& directory,
                                                           rocksdb::Env* env) {
    if (env == nullptr) env = rocksdb::Env::Default();
    const auto tracker = std::make_shared<LogTracker>(env->GetFileSystem(), directory);
    if (const auto status = tracker->check(); !status.ok()) return to_error(status);
    auto tracked = rocksdb::NewCompositeEnv(tracker);

    rocksdb::Options options;
    options.create_if_missing = true;
    options.env = tracked.get();
    // The default opens with whatever came before the damage, which could drop saved changes.
    options.wal_recovery_mode = rocksdb::WALRecoveryMode::kTolerateCorruptedTailRecords;
    // Also refuse if an older log is missing or cut short. Only the newest may end early.
    options.track_and_verify_wals_in_manifest = true;
    // Never go back to accepting changes after a failure without a restart.
    options.max_bgerror_resume_count = 0;

    rocksdb::DB* db = nullptr;
    const auto status = rocksdb::DB::Open(options, directory, &db);
    if (!status.ok()) return to_error(status);
    return std::unique_ptr<MetadataStore>(
        new MetadataStore(std::move(tracked), std::unique_ptr<rocksdb::DB>(db)));
}

MetadataStore::MetadataStore(std::unique_ptr<rocksdb::Env> env, std::unique_ptr<rocksdb::DB> db)
    : env_(std::move(env)), db_(std::move(db)) {}
MetadataStore::~MetadataStore() = default;

Result<void> MetadataStore::save(std::string_view name, const Entry& entry) {
    if (auto accepting = check_accepting(); !accepting) return accepting;
    return finish(db_->Put(durable(), slice(name), encode(entry)));
}

Result<std::optional<Entry>> MetadataStore::get(std::string_view name) const {
    std::string bytes;
    const auto status = db_->Get(rocksdb::ReadOptions(), slice(name), &bytes);
    if (status.IsNotFound()) return std::nullopt;
    if (!status.ok()) return to_error(status);
    const auto entry = decode(bytes);
    if (!entry) {
        return std::unexpected(Error{ErrorCode::corrupt, "metadata: unknown entry format"});
    }
    return entry;
}

Result<void> MetadataStore::save_outside_log() {
    if (auto accepting = check_accepting(); !accepting) return accepting;
    rocksdb::FlushOptions options;
    options.wait = true;
    return finish(db_->Flush(options));
}

Result<void> MetadataStore::check_accepting() const {
    if (!failed_) return {};
    return std::unexpected(Error{ErrorCode::stopped, "metadata: an earlier change failed"});
}

Result<void> MetadataStore::finish(const rocksdb::Status& status) {
    if (status.ok()) return {};
    failed_ = true;
    return to_error(status);
}

}  // namespace ostore::metadata
