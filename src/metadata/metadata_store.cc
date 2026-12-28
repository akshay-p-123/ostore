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

// A saved location is a format number, then the file, offset and size, lowest byte first.
constexpr char kFormat = 1;
constexpr std::size_t kNumberSize = 8;
constexpr std::size_t kEncodedSize = 1 + 3 * kNumberSize;

std::string encode(const Location& location) {
    std::string bytes(1, kFormat);
    for (const auto number : {location.file, location.range.offset, location.range.size}) {
        for (std::size_t i = 0; i < kNumberSize; ++i) {
            bytes.push_back(static_cast<char>(number >> (8 * i) & 0xff));
        }
    }
    return bytes;
}

std::optional<Location> decode(std::string_view bytes) {
    if (bytes.size() != kEncodedSize || bytes[0] != kFormat) return std::nullopt;
    const auto number = [&](std::size_t index) {
        std::uint64_t value = 0;
        for (std::size_t i = 0; i < kNumberSize; ++i) {
            const auto byte = static_cast<unsigned char>(bytes[1 + index * kNumberSize + i]);
            value |= std::uint64_t{byte} << (8 * i);
        }
        return value;
    };
    return Location{number(0), {number(1), number(2)}};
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

Result<void> MetadataStore::put(std::string_view name, const Location& location) {
    if (auto accepting = check_accepting(); !accepting) return accepting;
    return finish(db_->Put(durable(), slice(name), encode(location)));
}

Result<void> MetadataStore::remove(std::string_view name) {
    if (auto accepting = check_accepting(); !accepting) return accepting;
    return finish(db_->Delete(durable(), slice(name)));
}

Result<std::optional<Location>> MetadataStore::get(std::string_view name) const {
    std::string bytes;
    const auto status = db_->Get(rocksdb::ReadOptions(), slice(name), &bytes);
    if (status.IsNotFound()) return std::nullopt;
    if (!status.ok()) return to_error(status);
    const auto location = decode(bytes);
    if (!location) {
        return std::unexpected(Error{ErrorCode::corrupt, "metadata: unknown location format"});
    }
    return location;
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
