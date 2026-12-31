#include "metadata/metadata_store.h"

#include <rocksdb/db.h>
#include <rocksdb/env.h>
#include <rocksdb/write_batch.h>

#include <algorithm>
#include <cstddef>
#include <utility>

namespace ostore::metadata {
namespace {

using data::Error;
using data::ErrorCode;
using data::Result;

// A saved entry is a format number, then the change number, then the location's file, offset and
// size, then the ETag up to the end. A deleted name has no location and no ETag. Numbers are lowest
// byte first.
constexpr char kFormat = 3;
constexpr std::size_t kNumberSize = 8;
constexpr std::size_t kDeletedSize = 1 + kNumberSize;
constexpr std::size_t kLocatedSize = 1 + 4 * kNumberSize;  // without the ETag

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
        bytes += entry.location->etag;
    }
    return bytes;
}

std::optional<Entry> decode(std::string_view bytes) {
    const bool deleted = bytes.size() == kDeletedSize;
    if ((!deleted && bytes.size() < kLocatedSize) || bytes[0] != kFormat) return std::nullopt;
    const auto number = [&](std::size_t index) {
        std::uint64_t value = 0;
        for (std::size_t i = 0; i < kNumberSize; ++i) {
            const auto byte = static_cast<unsigned char>(bytes[1 + index * kNumberSize + i]);
            value |= std::uint64_t{byte} << (8 * i);
        }
        return value;
    };
    if (deleted) return Entry{number(0), std::nullopt};
    return Entry{number(0), Location{number(1), {number(2), number(3)}, std::string(bytes.substr(kLocatedSize))}};
}

// The first byte of a key says what it is for, so that no object name can be taken for another.
constexpr char kObjectKey = 'o';
std::string object_key(std::string_view name) { return std::string(1, kObjectKey).append(name); }
std::string finished_key(std::uint64_t file) { return "f" + std::to_string(file); }
constexpr auto kLastFileKey = "l";  // the entry has the number of the last file as its change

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

std::unexpected<Error> unknown_format() {
    return std::unexpected(Error{ErrorCode::corrupt, "metadata: unknown entry format"});
}

}  // namespace

Result<std::unique_ptr<MetadataStore>> MetadataStore::open(const std::string& directory,
                                                           bool create, rocksdb::Env* env) {
    rocksdb::Options options;
    options.create_if_missing = create;
    if (env != nullptr) options.env = env;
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
        new MetadataStore(std::unique_ptr<rocksdb::DB>(db)));
}

MetadataStore::MetadataStore(std::unique_ptr<rocksdb::DB> db) : db_(std::move(db)) {}
MetadataStore::~MetadataStore() = default;

Result<std::uint64_t> MetadataStore::next_file(std::uint64_t highest) {
    if (auto accepting = check_accepting(); !accepting) return std::unexpected(accepting.error());
    std::string bytes;
    const auto status = db_->Get(rocksdb::ReadOptions(), kLastFileKey, &bytes);
    if (!status.ok() && !status.IsNotFound()) return to_error(status);
    if (status.ok()) {
        const auto last = decode(bytes);
        if (!last) return unknown_format();
        highest = std::max(highest, last->change);
    }
    const auto next = highest + 1;
    if (auto saved = finish(db_->Put(durable(), kLastFileKey, encode({next, std::nullopt}))); !saved) {
        return std::unexpected(saved.error());
    }
    if (auto saved = save_outside_log(); !saved) return std::unexpected(saved.error());
    return next;
}

Result<void> MetadataStore::mark_finished(std::uint64_t file) {
    if (auto accepting = check_accepting(); !accepting) return accepting;
    return finish(db_->Put(durable(), finished_key(file), ""));
}

Result<bool> MetadataStore::is_finished(std::uint64_t file) const {
    std::string bytes;
    const auto status = db_->Get(rocksdb::ReadOptions(), finished_key(file), &bytes);
    if (status.IsNotFound()) return false;
    if (!status.ok()) return to_error(status);
    return true;
}

Result<void> MetadataStore::save(std::string_view name, const Entry& entry) {
    const std::pair one(std::string(name), entry);
    return save(std::span(&one, 1));
}

Result<void> MetadataStore::save(std::span<const std::pair<std::string, Entry>> entries) {
    rocksdb::WriteBatch batch;
    for (const auto& [name, entry] : entries) {
        if (name.empty()) return std::unexpected(Error{ErrorCode::invalid, "the name is empty"});
        if (const auto status = batch.Put(object_key(name), encode(entry)); !status.ok()) {
            return to_error(status);
        }
    }
    if (auto accepting = check_accepting(); !accepting) return accepting;
    return finish(db_->Write(durable(), &batch));
}

Result<std::optional<Entry>> MetadataStore::get(std::string_view name) const {
    std::string bytes;
    const auto status = db_->Get(rocksdb::ReadOptions(), object_key(name), &bytes);
    if (status.IsNotFound()) return std::nullopt;
    if (!status.ok()) return to_error(status);
    const auto entry = decode(bytes);
    if (!entry) return unknown_format();
    return entry;
}

Result<void> MetadataStore::for_each(
    const std::function<void(std::string_view, const Entry&)>& use) const {
    rocksdb::ReadOptions options;
    options.fill_cache = false;  // reading everything would push out what GETs use
    const std::unique_ptr<rocksdb::Iterator> at(db_->NewIterator(options));
    for (at->Seek(object_key("")); at->Valid() && at->key()[0] == kObjectKey; at->Next()) {
        const auto entry = decode(at->value().ToStringView());
        if (!entry) return unknown_format();
        use(at->key().ToStringView().substr(1), *entry);
    }
    // The loop also ends if an entry cannot be read.
    if (!at->status().ok()) return to_error(at->status());
    return {};
}

Result<void> MetadataStore::forget(const std::vector<std::string>& names) {
    if (auto accepting = check_accepting(); !accepting) return accepting;
    rocksdb::WriteBatch batch;
    for (const auto& name : names) {
        if (const auto status = batch.Delete(object_key(name)); !status.ok()) {
            return to_error(status);
        }
    }
    return finish(db_->Write(durable(), &batch));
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
