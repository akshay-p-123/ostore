#include "metadata/metadata_store.h"

#include <random>

namespace ostore {

Result<std::unique_ptr<MetadataStore>> MetadataStore::open(std::unique_ptr<File> log) {
    auto bytes = log->read_all();
    if (!bytes) return std::unexpected(bytes.error());
    auto recovered = recover(*bytes);
    if (!recovered) return std::unexpected(recovered.error());

    if (recovered->valid_size < bytes->size()) {
        // New records must follow the last valid one, or the next restart would see damage.
        if (auto done = log->truncate(recovered->valid_size); !done) {
            return std::unexpected(done.error());
        }
    }
    if (!recovered->log_id) {
        recovered->log_id = std::random_device{}();
        if (auto done = log->append(encode_log_header(*recovered->log_id)); !done) {
            return std::unexpected(done.error());
        }
    }
    // The last record may have been written but not flushed before the crash. Flush it now,
    // because from here on readers can see it.
    if (auto done = log->flush(); !done) return std::unexpected(done.error());

    std::unique_ptr<MetadataStore> store(new MetadataStore(std::move(log), *recovered->log_id));
    for (Change& change : recovered->changes) {
        store->entries_.insert_or_assign(std::move(change.name), std::move(change.value));
    }
    return store;
}

Result<void> MetadataStore::put(std::string name, std::string value) {
    return commit({std::move(name), std::move(value)});
}

Result<void> MetadataStore::remove(std::string name) {
    return commit({std::move(name), std::nullopt});
}

Result<void> MetadataStore::commit(Change change) {
    auto record = encode(change, log_id_);
    if (!record) return std::unexpected(record.error());

    std::lock_guard lock(mutex_);
    if (failed_) {
        return std::unexpected(Error{ErrorCode::read_only, "an earlier write or flush failed"});
    }
    auto done = log_->append(*record);
    if (done) done = log_->flush();
    if (!done) {
        failed_ = true;
        return done;
    }
    // Only now is the change safe, so only now may readers see it.
    entries_.insert_or_assign(std::move(change.name), std::move(change.value));
    return {};
}

std::optional<std::string> MetadataStore::get(std::string_view name) const {
    std::lock_guard lock(mutex_);
    auto entry = entries_.find(name);
    if (entry == entries_.end()) return std::nullopt;
    return entry->second;
}

std::vector<std::pair<std::string, std::string>> MetadataStore::list(
    std::string_view prefix) const {
    std::lock_guard lock(mutex_);
    std::vector<std::pair<std::string, std::string>> found;
    for (auto entry = entries_.lower_bound(prefix);
         entry != entries_.end() && entry->first.starts_with(prefix); ++entry) {
        if (entry->second) found.emplace_back(entry->first, *entry->second);
    }
    return found;
}

}  // namespace ostore
