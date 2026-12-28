#include "data/data_file.h"

#include <utility>

namespace ostore::data {

DataFile::DataFile(std::unique_ptr<File> file, std::uint64_t size_limit)
    : file_(std::move(file)), size_limit_(size_limit) {}

Result<Range> DataFile::append(std::span<const std::byte> bytes) {
    std::unique_lock lock(mutex_);
    if (failed_) return stopped();
    if (end_ >= size_limit_) {
        return std::unexpected(Error{ErrorCode::full, "the data file is full"});
    }
    const Range range{end_, bytes.size()};
    end_ += range.size;

    // The range belongs to this append alone, so others can write theirs at the same time.
    lock.unlock();
    const auto written = file_->write_at(range.offset, bytes);
    lock.lock();

    if (!written) {
        stop(written.error());
        return std::unexpected(written.error());
    }
    if (auto flushed = wait_for_flush(lock); !flushed) return std::unexpected(flushed.error());
    return range;
}

Result<void> DataFile::wait_for_flush(std::unique_lock<std::mutex>& lock) {
    // A flush that is already running may have started before our bytes were written.
    const std::uint64_t needed = started_ + 1;
    while (finished_ < needed) {
        // Also stops an append that was still writing when a flush failed. That flush may have
        // dropped some of its bytes, and a later flush would not report it.
        if (failed_) return stopped();
        if (started_ > finished_) {
            ++waiting_;
            changed_.wait(lock);
            --waiting_;
            continue;
        }
        // No flush is running, so do the next one for everyone who is waiting.
        const std::uint64_t current = ++started_;
        lock.unlock();
        const auto flushed = file_->flush();
        lock.lock();
        if (flushed) {
            finished_ = current;
            changed_.notify_all();
        } else {
            stop(flushed.error());
        }
    }
    return {};
}

Result<std::vector<std::byte>> DataFile::read(Range range) const {
    return file_->read(range.offset, range.size);
}

std::size_t DataFile::waiting() const {
    std::lock_guard lock(mutex_);
    return waiting_;
}

void DataFile::stop(const Error& error) {
    if (!failed_) failed_ = error;
    changed_.notify_all();
}

std::unexpected<Error> DataFile::stopped() const {
    return std::unexpected(
        Error{ErrorCode::stopped, "an earlier write or flush failed: " + failed_->message});
}

}  // namespace ostore::data
