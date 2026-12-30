#pragma once

#include <algorithm>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "data/file.h"

// A disk that can pause, fail and lose power. Like Linux, a failed flush drops the bytes it was
// saving: they can still be read, but no later flush saves them.
class SimulatedDisk {
public:
    static constexpr std::uint64_t kNever = std::numeric_limits<std::uint64_t>::max();

    SimulatedDisk() = default;
    // The disk after a restart, with these bytes on it.
    explicit SimulatedDisk(std::vector<std::byte> bytes) : cached_(bytes), durable_(std::move(bytes)) {}

    // Flushes are numbered from 1. Those after `last` wait until this is raised.
    void allow_flushes(std::uint64_t last) {
        std::lock_guard lock(mutex_);
        allowed_flushes_ = last;
        changed_.notify_all();
    }
    void fail_flush(std::uint64_t number) {
        std::lock_guard lock(mutex_);
        failing_flush_ = number;
    }
    // The write at this offset saves half its bytes, then waits for release_write().
    void pause_write_at(std::uint64_t offset) {
        std::lock_guard lock(mutex_);
        paused_offset_ = offset;
    }
    void release_write() {
        std::lock_guard lock(mutex_);
        paused_offset_ = kNever;
        changed_.notify_all();
    }
    void fail_write_at(std::uint64_t offset) {
        std::lock_guard lock(mutex_);
        failing_offset_ = offset;
    }
    // Reads wait until release_reads().
    void pause_reads() {
        std::lock_guard lock(mutex_);
        reads_are_paused_ = true;
    }
    void release_reads() {
        std::lock_guard lock(mutex_);
        reads_are_paused_ = false;
        changed_.notify_all();
    }
    // Every read that includes this byte fails, as with a bad sector.
    void fail_reads_of(std::uint64_t offset) {
        std::lock_guard lock(mutex_);
        unreadable_offset_ = offset;
    }

    // Changes a byte that was already saved.
    void damage(std::uint64_t offset) {
        std::lock_guard lock(mutex_);
        cached_.at(offset) ^= std::byte{0xff};
    }

    std::uint64_t bytes_read() const {
        std::lock_guard lock(mutex_);
        return bytes_read_;
    }
    std::uint64_t flushes_started() const {
        std::lock_guard lock(mutex_);
        return flushes_;
    }
    std::uint64_t reads_waiting() const {
        std::lock_guard lock(mutex_);
        return reads_waiting_;
    }
    bool write_is_paused() const {
        std::lock_guard lock(mutex_);
        return write_is_paused_;
    }
    // What would be left after a power failure now.
    std::vector<std::byte> durable() const {
        std::lock_guard lock(mutex_);
        return durable_;
    }

private:
    friend class SimulatedFile;
    struct Write {
        std::uint64_t offset;
        std::vector<std::byte> bytes;
    };

    static void put(std::vector<std::byte>& to, std::uint64_t offset,
                    std::span<const std::byte> bytes) {
        to.resize(std::max<std::size_t>(to.size(), offset + bytes.size()));
        std::copy(bytes.begin(), bytes.end(), to.begin() + static_cast<std::ptrdiff_t>(offset));
    }
    void write(std::uint64_t offset, std::span<const std::byte> bytes) {
        put(cached_, offset, bytes);
        dirty_.push_back({offset, {bytes.begin(), bytes.end()}});
    }

    mutable std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<std::byte> cached_;
    std::vector<Write> dirty_;  // written, and not yet taken by a flush
    std::vector<std::byte> durable_;
    std::uint64_t flushes_ = 0;
    std::uint64_t bytes_read_ = 0;
    std::uint64_t allowed_flushes_ = kNever;
    std::uint64_t failing_flush_ = kNever;
    std::uint64_t paused_offset_ = kNever;
    std::uint64_t failing_offset_ = kNever;
    std::uint64_t unreadable_offset_ = kNever;
    std::uint64_t reads_waiting_ = 0;
    bool reads_are_paused_ = false;
    bool write_is_paused_ = false;
};

class SimulatedFile : public ostore::data::File {
public:
    explicit SimulatedFile(SimulatedDisk& disk) : disk_(disk) {}

    ostore::data::Result<void> write_at(std::uint64_t offset,
                                        std::span<const std::byte> bytes) override {
        std::unique_lock lock(disk_.mutex_);
        const auto half = bytes.size() / 2;
        disk_.write(offset, bytes.first(half));
        if (offset == disk_.failing_offset_) return failure();
        if (offset == disk_.paused_offset_) {
            disk_.write_is_paused_ = true;
            disk_.changed_.wait(lock, [&] { return offset != disk_.paused_offset_; });
            disk_.write_is_paused_ = false;
        }
        disk_.write(offset + half, bytes.subspan(half));
        return {};
    }

    ostore::data::Result<std::vector<std::byte>> read(std::uint64_t offset,
                                                      std::size_t size) override {
        std::unique_lock lock(disk_.mutex_);
        ++disk_.reads_waiting_;
        disk_.changed_.wait(lock, [&] { return !disk_.reads_are_paused_; });
        --disk_.reads_waiting_;
        if (offset + size > disk_.cached_.size()) {
            return std::unexpected(
                ostore::data::Error{ostore::data::ErrorCode::corrupt, "file ends too early"});
        }
        if (offset <= disk_.unreadable_offset_ && disk_.unreadable_offset_ < offset + size) {
            return failure();
        }
        disk_.bytes_read_ += size;
        const auto from = disk_.cached_.begin() + static_cast<std::ptrdiff_t>(offset);
        return std::vector<std::byte>(from, from + static_cast<std::ptrdiff_t>(size));
    }

    ostore::data::Result<std::uint64_t> size() override {
        std::lock_guard lock(disk_.mutex_);
        return disk_.cached_.size();
    }

    ostore::data::Result<void> flush() override {
        std::unique_lock lock(disk_.mutex_);
        const auto number = ++disk_.flushes_;
        // Only bytes written before the flush started are covered by it.
        const auto saving = std::exchange(disk_.dirty_, {});
        disk_.changed_.wait(lock, [&] { return number <= disk_.allowed_flushes_; });
        if (number == disk_.failing_flush_) return failure();
        for (const auto& write : saving) SimulatedDisk::put(disk_.durable_, write.offset, write.bytes);
        return {};
    }

private:
    static std::unexpected<ostore::data::Error> failure() {
        return std::unexpected(
            ostore::data::Error{ostore::data::ErrorCode::io, "simulated failure"});
    }

    SimulatedDisk& disk_;
};
