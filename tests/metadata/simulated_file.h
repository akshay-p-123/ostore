#pragma once

#include <algorithm>
#include <cstddef>
#include <optional>
#include <span>
#include <vector>

#include "metadata/file.h"

// A disk that outlives the store using it. `cached` is what the operating system would show;
// `durable` is what would survive a power failure.
struct SimulatedDisk {
    std::vector<std::byte> cached;
    std::vector<std::byte> durable;
    std::optional<std::size_t> append_fails_after;  // keep this many bytes, then report an error
    bool flush_fails = false;

    // Loses unflushed bytes, except the first `kept` of them.
    void lose_power(std::size_t kept = 0) {
        std::size_t extra = cached.size() > durable.size() ? cached.size() - durable.size() : 0;
        auto from = cached.begin() + static_cast<std::ptrdiff_t>(cached.size() - extra);
        durable.insert(durable.end(), from,
                       from + static_cast<std::ptrdiff_t>(std::min(kept, extra)));
        cached = durable;
        append_fails_after.reset();
        flush_fails = false;
    }
};

class SimulatedFile : public ostore::File {
public:
    explicit SimulatedFile(SimulatedDisk& disk) : disk_(disk) {}

    ostore::Result<std::vector<std::byte>> read_all() override { return disk_.cached; }

    ostore::Result<std::uint64_t> size() override { return disk_.cached.size(); }

    ostore::Result<std::vector<std::byte>> read(std::uint64_t offset, std::size_t size) override {
        if (offset > disk_.cached.size() || size > disk_.cached.size() - offset) {
            return std::unexpected(
                ostore::Error{ostore::ErrorCode::corrupt, "file ends too early"});
        }
        auto from = disk_.cached.begin() + static_cast<std::ptrdiff_t>(offset);
        return std::vector<std::byte>(from, from + static_cast<std::ptrdiff_t>(size));
    }

    ostore::Result<void> append(std::span<const std::byte> bytes) override {
        auto accepted = bytes;
        if (disk_.append_fails_after) {
            accepted = bytes.first(std::min(*disk_.append_fails_after, bytes.size()));
        }
        disk_.cached.insert(disk_.cached.end(), accepted.begin(), accepted.end());
        if (disk_.append_fails_after) return failure();
        return {};
    }

    ostore::Result<void> flush() override {
        if (disk_.flush_fails) return failure();
        disk_.durable = disk_.cached;
        return {};
    }

    ostore::Result<void> truncate(std::uint64_t size) override {
        disk_.cached.resize(size);
        return {};
    }

private:
    static std::unexpected<ostore::Error> failure() {
        return std::unexpected(ostore::Error{ostore::ErrorCode::io, "simulated failure"});
    }

    SimulatedDisk& disk_;
};
