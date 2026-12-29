#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

#include "data/error.h"
#include "data/file.h"

namespace ostore::data {

// Where an object's bytes are in a data file.
struct Range {
    std::uint64_t offset;
    std::uint64_t size;

    bool operator==(const Range&) const = default;
};

// One large file that holds the bytes of many objects. Appends that wait at the same time
// share a flush. Several threads may use it at the same time.
class DataFile {
public:
    static constexpr std::uint64_t kSizeLimit = std::uint64_t{1} << 30;

    // `file` must be new and empty. A file from before a restart takes no more appends.
    //
    // The limit is checked before each append, so the last object can go past it.
    explicit DataFile(std::unique_ptr<File> file, std::uint64_t size_limit = kSizeLimit);

    // Returns once the bytes are on permanent storage. After an error, they must be treated as
    // lost, though some or all may be in the file.
    [[nodiscard]] Result<Range> append(std::span<const std::byte> bytes);

    // `range` must come from a successful append. Works even if the file takes no more appends.
    [[nodiscard]] Result<std::vector<std::byte>> read(Range range) const;

    // How many appends are waiting for a flush that another append is doing. For tests.
    [[nodiscard]] std::size_t waiting() const;

    // The size of the whole file, with everything in it.
    [[nodiscard]] Result<std::uint64_t> size() const { return file_->size(); }

private:
    // Waits until a flush that starts after this call has succeeded.
    [[nodiscard]] Result<void> wait_for_flush(std::unique_lock<std::mutex>& lock);
    void stop(const Error& error);
    [[nodiscard]] std::unexpected<Error> stopped() const;

    const std::unique_ptr<File> file_;
    const std::uint64_t size_limit_;

    mutable std::mutex mutex_;  // guards everything below, and is never held during disk work
    std::condition_variable changed_;
    std::uint64_t end_ = 0;       // where the next append goes
    std::uint64_t started_ = 0;   // flushes started. At most one runs at a time
    std::uint64_t finished_ = 0;  // the last flush that succeeded
    std::size_t waiting_ = 0;
    std::optional<Error> failed_;  // the first failure. Never cleared
};

}  // namespace ostore::data
