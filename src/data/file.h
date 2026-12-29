#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "data/error.h"

namespace ostore::data {

// The file operations a data file needs. Several threads may call them at the same time.
// Tests replace this with a simulated disk.
class File {
public:
    virtual ~File() = default;

    // Writes all the bytes at `offset`. They may be lost in a power failure until a flush that
    // starts after this returns has succeeded. After an error, any part may have been written.
    [[nodiscard]] virtual Result<void> write_at(std::uint64_t offset,
                                                std::span<const std::byte> bytes) = 0;

    // Returns exactly `size` bytes, or an error if the file ends before that.
    [[nodiscard]] virtual Result<std::vector<std::byte>> read(std::uint64_t offset,
                                                              std::size_t size) = 0;

    [[nodiscard]] virtual Result<std::uint64_t> size() = 0;

    // On success, everything written before the call is on permanent storage. After a failure,
    // a later flush can succeed although the earlier bytes were never saved.
    [[nodiscard]] virtual Result<void> flush() = 0;
};

// Makes a new, empty file on Linux, and fails if the name is taken. On success, the name is on
// permanent storage.
[[nodiscard]] Result<std::unique_ptr<File>> create_file(const std::string& directory,
                                                        const std::string& name);

// Opens an existing file for reading only.
[[nodiscard]] Result<std::unique_ptr<File>> open_file(const std::string& directory,
                                                      const std::string& name);

// Deletes a file. A power failure can bring it back. Succeeds if it is already gone.
[[nodiscard]] Result<void> remove_file(const std::string& directory, const std::string& name);

// How full the disk with this directory is, from 0 to 1. Space that only root can use counts as
// used.
[[nodiscard]] Result<double> used_share(const std::string& directory);

// Makes a directory inside `parent` if it is not there. A power failure cannot remove it once
// this returns.
[[nodiscard]] Result<void> create_directory(const std::string& parent, const std::string& name);

}  // namespace ostore::data
