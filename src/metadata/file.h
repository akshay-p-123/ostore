#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "metadata/error.h"

namespace ostore {

// The file operations the log needs. Tests replace this with a simulated disk.
class File { //this is an abstract base class representing a file for the log system
public:
    virtual ~File() = default;

    [[nodiscard]] virtual Result<std::vector<std::byte>> read_all() = 0; //child class needs to implement

    [[nodiscard]] virtual Result<std::uint64_t> size() = 0;

    // Returns exactly `size` bytes, or an error if the file ends before that.
    [[nodiscard]] virtual Result<std::vector<std::byte>> read(std::uint64_t offset,
                                                              std::size_t size) = 0;

    // Adds bytes at the end. They may be lost in a power failure until flush() succeeds.
    // After an error, any part of the bytes may have been added.
    [[nodiscard]] virtual Result<void> append(std::span<const std::byte> bytes) = 0; // std::span does not own the memory or copy it
    // append can read this collection of bytes but cannot modify it
    // always use regular types or const types with std span

    // Returns success only when everything written so far is on permanent storage.
    [[nodiscard]] virtual Result<void> flush() = 0;

    [[nodiscard]] virtual Result<void> truncate(std::uint64_t size) = 0;
};

// Opens or creates a file on Linux. When this returns, the file's name is on permanent
// storage and no other process has the file open through this function.
[[nodiscard]] Result<std::unique_ptr<File>> open_file(const std::string& path);

// The files of one store. Names are plain file names, without a path.
class Directory {
public:
    virtual ~Directory() = default;

    [[nodiscard]] virtual Result<std::vector<std::string>> list() = 0;

    // Opens a file that must already exist.
    [[nodiscard]] virtual Result<std::unique_ptr<File>> open(const std::string& name) = 0;

    // Makes a new, empty file, and fails if the name is taken. On success, the name is on
    // permanent storage.
    [[nodiscard]] virtual Result<std::unique_ptr<File>> create(const std::string& name) = 0;

    // Renames a file, replacing any file called `to`. After a crash, `to` is either the old
    // file or the new one. On success, it is permanently the new one.
    [[nodiscard]] virtual Result<void> replace(const std::string& from, const std::string& to) = 0;

    // Deletes a file. It may come back after a power failure.
    [[nodiscard]] virtual Result<void> remove(const std::string& name) = 0;
};

// Opens an existing directory on Linux, and keeps other processes from opening it this way.
[[nodiscard]] Result<std::unique_ptr<Directory>> open_directory(const std::string& path);

}  // namespace ostore
