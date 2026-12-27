#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "metadata/error.h"
#include "metadata/file.h"
#include "metadata/log.h"

namespace ostore {

// A sorted file (SSTable) is written once and never changed:
//
//   blocks   sorted entries, about 4 KiB per block
//   index    for each block: size u32, first name size u32, first name
//   footer   index size u64, magic "OSTSST01", checksum u32
//
// An entry is: kind u8 (1 = put, 2 = delete), name size u32, value size u32, name, value.
// Each block and the index end with a CRC-32C of their contents, included in their size.
inline constexpr std::size_t kBlockTarget = 4096;
inline constexpr std::size_t kFooterSize = 20;

// Names in order. No value marks a deleted name.
using Entries = std::map<std::string, std::optional<std::string>, std::less<>>;

// Writes entries to an empty file and flushes it. The file's directory entry is the caller's job.
[[nodiscard]] Result<void> write_sorted_file(File& file, const Entries& entries);

// Reads a sorted file. Safe to use from several threads.
class SortedFile {
public:
    // Checks the whole file, and fails if any of it is damaged.
    [[nodiscard]] static Result<SortedFile> open(std::unique_ptr<File> file);

    // Returns nothing if this file does not mention the name, so older files must be checked.
    // A change without a value means the name was deleted, so they must not be.
    [[nodiscard]] Result<std::optional<Change>> get(std::string_view name) const;

    // Every entry whose name starts with the prefix, in order, including deleted names.
    [[nodiscard]] Result<std::vector<Change>> list(std::string_view prefix) const;

private:
    struct Block {
        std::string first_name;
        std::uint64_t offset;
        std::size_t size;
    };

    SortedFile(std::unique_ptr<File> file, std::vector<Block> blocks)
        : file_(std::move(file)), blocks_(std::move(blocks)) {}

    // The block that would hold the name. Requires at least one block.
    std::size_t find_block(std::string_view name) const;

    std::unique_ptr<File> file_;
    std::vector<Block> blocks_;
};

}  // namespace ostore
