#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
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

// Writes a sorted file one entry at a time. After an error, the file is unusable.
class SortedFileWriter {
public:
    // The file must be empty. Its directory entry is the caller's job.
    explicit SortedFileWriter(File& file) : file_(file) {}

    // Names must be added in order, each one once. No value marks a deleted name.
    [[nodiscard]] Result<void> add(std::string_view name, const std::optional<std::string>& value);

    // Writes the rest and flushes the file. Nothing may be added after this.
    [[nodiscard]] Result<void> finish();

private:
    Result<void> finish_block();

    File& file_;
    std::vector<std::byte> index_;
    std::vector<std::byte> block_;
    std::string first_name_;  // of the unfinished block
};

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

    // In bytes, on disk.
    std::uint64_t size() const { return size_; }

    // Goes through every entry in order, keeping one block in memory. The sorted file must
    // outlive it.
    class Reader {
    public:
        explicit Reader(const SortedFile& file) : file_(&file) {}

        // Returns nothing after the last entry.
        [[nodiscard]] Result<std::optional<Change>> next();

    private:
        const SortedFile* file_;
        std::size_t next_block_ = 0;
        std::vector<Change> entries_;  // of the block before next_block_
        std::size_t next_entry_ = 0;
    };

private:
    struct Block {
        std::string first_name;
        std::uint64_t offset;
        std::size_t size;
    };

    SortedFile(std::unique_ptr<File> file, std::uint64_t size, std::vector<Block> blocks)
        : file_(std::move(file)), size_(size), blocks_(std::move(blocks)) {}

    // The block that would hold the name. Requires at least one block.
    std::size_t find_block(std::string_view name) const;

    std::unique_ptr<File> file_;
    std::uint64_t size_;
    std::vector<Block> blocks_;
};

// Merges sorted files into an empty file and flushes it. The files must be neighbors in age,
// oldest first. Of several entries for one name, only the newest is kept.
//
// `includes_oldest` says that the store has no sorted file older than these. Only then are
// deleted names left out. Otherwise an older file could bring back a deleted value.
[[nodiscard]] Result<void> merge_sorted_files(
    std::span<const std::shared_ptr<const SortedFile>> files, bool includes_oldest, File& output);

}  // namespace ostore
