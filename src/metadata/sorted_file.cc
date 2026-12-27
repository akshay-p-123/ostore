#include "metadata/sorted_file.h"

#include <algorithm>
#include <span>
#include <utility>

#include "metadata/bytes.h"

namespace ostore {
namespace {

constexpr std::string_view kMagic = "OSTSST01";
constexpr std::size_t kChecksumSize = 4;

std::unexpected<Error> damaged(const std::string& what) {
    return std::unexpected(Error{ErrorCode::corrupt, "sorted file: " + what});
}

void append_checksum(std::vector<std::byte>& bytes) { append_u32(bytes, crc32c(bytes)); }

// Reads part of a file that ends with a checksum. Returns the contents without it.
Result<std::vector<std::byte>> read_checked(File& file, std::uint64_t offset, std::size_t size) {
    if (size < kChecksumSize) return damaged("impossible size");
    auto bytes = file.read(offset, size);
    if (!bytes) return bytes;
    auto contents = std::span<const std::byte>(*bytes).first(size - kChecksumSize);
    if (crc32c(contents) != read_u32(std::span(*bytes).last(kChecksumSize))) {
        return damaged("bad checksum at byte " + std::to_string(offset));
    }
    bytes->resize(contents.size());
    return bytes;
}

// Takes values from the front of some bytes. Returns nothing if too few are left.
class Cursor {
public:
    explicit Cursor(std::span<const std::byte> rest) : rest_(rest) {}

    bool empty() const { return rest_.empty(); }

    std::optional<std::span<const std::byte>> take(std::size_t size) {
        if (size > rest_.size()) return std::nullopt;
        auto taken = rest_.first(size);
        rest_ = rest_.subspan(size);
        return taken;
    }
    std::optional<std::uint32_t> take_u32() {
        auto bytes = take(4);
        if (!bytes) return std::nullopt;
        return read_u32(*bytes);
    }

private:
    std::span<const std::byte> rest_;
};

std::optional<Change> take_entry(Cursor& cursor) {
    auto kind = cursor.take(1);
    auto name_size = cursor.take_u32();
    auto value_size = cursor.take_u32();
    if (!kind || !name_size || !value_size) return std::nullopt;
    auto name = cursor.take(*name_size);
    auto value = cursor.take(*value_size);
    if (!name || !value) return std::nullopt;

    if ((*kind)[0] == kPut) return Change{to_text(*name), to_text(*value)};
    if ((*kind)[0] == kDelete && value->empty()) return Change{to_text(*name), std::nullopt};
    return std::nullopt;
}

// Calls visit(Change) for each entry in a block until it returns false.
template <typename Visit>
Result<void> visit_block(File& file, std::uint64_t offset, std::size_t size, Visit visit) {
    auto contents = read_checked(file, offset, size);
    if (!contents) return std::unexpected(contents.error());
    Cursor cursor(*contents);
    while (!cursor.empty()) {
        auto entry = take_entry(cursor);
        if (!entry) return damaged("bad entry in the block at byte " + std::to_string(offset));
        if (!visit(std::move(*entry))) return {};
    }
    return {};
}

}  // namespace

Result<void> write_sorted_file(File& file, const Entries& entries) {
    std::vector<std::byte> index;
    std::vector<std::byte> block;
    std::string_view first_name;

    auto finish_block = [&]() -> Result<void> {
        append_checksum(block);
        append_u32(index, static_cast<std::uint32_t>(block.size()));
        append_u32(index, static_cast<std::uint32_t>(first_name.size()));
        append_text(index, first_name);
        auto done = file.append(block);
        block.clear();
        return done;
    };

    for (const auto& [name, value] : entries) {
        if (block.empty()) first_name = name;
        block.push_back(value ? kPut : kDelete);
        append_u32(block, static_cast<std::uint32_t>(name.size()));
        append_u32(block, static_cast<std::uint32_t>(value ? value->size() : 0));
        append_text(block, name);
        if (value) append_text(block, *value);
        if (block.size() >= kBlockTarget) {
            if (auto done = finish_block(); !done) return done;
        }
    }
    if (!block.empty()) {
        if (auto done = finish_block(); !done) return done;
    }

    append_checksum(index);
    std::vector<std::byte> footer;
    std::uint64_t index_size = index.size();
    append_u32(footer, static_cast<std::uint32_t>(index_size));
    append_u32(footer, static_cast<std::uint32_t>(index_size >> 32));
    append_text(footer, kMagic);
    append_checksum(footer);

    if (auto done = file.append(index); !done) return done;
    if (auto done = file.append(footer); !done) return done;
    return file.flush();
}

Result<SortedFile> SortedFile::open(std::unique_ptr<File> file) {
    auto file_size = file->size();
    if (!file_size) return std::unexpected(file_size.error());
    if (*file_size < kFooterSize) return damaged("no footer");
    std::uint64_t footer_offset = *file_size - kFooterSize;

    auto footer = read_checked(*file, footer_offset, kFooterSize);
    if (!footer) return std::unexpected(footer.error());
    auto footer_bytes = std::span<const std::byte>(*footer);
    if (to_text(footer_bytes.subspan(8)) != kMagic) return damaged("not a sorted file");
    std::uint64_t index_size =
        read_u32(footer_bytes) | std::uint64_t{read_u32(footer_bytes.subspan(4))} << 32;
    if (index_size > footer_offset) return damaged("index does not fit");
    std::uint64_t index_offset = footer_offset - index_size;

    auto index = read_checked(*file, index_offset, index_size);
    if (!index) return std::unexpected(index.error());
    std::vector<Block> blocks;
    std::uint64_t offset = 0;
    for (Cursor cursor(*index); !cursor.empty();) {
        auto size = cursor.take_u32();
        auto name_size = cursor.take_u32();
        if (!size || !name_size) return damaged("bad index");
        auto name = cursor.take(*name_size);
        if (!name || *size > index_offset - offset) return damaged("bad index");
        blocks.push_back({to_text(*name), offset, *size});
        offset += *size;
    }
    if (offset != index_offset) return damaged("bytes outside any block");

    // Lookups depend on the order, so check it along with every checksum.
    std::optional<std::string> previous;
    for (const Block& block : blocks) {
        bool first = true;
        bool ordered = true;
        auto done = visit_block(*file, block.offset, block.size, [&](Change entry) {
            if (first && entry.name != block.first_name) ordered = false;
            if (previous && entry.name <= *previous) ordered = false;
            first = false;
            previous = std::move(entry.name);
            return ordered;
        });
        if (!done) return std::unexpected(done.error());
        if (first || !ordered) return damaged("names out of order");
    }
    return SortedFile(std::move(file), std::move(blocks));
}

std::size_t SortedFile::find_block(std::string_view name) const {
    // The last block whose first name is not after `name`.
    auto next = std::ranges::upper_bound(blocks_, name, std::less<>{}, &Block::first_name);
    if (next == blocks_.begin()) return 0;
    return static_cast<std::size_t>(next - blocks_.begin()) - 1;
}

Result<std::optional<Change>> SortedFile::get(std::string_view name) const {
    std::optional<Change> found;
    if (blocks_.empty()) return found;
    const Block& block = blocks_[find_block(name)];
    auto done = visit_block(*file_, block.offset, block.size, [&](Change entry) {
        if (entry.name == name) found = std::move(entry);
        return !found;
    });
    if (!done) return std::unexpected(done.error());
    return found;
}

Result<std::vector<Change>> SortedFile::list(std::string_view prefix) const {
    std::vector<Change> found;
    if (blocks_.empty()) return found;
    bool past_prefix = false;
    for (std::size_t i = find_block(prefix); i < blocks_.size() && !past_prefix; ++i) {
        auto done = visit_block(*file_, blocks_[i].offset, blocks_[i].size, [&](Change entry) {
            if (entry.name.starts_with(prefix)) {
                found.push_back(std::move(entry));
            } else if (entry.name > prefix) {
                past_prefix = true;
            }
            return !past_prefix;
        });
        if (!done) return std::unexpected(done.error());
    }
    return found;
}

}  // namespace ostore
