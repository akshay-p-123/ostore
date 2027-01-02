#include "data/record_file.h"

#include <xxhash.h>

#include <algorithm>
#include <concepts>
#include <string_view>
#include <utility>

// The first block of the file, then one record per change. Numbers are lowest byte first.
//
//   file start     marker u64, file id u64, checksum u64
//   record         marker u32, change number u64, removed u8, ETag size u8, name size u16,
//                  object size u64, name, ETag, checksum u64 of everything before it in the record,
//                  object, checksum u64 of each kBlockSize bytes of it (the last may be shorter)
//
// Zeros fill each up to a multiple of kAlignment. Checksums are XXH3 with the file id as seed.
namespace ostore::data {
namespace {

constexpr std::uint64_t kFileMarker = 0x33304154'4144534f;  // "OSDATA03"
constexpr std::uint32_t kRecordMarker = 0x4345524f;         // "OREC"
constexpr std::size_t kChecksumSize = 8;
constexpr std::size_t kFileStartSize = 8 + 8 + kChecksumSize;
constexpr std::size_t kFixedSize = 4 + 8 + 1 + 1 + 2 + 8;  // a record up to its name
constexpr std::uint64_t kBlocksPerRead = 256;           // when a whole object is checked

using Bytes = std::vector<std::byte>;

template <std::unsigned_integral T>
void append_number(Bytes& to, T value) {
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        to.push_back(static_cast<std::byte>(value >> (8 * i) & 0xff));
    }
}

// Takes a number from the front of `from`.
template <std::unsigned_integral T>
T take_number(std::span<const std::byte>& from) {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        value |= std::to_integer<std::uint64_t>(from[i]) << (8 * i);
    }
    from = from.subspan(sizeof(T));
    return static_cast<T>(value);
}

std::uint64_t checksum(std::uint64_t id, std::span<const std::byte> bytes) {
    return XXH3_64bits_withSeed(bytes.data(), bytes.size(), id);
}

std::uint64_t align(std::uint64_t offset) {
    return (offset + RecordFile::kAlignment - 1) / RecordFile::kAlignment * RecordFile::kAlignment;
}

// Reads the part of a record before the object. Returns nothing if it is damaged or cut off, or
// if no record starts here.
Result<std::optional<FoundRecord>> read_header(File& file, std::uint64_t id, std::uint64_t start,
                                               std::uint64_t end) {
    if (end - start < kFixedSize + kChecksumSize) return std::nullopt;
    auto bytes = file.read(start, kFixedSize);
    if (!bytes) return std::unexpected(bytes.error());
    std::span<const std::byte> rest(*bytes);
    if (take_number<std::uint32_t>(rest) != kRecordMarker) return std::nullopt;
    const auto number = take_number<std::uint64_t>(rest);
    const auto removed = take_number<std::uint8_t>(rest);
    const std::size_t etag_size = take_number<std::uint8_t>(rest);
    const std::size_t name_size = take_number<std::uint16_t>(rest);
    const auto object_size = take_number<std::uint64_t>(rest);

    // None of these can be trusted before the checksum matches.
    const auto texts_size = name_size + etag_size;
    if (end - start < kFixedSize + texts_size + kChecksumSize) return std::nullopt;
    const auto texts = file.read(start + kFixedSize, texts_size + kChecksumSize);
    if (!texts) return std::unexpected(texts.error());
    const auto text_bytes = std::span(*texts).first(texts_size);
    auto stored = std::span<const std::byte>(*texts).subspan(texts_size);
    bytes->insert(bytes->end(), text_bytes.begin(), text_bytes.end());
    if (checksum(id, *bytes) != take_number<std::uint64_t>(stored)) return std::nullopt;

    const std::string text(reinterpret_cast<const char*>(text_bytes.data()), texts_size);
    return FoundRecord{{number, text.substr(0, name_size), text.substr(name_size), removed != 0},
                       {start + kFixedSize + texts_size + kChecksumSize, object_size}};
}

std::uint64_t block_count(std::uint64_t object_size) {
    return object_size / RecordFile::kBlockSize + (object_size % RecordFile::kBlockSize != 0);
}

// Reads the blocks from `first` up to `last`, and fails if one does not match its checksum.
// `read` takes an offset in the file and a size.
Result<Bytes> read_blocks(const auto& read, std::uint64_t id, Range object, std::uint64_t first,
                          std::uint64_t last) {
    if (first == last) return Bytes();
    const auto begin = first * RecordFile::kBlockSize;
    const auto end = std::min(last * RecordFile::kBlockSize, object.size);
    auto bytes = read(object.offset + begin, end - begin);
    if (!bytes) return bytes;
    const auto checksums = read(object.offset + object.size + first * kChecksumSize,
                                (last - first) * kChecksumSize);
    if (!checksums) return checksums;

    std::span<const std::byte> blocks(*bytes);
    std::span<const std::byte> stored(*checksums);
    for (auto block = first; block < last; ++block) {
        const auto size = std::min<std::size_t>(RecordFile::kBlockSize, blocks.size());
        if (checksum(id, blocks.first(size)) != take_number<std::uint64_t>(stored)) {
            return std::unexpected(
                Error{ErrorCode::corrupt, "block " + std::to_string(block) + " of the object at " +
                                              std::to_string(object.offset) + " is damaged"});
        }
        blocks = blocks.subspan(size);
    }
    return bytes;
}

// Where the object's last checksum ends, or nothing if the file ends before that.
std::optional<std::uint64_t> end_of_record(Range object, std::uint64_t file_end) {
    const auto left = file_end - object.offset;
    if (object.size > left) return std::nullopt;
    const auto checksums = block_count(object.size) * kChecksumSize;
    if (checksums > left - object.size) return std::nullopt;
    return object.offset + object.size + checksums;
}

// Reads in parts, because an object can be large. Fails if a block is damaged.
Result<void> check_object(File& file, std::uint64_t id, Range object) {
    const auto read = [&](std::uint64_t offset, std::uint64_t size) {
        return file.read(offset, size);
    };
    const auto count = block_count(object.size);
    for (std::uint64_t first = 0; first < count; first += kBlocksPerRead) {
        const auto last = std::min(first + kBlocksPerRead, count);
        if (const auto part = read_blocks(read, id, object, first, last); !part) {
            return std::unexpected(part.error());
        }
    }
    return {};
}

Result<std::uint64_t> read_id(File& file, std::uint64_t end) {
    const auto damaged = std::unexpected(Error{ErrorCode::corrupt, "the file's start is damaged"});
    if (end < kFileStartSize) return damaged;
    const auto bytes = file.read(0, kFileStartSize);
    if (!bytes) return std::unexpected(bytes.error());
    std::span<const std::byte> rest(*bytes);
    const auto covered = rest.first(kFileStartSize - kChecksumSize);
    const auto marker = take_number<std::uint64_t>(rest);
    const auto id = take_number<std::uint64_t>(rest);
    if (marker != kFileMarker || checksum(id, covered) != take_number<std::uint64_t>(rest)) {
        return damaged;
    }
    return id;
}

}  // namespace

Result<std::unique_ptr<RecordFile>> RecordFile::create(std::unique_ptr<File> file,
                                                       std::uint64_t id,
                                                       std::uint64_t size_limit) {
    std::unique_ptr<RecordFile> made(new RecordFile(std::move(file), id, size_limit));
    Bytes start;
    append_number(start, kFileMarker);
    append_number(start, id);
    append_number(start, checksum(id, start));
    start.resize(kAlignment);
    if (const auto saved = made->file_.append(start); !saved) {
        return std::unexpected(saved.error());
    }
    return made;
}

Result<std::unique_ptr<RecordFile>> RecordFile::open(std::unique_ptr<File> file) {
    const auto end = file->size();
    if (!end) return std::unexpected(end.error());
    const auto id = read_id(*file, *end);
    if (!id) return std::unexpected(id.error());
    // The size limit of 0 refuses every append. The file's end may hold an unfinished record.
    return std::unique_ptr<RecordFile>(new RecordFile(std::move(file), *id, 0));
}

RecordFile::RecordFile(std::unique_ptr<File> file, std::uint64_t id, std::uint64_t size_limit)
    : file_(std::move(file), size_limit), id_(id) {}

std::uint64_t RecordFile::record_size(std::size_t name_size, std::size_t etag_size,
                                      std::uint64_t object_size) {
    return align(kFixedSize + name_size + etag_size + kChecksumSize + object_size +
                 block_count(object_size) * kChecksumSize);
}

Result<std::uint64_t> RecordFile::records_size() const {
    const auto size = file_.size();
    if (!size) return size;
    return *size - std::min(*size, kAlignment);  // without the file's start
}

Result<Range> RecordFile::append(const Change& change, std::span<const std::byte> bytes) {
    const Record record{change, bytes};
    const auto saved = append(std::span(&record, 1));
    if (!saved) return std::unexpected(saved.error());
    return saved->front();
}

Result<std::vector<Range>> RecordFile::append(std::span<const Record> records) {
    std::uint64_t size = 0;
    for (const auto& [change, bytes] : records) {
        if (change.name.size() > kMaxNameSize) {
            return std::unexpected(Error{ErrorCode::invalid, "the name is too long"});
        }
        if (change.etag.size() > kMaxEtagSize) {
            return std::unexpected(Error{ErrorCode::invalid, "the ETag is too long"});
        }
        if (change.removed && !(bytes.empty() && change.etag.empty())) {
            return std::unexpected(Error{ErrorCode::invalid, "a DELETE has no bytes and no ETag"});
        }
        size += record_size(change.name.size(), change.etag.size(), bytes.size());
    }
    Bytes all;
    all.reserve(size);
    std::vector<Range> ranges;  // of the objects' bytes, first from the start of `all`
    ranges.reserve(records.size());
    for (const auto& [change, bytes] : records) {
        const auto start = all.size();
        append_number(all, kRecordMarker);
        append_number(all, change.number);
        append_number(all, static_cast<std::uint8_t>(change.removed));
        append_number(all, static_cast<std::uint8_t>(change.etag.size()));
        append_number(all, static_cast<std::uint16_t>(change.name.size()));
        append_number(all, std::uint64_t{bytes.size()});
        for (const auto* text : {&change.name, &change.etag}) {
            const auto text_bytes = std::as_bytes(std::span(*text));
            all.insert(all.end(), text_bytes.begin(), text_bytes.end());
        }
        append_number(all, checksum(id_, std::span(all).subspan(start)));
        ranges.push_back({all.size(), bytes.size()});
        all.insert(all.end(), bytes.begin(), bytes.end());
        for (auto rest = bytes; !rest.empty();) {
            const auto block = rest.first(std::min<std::size_t>(kBlockSize, rest.size()));
            append_number(all, checksum(id_, block));
            rest = rest.subspan(block.size());
        }
        all.resize(start + record_size(change.name.size(), change.etag.size(), bytes.size()));
    }

    // Everything appended to the file is a multiple of kAlignment long, so every record starts at
    // one.
    const auto saved = file_.append(all);
    if (!saved) return std::unexpected(saved.error());
    for (auto& range : ranges) range.offset += saved->offset;
    return ranges;
}

Result<Bytes> RecordFile::read(Range object, Range part) const {
    if (part.offset > object.size || part.size > object.size - part.offset) {
        return std::unexpected(Error{ErrorCode::invalid, "the range is not inside the object"});
    }
    if (part.size == 0) return Bytes();
    const auto read = [&](std::uint64_t offset, std::uint64_t size) {
        return file_.read({offset, size});
    };
    const auto first = part.offset / kBlockSize;
    auto bytes = read_blocks(read, id_, object, first, block_count(part.offset + part.size));
    if (!bytes) return bytes;
    // Drop what the first and last blocks hold outside the range.
    const auto extra = static_cast<std::ptrdiff_t>(part.offset - first * kBlockSize);
    bytes->erase(bytes->begin(), bytes->begin() + extra);
    bytes->resize(part.size);
    return bytes;
}

Result<ScanResult> scan(File& file) {
    const auto end = file.size();
    if (!end) return std::unexpected(end.error());
    const auto id = read_id(file, *end);
    if (!id) return std::unexpected(id.error());

    ScanResult result;
    std::optional<std::uint64_t> unknown;  // where a part without a readable header began
    const auto finish_unknown = [&](std::uint64_t until) {
        if (unknown) result.suspects.push_back({{*unknown, until - *unknown}, std::nullopt});
        unknown.reset();
    };
    // A part the disk cannot read is treated as damaged, so that the rest is still found.
    const auto note = [&](const Error& error) {
        if (error.code != ErrorCode::corrupt && !result.read_error) result.read_error = error;
    };
    for (auto start = RecordFile::kAlignment; start < *end;) {
        const auto record = read_header(file, *id, start, *end);
        if (!record) note(record.error());
        if (!record || !*record) {
            // The size is unknown, so the next record could start at any multiple.
            if (!unknown) unknown = start;
            start += RecordFile::kAlignment;
            continue;
        }
        finish_unknown(start);
        const auto& found = **record;
        const auto record_end = end_of_record(found.range, *end);
        const auto next = record_end ? std::min(*end, align(*record_end)) : *end;
        bool complete = record_end.has_value();
        if (complete) {
            const auto checked = check_object(file, *id, found.range);
            if (!checked) note(checked.error());
            complete = checked.has_value();
        }
        if (complete) {
            result.records.push_back(found);
        } else {
            result.suspects.push_back({{start, next - start}, found});
        }
        start = next;
    }
    finish_unknown(*end);
    return result;
}

}  // namespace ostore::data
