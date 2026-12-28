#include "data/record_file.h"

#include <xxhash.h>

#include <algorithm>
#include <concepts>
#include <new>
#include <string_view>
#include <utility>

// The first block of the file, then one record per change. Numbers are lowest byte first.
//
//   file start     marker u64, file id u64, checksum u64
//   record         marker u32, change number u64, removed u8, name size u16, object size u64,
//                  name, checksum u64 of everything before it in the record,
//                  object, checksum u64 of the object
//
// Zeros fill each up to a multiple of kAlignment. Checksums are XXH3 with the file id as seed.
namespace ostore::data {
namespace {

constexpr std::uint64_t kFileMarker = 0x31304154'4144534f;  // "OSDATA01"
constexpr std::uint32_t kRecordMarker = 0x4345524f;         // "OREC"
constexpr std::size_t kChecksumSize = 8;
constexpr std::size_t kFileStartSize = 8 + 8 + kChecksumSize;
constexpr std::size_t kFixedSize = 4 + 8 + 1 + 2 + 8;  // a record up to its name
constexpr std::uint64_t kReadSize = std::uint64_t{1} << 20;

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
    const std::size_t name_size = take_number<std::uint16_t>(rest);
    const auto object_size = take_number<std::uint64_t>(rest);

    // None of these can be trusted before the checksum matches.
    if (end - start < kFixedSize + name_size + kChecksumSize) return std::nullopt;
    const auto name = file.read(start + kFixedSize, name_size + kChecksumSize);
    if (!name) return std::unexpected(name.error());
    const auto name_bytes = std::span(*name).first(name_size);
    auto stored = std::span<const std::byte>(*name).subspan(name_size);
    bytes->insert(bytes->end(), name_bytes.begin(), name_bytes.end());
    if (checksum(id, *bytes) != take_number<std::uint64_t>(stored)) return std::nullopt;

    const std::string text(reinterpret_cast<const char*>(name_bytes.data()), name_size);
    return FoundRecord{{number, text, removed != 0},
                       {start + kFixedSize + name_size + kChecksumSize, object_size}};
}

// Reads in parts, because an object can be large.
Result<bool> object_is_complete(File& file, std::uint64_t id, Range range, std::uint64_t end) {
    const auto left = end - range.offset;
    if (left < kChecksumSize || range.size > left - kChecksumSize) return false;
    const std::unique_ptr<XXH3_state_t, decltype(&XXH3_freeState)> state(XXH3_createState(),
                                                                         &XXH3_freeState);
    if (!state) throw std::bad_alloc();
    XXH3_64bits_reset_withSeed(state.get(), id);
    for (std::uint64_t done = 0; done < range.size;) {
        const auto size = std::min(kReadSize, range.size - done);
        const auto part = file.read(range.offset + done, size);
        if (!part) return std::unexpected(part.error());
        XXH3_64bits_update(state.get(), part->data(), part->size());
        done += size;
    }
    const auto stored = file.read(range.offset + range.size, kChecksumSize);
    if (!stored) return std::unexpected(stored.error());
    std::span<const std::byte> rest(*stored);
    return XXH3_64bits_digest(state.get()) == take_number<std::uint64_t>(rest);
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

RecordFile::RecordFile(std::unique_ptr<File> file, std::uint64_t id, std::uint64_t size_limit)
    : file_(std::move(file), size_limit), id_(id) {}

Result<Range> RecordFile::append(const Change& change, std::span<const std::byte> bytes) {
    if (change.name.size() > kMaxNameSize) {
        return std::unexpected(Error{ErrorCode::invalid, "the name is too long"});
    }
    if (change.removed && !bytes.empty()) {
        return std::unexpected(Error{ErrorCode::invalid, "a DELETE has no bytes"});
    }
    const auto header_size = kFixedSize + change.name.size() + kChecksumSize;
    const auto padded_size = align(header_size + bytes.size() + kChecksumSize);
    Bytes record;
    record.reserve(padded_size);
    append_number(record, kRecordMarker);
    append_number(record, change.number);
    append_number(record, static_cast<std::uint8_t>(change.removed));
    append_number(record, static_cast<std::uint16_t>(change.name.size()));
    append_number(record, std::uint64_t{bytes.size()});
    const auto name = std::as_bytes(std::span(change.name));
    record.insert(record.end(), name.begin(), name.end());
    append_number(record, checksum(id_, record));
    record.insert(record.end(), bytes.begin(), bytes.end());
    append_number(record, checksum(id_, bytes));
    record.resize(padded_size);

    // Everything appended to the file is a multiple of kAlignment long, so this starts at one.
    const auto saved = file_.append(record);
    if (!saved) return std::unexpected(saved.error());
    return Range{saved->offset + header_size, bytes.size()};
}

Result<Bytes> RecordFile::read(Range range) const { return file_.read(range); }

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
    const auto or_damaged = [&](auto read, auto damaged) {
        if (read) return *read;
        if (!result.read_error) result.read_error = read.error();
        return damaged;
    };
    for (auto start = RecordFile::kAlignment; start < *end;) {
        const auto record =
            or_damaged(read_header(file, *id, start, *end), std::optional<FoundRecord>());
        if (!record) {
            // The size is unknown, so the next record could start at any multiple.
            if (!unknown) unknown = start;
            start += RecordFile::kAlignment;
            continue;
        }
        finish_unknown(start);
        const auto range = record->range;
        const bool complete = or_damaged(object_is_complete(file, *id, range, *end), false);
        // Compared this way round because adding a huge size could overflow.
        const auto left = *end - range.offset;
        const auto next = range.size > left || left - range.size < kChecksumSize
                              ? *end
                              : std::min(*end, align(range.offset + range.size + kChecksumSize));
        if (complete) {
            result.records.push_back(*record);
        } else {
            result.suspects.push_back({{start, next - start}, *record});
        }
        start = next;
    }
    finish_unknown(*end);
    return result;
}

}  // namespace ostore::data
