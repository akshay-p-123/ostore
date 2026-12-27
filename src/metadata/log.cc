#include "metadata/log.h"

#include <algorithm>
#include <array>
#include <string_view>
#include <utility>

namespace ostore {
namespace { //hides functions to inside this file

constexpr std::byte kPut{1};
constexpr std::byte kDelete{2};
constexpr std::string_view kMagic = "OSTLOG01";

//lambda function to make a lookup table for checksum calcs (run at compile time)
constexpr std::array<std::uint32_t, 256> kCrcTable = [] { 
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t crc = i;
        for (int bit = 0; bit < 8; ++bit) crc = (crc >> 1) ^ (crc & 1 ? 0x82F63B78u : 0);
        table[i] = crc;
    }
    return table;
}();

void append_u32(std::vector<std::byte>& out, std::uint32_t value) {
    for (int shift = 0; shift < 32; shift += 8) out.push_back(std::byte(value >> shift));
}

// The caller checks that four bytes are there.
std::uint32_t read_u32(std::span<const std::byte> in) {
    std::uint32_t value = 0;
    for (int i = 0; i < 4; ++i) value |= std::to_integer<std::uint32_t>(in[i]) << (8 * i);
    return value;
}

void append_text(std::vector<std::byte>& out, std::string_view text) {
    auto bytes = std::as_bytes(std::span(text));
    out.insert(out.end(), bytes.begin(), bytes.end());
}

std::string to_text(std::span<const std::byte> bytes) {
    return std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size());
}

std::uint32_t record_checksum(std::uint32_t log_id, std::span<const std::byte> length,
                              std::span<const std::byte> payload) {
    std::vector<std::byte> id;
    append_u32(id, log_id);
    return crc32c(payload, crc32c(length, crc32c(id)));
}

struct ParsedRecord {
    Change change;
    std::size_t size;
};

// Returns nothing unless `in` starts with a complete, undamaged record.
std::optional<ParsedRecord> parse(std::span<const std::byte> in, std::uint32_t log_id) {
    if (in.size() < kHeaderSize) return std::nullopt;
    std::size_t length = read_u32(in);
    if (length < kMinPayload || length > kMaxPayload) return std::nullopt;
    if (length > in.size() - kHeaderSize) return std::nullopt;

    auto payload = in.subspan(kHeaderSize, length);
    //compare checksum on read vs. when it was written to disk
    if (record_checksum(log_id, in.first(4), payload) != read_u32(in.subspan(4))) {
        return std::nullopt;
    } 


    std::byte kind = payload[0];
    std::size_t name_size = read_u32(payload.subspan(1));
    auto rest = payload.subspan(kMinPayload);
    if (name_size > rest.size()) return std::nullopt;

    Change change{to_text(rest.first(name_size)), std::nullopt};
    auto value = rest.subspan(name_size);
    if (kind == kPut) {
        change.value = to_text(value);
    } else if (kind != kDelete || !value.empty()) {
        return std::nullopt;
    }
    return ParsedRecord{std::move(change), kHeaderSize + length};
}

}  // namespace

std::uint32_t crc32c(std::span<const std::byte> bytes, std::uint32_t previous) {
    std::uint32_t crc = ~previous;
    for (std::byte b : bytes) {
        crc = (crc >> 8) ^ kCrcTable[(crc ^ std::to_integer<std::uint32_t>(b)) & 0xFF];
    }
    return ~crc;
}

std::vector<std::byte> encode_log_header(std::uint32_t log_id) {
    std::vector<std::byte> header;
    append_text(header, kMagic);
    append_u32(header, log_id);
    append_u32(header, crc32c(header));
    return header;
}

Result<std::vector<std::byte>> encode(const Change& change, std::uint32_t log_id) {
    std::size_t value_size = change.value ? change.value->size() : 0;
    // Recovery rejects longer records, so writing one would lose it.
    if (change.name.size() > kMaxPayload - kMinPayload ||
        value_size > kMaxPayload - kMinPayload - change.name.size()) {
        return std::unexpected(Error{ErrorCode::too_large, "name and value exceed the limit"});
    }

    std::vector<std::byte> payload;
    payload.push_back(change.value ? kPut : kDelete);
    append_u32(payload, static_cast<std::uint32_t>(change.name.size()));
    append_text(payload, change.name);
    if (change.value) append_text(payload, *change.value);

    std::vector<std::byte> record;
    append_u32(record, static_cast<std::uint32_t>(payload.size()));
    append_u32(record, record_checksum(log_id, record, payload));
    record.insert(record.end(), payload.begin(), payload.end());
    return record;
}

Result<RecoveredLog> recover(std::span<const std::byte> log) {
    RecoveredLog result;

    // The header is flushed before the first record is written. So if a crash left it
    // unfinished, nothing can follow it and the log holds no changes.
    if (log.size() < kLogHeaderSize) return result;
    std::uint32_t log_id = read_u32(log.subspan(kMagic.size()));
    if (!std::ranges::equal(log.first(kLogHeaderSize), encode_log_header(log_id))) {
        if (log.size() == kLogHeaderSize) return result;
        return std::unexpected(Error{ErrorCode::corrupt, "damaged log header"});
    }
    result.log_id = log_id;
    result.valid_size = kLogHeaderSize;

    while (auto record = parse(log.subspan(result.valid_size), log_id)) {
        result.changes.push_back(std::move(record->change));
        result.valid_size += record->size;
    }

    // A crash can only damage the last record, because each one is flushed before the next is
    // written. A valid record further on means this is other damage, and dropping the rest
    // would lose acknowledged changes. The damaged length cannot be trusted, so look for a
    // record at every position.
    for (std::size_t at = result.valid_size + 1; at < log.size(); ++at) {
        if (parse(log.subspan(at), log_id)) {
            return std::unexpected(Error{
                ErrorCode::corrupt, "damaged record at byte " + std::to_string(result.valid_size) +
                                        ", but a valid one follows at byte " + std::to_string(at)});
        }
    }
    return result;
}

}  // namespace ostore
