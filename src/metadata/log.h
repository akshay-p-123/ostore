#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "metadata/error.h"

namespace ostore {

// One change to the store. No value means the name was deleted.
struct Change {
    std::string name;
    std::optional<std::string> value;

    bool operator==(const Change&) const = default;
};

// A log starts with this header:
//
//   magic    8 bytes, "OSTLOG01"
//   log id   u32   random, chosen when the log is created
//   checksum u32   CRC-32C of the magic and the log id
//
// Every record's checksum also covers the log id. Clients never see the id, so a record-like
// value they store does not pass for a real record.
inline constexpr std::size_t kLogHeaderSize = 16;

std::vector<std::byte> encode_log_header(std::uint32_t log_id);

// A record in the log, with integers in little-endian order:
//
//   length   u32   size of the payload
//   checksum u32   CRC-32C of the log id, the length and the payload
//   payload        kind u8 (1 = put, 2 = delete), name size u32, name, value
//macros
inline constexpr std::size_t kHeaderSize = 8; 
inline constexpr std::size_t kMinPayload = 5;
inline constexpr std::size_t kMaxPayload = 1 << 20;

std::uint32_t crc32c(std::span<const std::byte> bytes, std::uint32_t previous = 0); //bytes -> checksum

[[nodiscard]] Result<std::vector<std::byte>> encode(const Change& change, std::uint32_t log_id);

struct RecoveredLog {
    std::optional<std::uint32_t> log_id;  // missing if the log was never fully created
    std::vector<Change> changes;
    std::size_t valid_size = 0;  // everything after this is an unfinished last record
};

// Reads back every change in a log. Fails if a damaged record has a valid one after it.
[[nodiscard]] Result<RecoveredLog> recover(std::span<const std::byte> log);

}  // namespace ostore
