#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// Building blocks shared by the file formats. Integers are little-endian.
namespace ostore {

// Marks what an entry says about its name.
inline constexpr std::byte kPut{1};
inline constexpr std::byte kDelete{2};

inline void append_u32(std::vector<std::byte>& out, std::uint32_t value) {
    for (int shift = 0; shift < 32; shift += 8) out.push_back(std::byte(value >> shift));
}

// The caller checks that four bytes are there.
inline std::uint32_t read_u32(std::span<const std::byte> in) {
    std::uint32_t value = 0;
    for (int i = 0; i < 4; ++i) value |= std::to_integer<std::uint32_t>(in[i]) << (8 * i);
    return value;
}

inline void append_u64(std::vector<std::byte>& out, std::uint64_t value) {
    append_u32(out, static_cast<std::uint32_t>(value));
    append_u32(out, static_cast<std::uint32_t>(value >> 32));
}

// The caller checks that eight bytes are there.
inline std::uint64_t read_u64(std::span<const std::byte> in) {
    return read_u32(in) | std::uint64_t{read_u32(in.subspan(4))} << 32;
}

inline void append_text(std::vector<std::byte>& out, std::string_view text) {
    auto bytes = std::as_bytes(std::span(text));
    out.insert(out.end(), bytes.begin(), bytes.end());
}

inline std::string to_text(std::span<const std::byte> bytes) {
    return std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size());
}

}  // namespace ostore
