#include "http/body.h"

#include <algorithm>
#include <array>
#include <boost/beast/core/string.hpp>
#include <boost/crc.hpp>
#include <charconv>
#include <cstring>
#include <utility>

#include "http/digest.h"

namespace ostore::http {
namespace {

using boost::beast::iequals;

constexpr std::string_view kChecksumPrefix = "x-amz-checksum-";
constexpr std::string_view kLineEnd = "\r\n";

template <typename Crc>
std::string crc(std::span<const std::byte> data) {
    Crc crc;
    crc.process_bytes(data.data(), data.size());
    const auto value = crc.checksum();
    std::string bytes;  // the highest byte first
    for (int shift = static_cast<int>(sizeof value) * 8 - 8; shift >= 0; shift -= 8) {
        bytes += static_cast<char>((value >> shift) & 0xFF);
    }
    return bytes;
}

using Crc32 = boost::crc_32_type;
using Crc32c = boost::crc_optimal<32, 0x1EDC6F41, 0xFFFFFFFF, 0xFFFFFFFF, true, true>;
using Crc64Nvme = boost::crc_optimal<64, 0xAD93D23594C93659, ~0ULL, ~0ULL, true, true>;

struct ChecksumKind {
    std::string_view name;
    std::string (*compute)(std::span<const std::byte>);
};
constexpr std::array<ChecksumKind, 5> kChecksumKinds = {{
    {"x-amz-checksum-crc32", crc<Crc32>},
    {"x-amz-checksum-crc32c", crc<Crc32c>},
    {"x-amz-checksum-crc64nvme", crc<Crc64Nvme>},
    {"x-amz-checksum-sha1",
     [](std::span<const std::byte> data) { return digest(EVP_sha1(), data.data(), data.size()); }},
    {"x-amz-checksum-sha256",
     [](std::span<const std::byte> data) { return digest(EVP_sha256(), data.data(), data.size()); }},
}};

bool names_a_checksum(std::string_view name) {
    return iequals(name.substr(0, kChecksumPrefix.size()), kChecksumPrefix);
}

const ChecksumKind* find_kind(std::string_view name) {
    const auto kind = std::ranges::find_if(
        kChecksumKinds, [&](const ChecksumKind& known) { return iequals(known.name, name); });
    return kind == kChecksumKinds.end() ? nullptr : &*kind;
}

bool matches(std::span<const std::byte> object, const Checksum& checksum) {
    return base64(find_kind(checksum.name)->compute(object)) == checksum.value;
}

std::optional<std::uint64_t> parse_number(std::string_view text, int base) {
    std::uint64_t number = 0;
    const auto* const end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, number, base);
    if (parsed.ec != std::errc() || parsed.ptr != end) return std::nullopt;
    return number;
}

std::string_view as_text(std::span<const std::byte> bytes) {
    return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

std::string sha256_hex(std::string_view text) {
    return hex(digest(EVP_sha256(), text.data(), text.size()));
}

// Takes the text before the next line end, and the line end, from the front.
std::optional<std::string_view> take_line(std::string_view& rest) {
    const auto end = rest.find(kLineEnd);
    if (end == rest.npos) return std::nullopt;
    const auto line = rest.substr(0, end);
    rest.remove_prefix(end + kLineEnd.size());
    return line;
}

// Takes a signature of the form <label><64 digits>.
std::optional<std::string_view> signature_in(std::string_view text, std::string_view label) {
    if (!text.starts_with(label)) return std::nullopt;
    text.remove_prefix(label.size());
    if (!is_sha256_hex(text)) return std::nullopt;
    return text;
}

// Moves the data of all chunks to the front of the body. A signed chunk is
//   <size in hexadecimal>;chunk-signature=<64 digits>\r\n<data>\r\n
// and an unsigned one has only the size before the first line end. The last chunk has size 0 and no
// data. The checksum follows it if there is one, then its signature if the chunks are signed, and
// then an empty line.
std::expected<std::span<const std::byte>, S3Error> join_chunks(std::span<std::byte> body,
                                                               Chunks chunks,
                                                               std::vector<Checksum>& checksums) {
    const auto malformed = std::unexpected(errors::kInvalidRequest);
    const std::string hash_of_nothing = sha256_hex("");
    std::string_view rest = as_text(body);
    std::size_t joined = 0;
    while (true) {
        const auto line = take_line(rest);
        if (!line) return malformed;
        const auto digits = line->substr(0, line->find(';'));
        const auto after_size = line->substr(digits.size());
        const auto size = parse_number(digits, 16);
        // Compared with what is left, because adding to a size from the client could overflow.
        if (!size || *size > rest.size()) return malformed;
        const auto data = rest.substr(0, *size);

        if (chunks.signatures) {
            const auto signature = signature_in(after_size, ";chunk-signature=");
            if (!signature) return malformed;
            if (!chunks.signatures->accept("AWS4-HMAC-SHA256-PAYLOAD",
                                           hash_of_nothing + "\n" + sha256_hex(data), *signature)) {
                return std::unexpected(errors::kSignatureDoesNotMatch);
            }
        } else if (!after_size.empty()) {
            return malformed;
        }
        if (data.empty()) break;

        rest.remove_prefix(data.size());
        if (!rest.starts_with(kLineEnd)) return malformed;
        rest.remove_prefix(kLineEnd.size());
        // The size line came before this data, so it only moves towards the front.
        std::memmove(body.data() + joined, data.data(), data.size());
        joined += data.size();
    }

    if (chunks.trailer) {
        auto line = take_line(rest);
        if (!line) return malformed;
        if (line->ends_with('\n')) line->remove_suffix(1);  // some clients end it with \n\r\n
        const auto colon = line->find(':');
        if (colon == line->npos || !iequals(line->substr(0, colon), *chunks.trailer)) {
            return malformed;
        }
        const std::string value(line->substr(colon + 1));
        if (chunks.signatures) {
            const auto signature_line = take_line(rest);
            const auto signature = signature_in(signature_line.value_or(""), "x-amz-trailer-signature:");
            if (!signature) return malformed;
            const auto signed_line = std::string(*chunks.trailer) + ":" + value + "\n";
            if (!chunks.signatures->accept("AWS4-HMAC-SHA256-TRAILER", sha256_hex(signed_line),
                                           *signature)) {
                return std::unexpected(errors::kSignatureDoesNotMatch);
            }
        }
        checksums.push_back({*chunks.trailer, value});
    }
    if (rest != kLineEnd || joined != chunks.object_size) return malformed;
    return body.first(joined);
}

// Whether this could be an MD5: 16 bytes in Base64 are 22 characters and "==".
bool is_md5_base64(std::string_view text) {
    const auto is_digit = [](char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
               c == '+' || c == '/';
    };
    return text.size() == 24 && text.ends_with("==") &&
           std::ranges::all_of(text.substr(0, 22), is_digit);
}

}  // namespace

std::expected<BodyClaims, S3Error> body_claims(const RequestHead& request, Signed signature) {
    const auto malformed = std::unexpected(errors::kInvalidArgument);
    using boost::beast::http::verb;
    const bool has_body = request.method() == verb::put || request.method() == verb::post;
    const std::string_view content = signature.content_sha256;
    BodyClaims claims;

    if (content.starts_with("STREAMING-")) {
        if (!has_body) return malformed;
        const bool signed_chunks = content == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" ||
                                   content == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";
        if (!signed_chunks && content != "STREAMING-UNSIGNED-PAYLOAD-TRAILER") {
            return std::unexpected(errors::kNotImplemented);
        }
        const auto size = parse_number(values_of(request, "x-amz-decoded-content-length").value_or(""), 10);
        if (!size) return malformed;
        claims.chunks.emplace(Chunks{.object_size = *size, .signatures = {}, .trailer = {}});
        if (signed_chunks) claims.chunks->signatures = std::move(signature.chain);
    } else if (is_sha256_hex(content)) {
        claims.sha256 = content;
    } else if (content != "UNSIGNED-PAYLOAD") {
        return malformed;
    }
    if (!has_body) return claims;

    // Any other encoding would have to be kept with the object, and sent with it on a GET.
    const auto encoding = values_of(request, "content-encoding");
    if (encoding && !(claims.chunks && *encoding == "aws-chunked")) {
        return std::unexpected(errors::kNotImplemented);
    }

    const auto trailer = values_of(request, "x-amz-trailer");
    if (trailer.has_value() != content.ends_with("-TRAILER")) return malformed;
    if (trailer) {
        const auto* const kind = find_kind(*trailer);
        if (kind == nullptr) {
            return std::unexpected(names_a_checksum(*trailer) ? errors::kNotImplemented
                                                              : errors::kInvalidArgument);
        }
        claims.chunks->trailer = kind->name;
    }
    for (const auto& header : request) {
        if (!names_a_checksum(header.name_string())) continue;
        const auto* const kind = find_kind(header.name_string());
        // Ignoring it would let the client believe that its data was checked.
        if (kind == nullptr) return std::unexpected(errors::kNotImplemented);
        claims.checksums.push_back({kind->name, *values_of(request, kind->name)});
    }
    claims.md5 = values_of(request, "content-md5");
    if (claims.md5 && !is_md5_base64(*claims.md5)) return std::unexpected(errors::kInvalidDigest);
    return claims;
}

std::expected<std::span<const std::byte>, S3Error> open_body(std::span<std::byte> body,
                                                             BodyClaims claims) {
    std::span<const std::byte> object = body;
    if (claims.chunks) {
        const auto joined = join_chunks(body, std::move(*claims.chunks), claims.checksums);
        if (!joined) return joined;
        object = *joined;
    }
    if (claims.sha256 && sha256_hex(as_text(object)) != *claims.sha256) {
        return std::unexpected(errors::kContentSha256Mismatch);
    }
    const bool right =
        (!claims.md5 || base64(digest(EVP_md5(), object.data(), object.size())) == *claims.md5) &&
        std::ranges::all_of(claims.checksums,
                            [&](const Checksum& checksum) { return matches(object, checksum); });
    if (!right) return std::unexpected(errors::kBadDigest);
    return object;
}

}  // namespace ostore::http
