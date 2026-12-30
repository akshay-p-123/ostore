#include "http/signature.h"

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#include <algorithm>
#include <charconv>
#include <format>
#include <sstream>
#include <stdexcept>
#include <utility>
#include <vector>

namespace ostore::http {
namespace {

using boost::beast::http::field;
using boost::beast::http::status;

constexpr std::string_view kAlgorithm = "AWS4-HMAC-SHA256";
constexpr std::string_view kUnsignedPayload = "UNSIGNED-PAYLOAD";
constexpr auto kMaxClockDifference = std::chrono::minutes(15);

std::string digest(const EVP_MD* kind, const void* data, std::size_t size) {
    unsigned char bytes[EVP_MAX_MD_SIZE];
    unsigned length = 0;
    if (EVP_Digest(data, size, bytes, &length, kind, nullptr) != 1) {
        throw std::runtime_error("cannot compute a digest");
    }
    return {reinterpret_cast<const char*>(bytes), length};
}

std::string hmac(std::string_view key, std::string_view text) {
    unsigned char bytes[EVP_MAX_MD_SIZE];
    unsigned length = 0;
    if (HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
             reinterpret_cast<const unsigned char*>(text.data()), text.size(), bytes,
             &length) == nullptr) {
        throw std::runtime_error("cannot compute an HMAC");
    }
    return {reinterpret_cast<const char*>(bytes), length};
}

std::string hex(std::string_view bytes) {
    std::string text;
    for (const char byte : bytes) text += std::format("{:02x}", static_cast<unsigned char>(byte));
    return text;
}

bool is_sha256_hex(std::string_view text) {
    return text.size() == 64 && text.find_first_not_of("0123456789abcdef") == text.npos;
}

std::string escape(std::string_view text, std::string_view also_plain = "") {
    std::string escaped;
    for (const char c : text) {
        const bool plain = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                           (c >= '0' && c <= '9') || std::string_view("-._~").contains(c) ||
                           also_plain.contains(c);
        if (plain) {
            escaped += c;
        } else {
            escaped += std::format("%{:02X}", static_cast<unsigned char>(c));
        }
    }
    return escaped;
}

std::vector<std::string_view> split(std::string_view text, char separator) {
    std::vector<std::string_view> parts;
    while (true) {
        const auto end = text.find(separator);
        parts.push_back(text.substr(0, end));
        if (end == text.npos) return parts;
        text.remove_prefix(end + 1);
    }
}

// Removes spaces at both ends, and turns each run of spaces inside into one.
std::string trim(std::string_view value) {
    std::string trimmed;
    for (const char c : value) {
        const bool space = c == ' ' || c == '\t';
        if (!space) {
            trimmed += c;
        } else if (!trimmed.empty() && trimmed.back() != ' ') {
            trimmed += ' ';
        }
    }
    if (trimmed.ends_with(' ')) trimmed.pop_back();
    return trimmed;
}

// Every value sent with this name, or nothing if there is none. Taking only the first would let
// someone add another one to a signed request unnoticed.
std::optional<std::string> values_of(const RequestHead& request, std::string_view name) {
    std::optional<std::string> values;
    const auto [begin, end] = request.equal_range(name);
    for (auto header = begin; header != end; ++header) {
        values = (values ? *values + "," : "") + trim(header->value());
    }
    return values;
}

struct Authorization {
    std::string_view key_id;
    std::string_view date;
    std::string_view region;
    std::string_view scope;  // the date, region, service and "aws4_request"
    std::string_view signed_headers;
    std::string_view signature;
};

// AWS4-HMAC-SHA256 Credential=<id>/<scope>, SignedHeaders=<name>;<name>, Signature=<64 digits>
std::optional<Authorization> parse(std::string_view text) {
    if (!text.starts_with(kAlgorithm)) return std::nullopt;
    text.remove_prefix(kAlgorithm.size());
    if (!text.starts_with(' ')) return std::nullopt;

    std::optional<std::string_view> credential;
    std::optional<std::string_view> headers;
    std::optional<std::string_view> signature;
    for (auto part : split(text, ',')) {
        part.remove_prefix(std::min(part.find_first_not_of(' '), part.size()));
        const auto equals = part.find('=');
        if (equals == part.npos) return std::nullopt;
        const auto name = part.substr(0, equals);
        auto* const value = name == "Credential"      ? &credential
                            : name == "SignedHeaders" ? &headers
                            : name == "Signature"     ? &signature
                                                      : nullptr;
        if (value == nullptr || *value) return std::nullopt;
        *value = part.substr(equals + 1);
    }
    if (!credential || !headers || !signature || !is_sha256_hex(*signature)) return std::nullopt;

    const auto parts = split(*credential, '/');
    if (parts.size() != 5 || std::ranges::contains(parts, std::string_view()) ||
        parts[3] != "s3" || parts[4] != "aws4_request") {
        return std::nullopt;
    }
    const auto names = split(*headers, ';');
    if (std::ranges::contains(names, std::string_view())) return std::nullopt;
    return Authorization{.key_id = parts[0],
                         .date = parts[1],
                         .region = parts[2],
                         .scope = credential->substr(parts[0].size() + 1),
                         .signed_headers = *headers,
                         .signature = *signature};
}

std::optional<std::chrono::sys_seconds> parse_time(const std::string& text) {
    std::istringstream stream(text);
    std::chrono::sys_seconds time;
    stream >> std::chrono::parse("%Y%m%dT%H%M%SZ", time);
    // Formatting it again finds everything that parsing is not strict about.
    if (!stream || std::format("{:%Y%m%dT%H%M%SZ}", time) != text) return std::nullopt;
    return time;
}

// The parameters in the order and spelling that is signed.
std::optional<std::string> canonical_query(std::string_view query) {
    std::vector<std::pair<std::string, std::string>> parameters;
    for (const auto parameter : split(query, '&')) {
        if (parameter.empty()) continue;
        const auto equals = parameter.find('=');
        const auto name = unescape(parameter.substr(0, equals));
        const auto value = unescape(equals == parameter.npos ? "" : parameter.substr(equals + 1));
        if (!name || !value) return std::nullopt;
        parameters.emplace_back(escape(*name), escape(*value));
    }
    std::ranges::sort(parameters);
    std::string text;
    for (const auto& [name, value] : parameters) {
        text += (text.empty() ? "" : "&") + name + "=" + value;
    }
    return text;
}

}  // namespace

std::optional<std::string> unescape(std::string_view text) {
    std::string bytes;
    for (std::size_t i = 0; i < text.size(); ++i) {
        if (text[i] != '%') {
            bytes.push_back(text[i]);
            continue;
        }
        const auto digits = text.substr(i + 1, 2);
        unsigned char byte = 0;
        const auto end = digits.data() + digits.size();
        const auto parsed = std::from_chars(digits.data(), end, byte, 16);
        if (digits.size() != 2 || parsed.ec != std::errc() || parsed.ptr != end) {
            return std::nullopt;
        }
        bytes.push_back(static_cast<char>(byte));
        i += 2;
    }
    return bytes;
}

std::expected<BodyClaims, status> check_signature(const RequestHead& request, const Key& key,
                                                  std::chrono::system_clock::time_point now) {
    const auto header = values_of(request, "authorization");
    if (!header) return std::unexpected(status::forbidden);
    const auto authorization = parse(*header);
    if (!authorization) return std::unexpected(status::bad_request);

    const auto sha256 = values_of(request, "x-amz-content-sha256");
    if (!sha256 || (*sha256 != kUnsignedPayload && !is_sha256_hex(*sha256))) {
        return std::unexpected(status::bad_request);
    }

    const std::string_view target = request.target();
    const auto question = target.find('?');
    const auto path = unescape(target.substr(0, question));
    const auto query =
        canonical_query(question == target.npos ? std::string_view() : target.substr(question + 1));
    if (!path || !query) return std::unexpected(status::bad_request);

    const auto time_text = values_of(request, "x-amz-date").value_or("");
    const auto time = parse_time(time_text);
    if (!time || !time_text.starts_with(authorization->date) || authorization->date.size() != 8 ||
        std::chrono::abs(now - *time) > kMaxClockDifference) {
        return std::unexpected(status::forbidden);
    }

    const auto names = split(authorization->signed_headers, ';');
    if (!std::ranges::contains(names, "host")) return std::unexpected(status::forbidden);
    for (const auto& sent : request) {
        std::string name(sent.name_string());
        std::ranges::transform(name, name.begin(), [](char c) {
            return c >= 'A' && c <= 'Z' ? static_cast<char>(c - 'A' + 'a') : c;
        });
        if (name.starts_with("x-amz-") && !std::ranges::contains(names, name)) {
            return std::unexpected(status::forbidden);
        }
    }

    std::string canonical(request.method_string());
    canonical += "\n" + escape(*path, "/") + "\n" + *query + "\n";
    for (const auto name : names) {
        const auto values = values_of(request, name);
        if (!values) return std::unexpected(status::forbidden);
        canonical.append(name).append(":").append(*values).append("\n");
    }
    canonical.append("\n").append(authorization->signed_headers).append("\n").append(*sha256);

    std::string text(kAlgorithm);
    text.append("\n").append(time_text).append("\n").append(authorization->scope).append("\n");
    text += hex(digest(EVP_sha256(), canonical.data(), canonical.size()));

    const auto day_key = hmac("AWS4" + key.secret, authorization->date);
    const auto signing_key = hmac(hmac(hmac(day_key, authorization->region), "s3"), "aws4_request");
    const auto expected = hex(hmac(signing_key, text));
    // Takes equally long wherever the first difference is, so that the time does not help to guess
    // a signature one digit at a time.
    const bool valid = CRYPTO_memcmp(expected.data(), authorization->signature.data(),
                                     expected.size()) == 0;
    if (!valid || authorization->key_id != key.id) return std::unexpected(status::forbidden);

    BodyClaims claims;
    if (*sha256 != kUnsignedPayload) claims.sha256 = *sha256;
    claims.md5 = values_of(request, "content-md5");
    return claims;
}

bool matches(std::span<const std::byte> body, const BodyClaims& claims) {
    if (claims.sha256 && hex(digest(EVP_sha256(), body.data(), body.size())) != *claims.sha256) {
        return false;
    }
    if (!claims.md5) return true;
    const auto md5 = digest(EVP_md5(), body.data(), body.size());
    unsigned char encoded[25];  // 24 characters for 16 bytes, and a zero
    EVP_EncodeBlock(encoded, reinterpret_cast<const unsigned char*>(md5.data()), 16);
    return *claims.md5 == reinterpret_cast<const char*>(encoded);
}

}  // namespace ostore::http
