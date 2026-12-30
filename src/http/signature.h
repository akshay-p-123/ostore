#pragma once

#include <boost/beast/http/fields.hpp>
#include <boost/beast/http/message.hpp>
#include <boost/beast/http/status.hpp>
#include <chrono>
#include <cstddef>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace ostore::http {

// Checks requests that are signed with AWS Signature Version 4 in the Authorization header:
// https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv-create-signed-request.html

using RequestHead = boost::beast::http::request_header<boost::beast::http::fields>;

struct Key {
    std::string id;
    std::string secret;  // must never appear in a response, an error or a log
};

// What the client says about the body. It can only be checked once the body has arrived.
struct BodyClaims {
    std::optional<std::string> sha256;  // nothing if the client left the body out of the signature
    std::optional<std::string> md5;     // as sent, in Base64
};

// Needs only the head of the request. Returns the status to refuse the request with if the
// signature is not valid. Any region is accepted, because the store has none.
[[nodiscard]] std::expected<BodyClaims, boost::beast::http::status> check_signature(
    const RequestHead& request, const Key& key, std::chrono::system_clock::time_point now);

// Reads the whole body, so this is slow for a large one.
[[nodiscard]] bool matches(std::span<const std::byte> body, const BodyClaims& claims);

// Replaces every "%" and its two digits with the byte they stand for. Returns nothing if the digits
// are missing or wrong.
[[nodiscard]] std::optional<std::string> unescape(std::string_view text);

}  // namespace ostore::http
