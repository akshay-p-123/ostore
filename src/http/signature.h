#pragma once

#include <boost/beast/http/fields.hpp>
#include <boost/beast/http/message.hpp>
#include <boost/beast/http/status.hpp>
#include <chrono>
#include <expected>
#include <optional>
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

// Signatures that each include the one before them, so that nothing between them can be changed,
// removed or moved. The first one is the signature of the request.
class SignatureChain {
public:
    SignatureChain(std::string signing_key, std::string time_and_scope, std::string first);
    // Whether this is the right signature for the next text. If it is not, the chain does not move.
    [[nodiscard]] bool accept(std::string_view algorithm, std::string_view text,
                              std::string_view signature);

private:
    std::string signing_key_;  // made from the secret, so it must stay secret too
    std::string time_and_scope_;
    std::string previous_;
};

struct Signed {
    std::string content_sha256;  // the header that says how the signature covers the body
    SignatureChain chain;
};

// Needs only the head of the request. Returns the status to refuse the request with if the
// signature is not valid. Any region is accepted, because the store has none.
[[nodiscard]] std::expected<Signed, boost::beast::http::status> check_signature(
    const RequestHead& request, const Key& key, std::chrono::system_clock::time_point now);

// Every value sent with this name, or nothing if there is none.
[[nodiscard]] std::optional<std::string> values_of(const RequestHead& request, std::string_view name);

// Replaces every "%" and its two digits with the byte they stand for. Returns nothing if the digits
// are missing or wrong.
[[nodiscard]] std::optional<std::string> unescape(std::string_view text);

}  // namespace ostore::http
