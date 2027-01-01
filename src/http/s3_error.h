#pragma once

#include <ostream>  // Boost 1.83's status.hpp needs it, but does not include it

#include <boost/beast/http/status.hpp>
#include <string>
#include <string_view>

namespace ostore::http {

// Why a request was refused. The codes and their statuses are those of S3, because clients decide by
// them what to do next: https://docs.aws.amazon.com/AmazonS3/latest/API/API_Error.html
struct S3Error {
    boost::beast::http::status status;
    std::string_view code;
    std::string_view message;  // for people, so it may differ from the one of S3
};

namespace errors {

using enum boost::beast::http::status;

inline constexpr S3Error kAccessDenied{forbidden, "AccessDenied",
                                       "The request is not signed, or not completely."};
inline constexpr S3Error kAuthorizationHeaderMalformed{
    bad_request, "AuthorizationHeaderMalformed", "The Authorization header is not valid."};
inline constexpr S3Error kBadDigest{bad_request, "BadDigest",
                                    "A checksum in the request does not match the data received."};
inline constexpr S3Error kContentSha256Mismatch{
    bad_request, "XAmzContentSHA256Mismatch",
    "The x-amz-content-sha256 header does not match the data received."};
inline constexpr S3Error kEntityTooLarge{bad_request, "EntityTooLarge",
                                         "The body is larger than this server accepts."};
inline constexpr S3Error kInternalError{internal_server_error, "InternalError",
                                        "The server failed to handle the request."};
inline constexpr S3Error kInvalidAccessKeyId{forbidden, "InvalidAccessKeyId",
                                             "The access key ID does not exist."};
inline constexpr S3Error kInvalidArgument{bad_request, "InvalidArgument",
                                          "A header or the name of the object is not valid."};
inline constexpr S3Error kInvalidDigest{bad_request, "InvalidDigest",
                                        "The Content-MD5 header is not valid."};
inline constexpr S3Error kInvalidRange{range_not_satisfiable, "InvalidRange",
                                       "The object has no bytes in the requested range."};
inline constexpr S3Error kInvalidRequest{bad_request, "InvalidRequest",
                                         "The request or its body is malformed."};
inline constexpr S3Error kInvalidUri{bad_request, "InvalidURI", "The path is not valid."};
inline constexpr S3Error kKeyTooLong{bad_request, "KeyTooLongError",
                                     "The name of the object is too long."};
inline constexpr S3Error kMalformedXml{
    bad_request, "MalformedXML",
    "The XML is broken, or is not a list of 1 to 1000 objects to delete."};
inline constexpr S3Error kMissingContentLength{length_required, "MissingContentLength",
                                               "The size of the object is missing."};
inline constexpr S3Error kMissingSecurityHeader{bad_request, "MissingSecurityHeader",
                                                "The x-amz-content-sha256 header is missing."};
inline constexpr S3Error kNoSuchKey{not_found, "NoSuchKey", "The object does not exist."};
inline constexpr S3Error kNotImplemented{not_implemented, "NotImplemented",
                                         "The server does not support this kind of request."};
inline constexpr S3Error kRequestTimeTooSkewed{
    forbidden, "RequestTimeTooSkewed",
    "The time of the request is too far from the time of the server."};
inline constexpr S3Error kSignatureDoesNotMatch{
    forbidden, "SignatureDoesNotMatch",
    "The signature is wrong. Check the secret access key and how the request is signed."};
inline constexpr S3Error kSlowDown{service_unavailable, "SlowDown",
                                   "The server is busy. Try again more slowly."};

}  // namespace errors

// The body of the response. The path is the one the client sent, and may hold any bytes.
[[nodiscard]] std::string to_xml(const S3Error& error, std::string_view path,
                                 std::string_view request_id);

}  // namespace ostore::http
