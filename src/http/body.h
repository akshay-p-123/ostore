#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "http/s3_error.h"
#include "http/signature.h"

namespace ostore::http {

// The body of a PUT is either the object itself, or the object in chunks, which S3 calls
// "aws-chunked". The chunks are described in "Using trailing checksums" in the S3 User Guide:
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html

struct Checksum {
    std::string_view name;  // of the header or trailer, such as "x-amz-checksum-crc32"
    std::string value;      // as sent, in Base64
};

struct Chunks {
    std::uint64_t object_size = 0;
    std::optional<SignatureChain> signatures;  // nothing if the chunks are not signed
    std::optional<std::string_view> trailer;   // the name of the checksum after the last chunk
};

// What the client says about the body. It can only be checked once the body has arrived.
struct BodyClaims {
    std::optional<std::string> sha256;  // nothing if the signature does not cover the body like this
    std::optional<std::string> md5;     // as sent, in Base64
    std::vector<Checksum> checksums;
    std::optional<Chunks> chunks;
};

// Needs only the head of the request. Returns an error if it asks for something that is malformed, or
// that the server cannot check.
[[nodiscard]] std::expected<BodyClaims, S3Error> body_claims(const RequestHead& request,
                                                             Signed signature);

// Room for an object of this size in chunks of at least 8 KiB, the smallest that S3 allows except for
// the last. The size must be far from the largest number, or this overflows.
[[nodiscard]] constexpr std::uint64_t room_for_chunks(std::uint64_t object_size) {
    constexpr std::uint64_t kSmallestChunk = 8192;
    constexpr std::uint64_t kAroundOneChunk = 128;  // the size, the signature and the line ends
    constexpr std::uint64_t kTrailer = 1024;
    // Besides the full chunks there can be a smaller one, and the final one of size 0.
    return object_size + (object_size / kSmallestChunk + 2) * kAroundOneChunk + kTrailer;
}

// Returns the object, which is a part of the body, or an error if any claim is wrong. Chunks are
// joined in place, so this changes the body. It reads all of it, so it is slow for a large one.
[[nodiscard]] std::expected<std::span<const std::byte>, S3Error> open_body(std::span<std::byte> body,
                                                                          BodyClaims claims);

}  // namespace ostore::http
