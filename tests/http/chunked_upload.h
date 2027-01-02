#pragma once

#include <algorithm>
#include <cstdint>
#include <format>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "signed_request.h"

// Builds chunked uploads as S3 clients do. It shares no code with the server. The format is in
// "Using trailing checksums" in the S3 User Guide:
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html

inline const std::string kSignedChunks = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
inline const std::string kSignedChunksAndTrailer = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";
inline const std::string kUnsignedChunksAndTrailer = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

// One bit at a time, with the lowest bit first. The polynomial has its bits in reverse order.
inline std::uint64_t crc(std::string_view text, int width, std::uint64_t reversed_polynomial) {
    const std::uint64_t ones = width == 64 ? ~0ULL : (1ULL << width) - 1;
    std::uint64_t state = ones;
    for (const char c : text) {
        state ^= static_cast<unsigned char>(c);
        for (int bit = 0; bit < 8; ++bit) {
            state = (state >> 1) ^ ((state & 1) != 0 ? reversed_polynomial : 0);
        }
    }
    return state ^ ones;
}
inline const std::vector<std::string> kChecksums = {"crc32", "crc32c", "crc64nvme", "sha1", "sha256"};
// In Base64, with the highest byte of a CRC first.
inline std::string checksum(const std::string& kind, std::string_view text) {
    if (kind == "sha1") return base64(digest(EVP_sha1(), text));
    if (kind == "sha256") return base64(digest(EVP_sha256(), text));
    const int width = kind == "crc64nvme" ? 64 : 32;
    const std::uint64_t value = kind == "crc32"       ? crc(text, 32, 0xEDB88320)
                                : kind == "crc32c"    ? crc(text, 32, 0x82F63B78)
                                : kind == "crc64nvme" ? crc(text, 64, 0x9A6C9329AC4BC9B5)
                                                      : throw std::invalid_argument(kind);
    std::string bytes;
    for (int shift = width - 8; shift >= 0; shift -= 8) bytes += static_cast<char>(value >> shift);
    return base64(bytes);
}

struct Upload {
    Request request;
    std::vector<std::string> chunks;     // encoded, and the last one is the final chunk of size 0
    std::string trailer = {};            // with its line ending
    std::string trailer_signature = {};  // the same
    std::string end = "\r\n";

    std::string body() const {
        std::string all;
        for (const auto& chunk : chunks) all += chunk;
        return all + trailer + trailer_signature + end;
    }
    // Call this after any change to the parts. Content-Length always fits the body.
    std::string bytes() const {
        auto whole = request;
        whole.body = body();
        return whole.bytes();
    }
};

struct UploadOptions {
    std::string format = kSignedChunks;
    std::vector<std::string> data = {};  // of each chunk, without the final one
    std::string checksum_kind = "crc32";
    std::optional<std::string> trailer = {};  // sent and signed instead of the right one
    std::string trailer_end = "\r\n";
    std::map<std::string, std::optional<std::string>> headers = {};  // no value: leave it out
    std::string method = "PUT";
};

// HTTP has chunks of its own, for a body whose size is not known when it starts. They say nothing
// about the object, and can hold anything, including parts of the chunks above.
inline std::string http_chunk(std::string_view data) {
    return std::format("{:x}\r\n{}\r\n", data.size(), data);
}
inline std::string http_chunks(std::string_view body, std::size_t size) {
    std::string all;
    for (; !body.empty(); body.remove_prefix(std::min(size, body.size()))) {
        all += http_chunk(body.substr(0, size));
    }
    return all + "0\r\n\r\n";
}

inline Upload chunked_upload(const std::string& target, const UploadOptions& options) {
    std::string object;
    for (const auto& data : options.data) object += data;
    const bool with_signatures = options.format != kUnsignedChunksAndTrailer;
    const bool with_trailer = options.format != kSignedChunks;
    const auto trailer_name = "x-amz-checksum-" + options.checksum_kind;

    Request request{.method = options.method,
                    .target = target,
                    .headers = {{"content-encoding", "aws-chunked"},
                                {"x-amz-content-sha256", options.format},
                                {"x-amz-decoded-content-length", std::to_string(object.size())}}};
    if (with_trailer) request.headers["x-amz-trailer"] = trailer_name;
    for (const auto& [name, value] : options.headers) {
        if (value) {
            request.headers[name] = *value;
        } else {
            request.headers.erase(name);
        }
    }
    Upload upload{.request = sign(request), .chunks = {}};

    const auto time = upload.request.headers.at("x-amz-date");
    const auto date = time.substr(0, 8);
    const auto scope = date + "/us-east-1/s3/aws4_request";
    const auto key = signing_key(kSecret, date);
    const auto& authorization = upload.request.headers.at("authorization");
    auto previous = authorization.substr(authorization.size() - 64);
    const auto sign_next = [&](const std::string& kind, const std::string& hashes) {
        previous = hex(hmac(key, "AWS4-HMAC-SHA256-" + kind + "\n" + time + "\n" + scope + "\n" +
                                     previous + "\n" + hashes));
        return previous;
    };

    auto all = options.data;
    all.emplace_back();
    for (const auto& data : all) {
        auto chunk = std::format("{:x}", data.size());
        if (with_signatures) {
            chunk += ";chunk-signature=" +
                     sign_next("PAYLOAD", content_hash("") + "\n" + content_hash(data));
        }
        upload.chunks.push_back(chunk + "\r\n" + data + (data.empty() ? "" : "\r\n"));
    }
    if (with_trailer) {
        const auto line = options.trailer.value_or(trailer_name + ":" +
                                                   checksum(options.checksum_kind, object));
        upload.trailer = line + options.trailer_end;
        if (with_signatures) {
            upload.trailer_signature = "x-amz-trailer-signature:" +
                                       sign_next("TRAILER", content_hash(line + "\n")) + "\r\n";
        }
    }
    return upload;
}
