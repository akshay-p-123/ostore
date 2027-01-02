#pragma once

#include <openssl/evp.h>

#include <cstddef>
#include <string>
#include <string_view>

namespace ostore::http {

// The results are bytes, not text. These throw if OpenSSL fails.
[[nodiscard]] std::string digest(const EVP_MD* kind, const void* data, std::size_t size);
[[nodiscard]] std::string hmac_sha256(std::string_view key, std::string_view text);

[[nodiscard]] std::string hex(std::string_view bytes);
[[nodiscard]] std::string base64(std::string_view bytes);
[[nodiscard]] bool is_sha256_hex(std::string_view text);

}  // namespace ostore::http
