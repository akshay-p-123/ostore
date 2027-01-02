#include "http/digest.h"

#include <openssl/hmac.h>

#include <format>
#include <stdexcept>

namespace ostore::http {

std::string digest(const EVP_MD* kind, const void* data, std::size_t size) {
    unsigned char bytes[EVP_MAX_MD_SIZE];
    unsigned length = 0;
    if (EVP_Digest(data, size, bytes, &length, kind, nullptr) != 1) {
        throw std::runtime_error("cannot compute a digest");
    }
    return {reinterpret_cast<const char*>(bytes), length};
}

std::string hmac_sha256(std::string_view key, std::string_view text) {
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

std::string base64(std::string_view bytes) {
    std::string text((bytes.size() + 2) / 3 * 4 + 1, '\0');  // EVP_EncodeBlock adds a zero
    const int length = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(text.data()),
                                       reinterpret_cast<const unsigned char*>(bytes.data()),
                                       static_cast<int>(bytes.size()));
    text.resize(static_cast<std::size_t>(length));
    return text;
}

bool is_sha256_hex(std::string_view text) {
    return text.size() == 64 && text.find_first_not_of("0123456789abcdef") == text.npos;
}

}  // namespace ostore::http
