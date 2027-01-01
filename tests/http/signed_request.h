#pragma once

#include <openssl/evp.h>
#include <openssl/hmac.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <format>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>

// Signs requests with AWS Signature Version 4, as a client does. It shares no code with the server.
// The rules are in "Create a signed AWS API request" in the IAM User Guide:
// https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv-create-signed-request.html

inline const std::string kKeyId = "test-key-id";
inline const std::string kSecret = "test-secret-that-must-stay-secret";
inline const std::string kUnsignedPayload = "UNSIGNED-PAYLOAD";

inline std::string digest(const EVP_MD* kind, std::string_view text) {
    unsigned char bytes[EVP_MAX_MD_SIZE];
    unsigned size = 0;
    EVP_Digest(text.data(), text.size(), bytes, &size, kind, nullptr);
    return {reinterpret_cast<const char*>(bytes), size};
}
inline std::string hmac(std::string_view key, std::string_view text) {
    unsigned char bytes[EVP_MAX_MD_SIZE];
    unsigned size = 0;
    HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
         reinterpret_cast<const unsigned char*>(text.data()), text.size(), bytes, &size);
    return {reinterpret_cast<const char*>(bytes), size};
}
inline std::string hex(std::string_view bytes) {
    std::string text;
    for (const char byte : bytes) text += std::format("{:02x}", static_cast<unsigned char>(byte));
    return text;
}
inline std::string base64(std::string_view bytes) {
    std::string text((bytes.size() + 2) / 3 * 4 + 1, '\0');
    text.resize(static_cast<std::size_t>(
        EVP_EncodeBlock(reinterpret_cast<unsigned char*>(text.data()),
                        reinterpret_cast<const unsigned char*>(bytes.data()),
                        static_cast<int>(bytes.size()))));
    return text;
}
inline std::string content_hash(std::string_view body) { return hex(digest(EVP_sha256(), body)); }
inline std::string content_md5(std::string_view body) { return base64(digest(EVP_md5(), body)); }

// Escapes everything except letters, digits, "-", ".", "_", "~" and "/".
inline std::string escape(std::string_view name) {
    std::string escaped;
    for (const char c : name) {
        const bool plain = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                           (c >= '0' && c <= '9') || std::string_view("-._~/").contains(c);
        escaped += plain ? std::string(1, c) : std::format("%{:02X}", static_cast<unsigned char>(c));
    }
    return escaped;
}
// Escapes that are not valid stay as they are.
inline std::string unescape(std::string_view text) {
    const std::string_view digits = "0123456789abcdefABCDEF";
    std::string name;
    for (std::size_t i = 0; i < text.size(); ++i) {
        if (text[i] == '%' && i + 2 < text.size() && digits.contains(text[i + 1]) &&
            digits.contains(text[i + 2])) {
            name += static_cast<char>(std::stoi(std::string(text.substr(i + 1, 2)), nullptr, 16));
            i += 2;
        } else {
            name += text[i];
        }
    }
    return name;
}

struct Request {
    std::string method = {};
    std::string target = {};                     // the path, and the query if there is one
    std::map<std::string, std::string> headers = {};  // with names in lower case
    std::string body = {};
    std::optional<std::size_t> announced_size = {};  // instead of the size of the body
    std::string more_lines = {};                // sent after the headers as they are

    std::string head() const {
        std::string text = method + " " + target + " HTTP/1.1\r\n";
        for (const auto& [name, value] : headers) text += name + ": " + value + "\r\n";
        if ((method == "PUT" || method == "POST") && !headers.contains("transfer-encoding")) {
            text += "content-length: " + std::to_string(announced_size.value_or(body.size())) + "\r\n";
        }
        return text + more_lines + "\r\n";
    }
    std::string bytes() const { return head() + body; }
};

inline std::string signing_key(const std::string& secret, const std::string& date) {
    return hmac(hmac(hmac(hmac("AWS4" + secret, date), "us-east-1"), "s3"), "aws4_request");
}

struct Signing {
    std::string key_id = kKeyId;
    std::string secret = kSecret;
    std::chrono::seconds clock_error{0};
    std::set<std::string> leave_out = {};  // headers that are sent, but not signed
};

// Fills in the headers that signing needs, unless the request has them already. Everything that the
// request holds now is signed, so a test can change it afterwards to make the signature wrong.
inline Request sign(Request request, const Signing& signing = {}) {
    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) +
                     signing.clock_error;
    const auto time = std::format("{:%Y%m%dT%H%M%SZ}", now);
    request.headers.try_emplace("host", "test");
    request.headers.try_emplace("x-amz-date", time);
    request.headers.try_emplace("x-amz-content-sha256", content_hash(request.body));

    const auto question = request.target.find('?');
    const auto path = request.target.substr(0, question);
    // Sorted by name, and by value if a name is repeated, as curl and botocore do.
    std::multiset<std::pair<std::string, std::string>> parameters;
    if (question != std::string::npos) {
        std::string_view rest = std::string_view(request.target).substr(question + 1);
        while (!rest.empty()) {
            const auto one = rest.substr(0, rest.find('&'));
            rest.remove_prefix(std::min(one.size() + 1, rest.size()));
            const auto equals = one.find('=');
            parameters.emplace(one.substr(0, equals),
                               equals == std::string_view::npos ? "" : one.substr(equals + 1));
        }
    }
    std::string query;
    for (const auto& [name, value] : parameters) {
        query += (query.empty() ? "" : "&") + name + "=" + value;
    }

    std::string signed_lines;
    std::string signed_names;
    for (const auto& [name, value] : request.headers) {
        if (signing.leave_out.contains(name)) continue;
        signed_lines += name + ":" + value + "\n";
        signed_names += (signed_names.empty() ? "" : ";") + name;
    }
    const auto canonical = request.method + "\n" + escape(unescape(path)) + "\n" + query + "\n" +
                           signed_lines + "\n" + signed_names + "\n" +
                           request.headers.at("x-amz-content-sha256");

    const auto date = time.substr(0, 8);
    const auto scope = date + "/us-east-1/s3/aws4_request";
    const auto text = "AWS4-HMAC-SHA256\n" + time + "\n" + scope + "\n" + content_hash(canonical);
    const auto key = signing_key(signing.secret, date);
    request.headers["authorization"] = "AWS4-HMAC-SHA256 Credential=" + signing.key_id + "/" + scope +
                                       ", SignedHeaders=" + signed_names +
                                       ", Signature=" + hex(hmac(key, text));
    return request;
}
