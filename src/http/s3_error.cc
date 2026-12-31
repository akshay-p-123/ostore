#include "http/s3_error.h"

#include <format>

namespace ostore::http {
namespace {

// XML cannot hold every byte, not even escaped. The others are written as in a URL, which the path
// already is.
std::string escape_for_xml(std::string_view path) {
    std::string escaped;
    for (const char c : path) {
        if (c == '<') {
            escaped += "&lt;";
        } else if (c == '>') {
            escaped += "&gt;";
        } else if (c == '&') {
            escaped += "&amp;";
        } else if (c >= ' ' && c <= '~') {
            escaped += c;
        } else {
            escaped += std::format("%{:02X}", static_cast<unsigned char>(c));
        }
    }
    return escaped;
}

}  // namespace

std::string to_xml(const S3Error& error, std::string_view path, std::string_view request_id) {
    return std::format(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
        "<Error><Code>{}</Code><Message>{}</Message><Resource>{}</Resource>"
        "<RequestId>{}</RequestId></Error>",
        error.code, error.message, escape_for_xml(path), request_id);
}

}  // namespace ostore::http
