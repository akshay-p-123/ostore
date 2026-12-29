#pragma once

#include <expected>
#include <string>

namespace ostore::data {

enum class ErrorCode {
    io,       // the operating system reported a failure
    corrupt,  // the file ends before the bytes that were asked for
    stopped,  // a write or flush of this file failed, so it takes no more appends
    full,     // the file has reached its size limit, so it takes no more appends
    invalid,  // the request itself is wrong. Nothing was written
};

struct Error {
    ErrorCode code;
    std::string message;
};

// Either a T or an Error.
template <typename T>
using Result = std::expected<T, Error>;

}  // namespace ostore::data
