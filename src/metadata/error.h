#pragma once

#include <expected>
#include <string>

namespace ostore {

enum class ErrorCode {
    io,         // the operating system reported a failure
    corrupt,    // stored bytes are damaged where a crash cannot explain it
    read_only,  // an earlier write or flush failed, so changes are refused
    too_large,  // the change does not fit in one log record
};

struct Error {
    ErrorCode code;
    std::string message;
};

// Either a T or an Error.
template <typename T>
using Result = std::expected<T, Error>; //alias

}  // namespace ostore
