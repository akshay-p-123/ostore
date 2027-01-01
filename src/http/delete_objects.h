#pragma once

#include <cstddef>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "http/s3_error.h"

namespace ostore::http {

// The XML of S3's DeleteObjects, which deletes many objects with one request:
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html

struct DeleteEntry {
    std::string key;             // the name of the object without its bucket, never empty
    bool has_condition = false;  // delete it only in this version, or only if it has not changed
};

struct DeleteList {
    std::vector<DeleteEntry> entries;
    bool quiet = false;  // the client wants to know only of errors
};

// Reads the whole body before it returns, so a mistake at its end is found before anything is
// deleted. Refuses everything it does not know, because it could be a condition.
[[nodiscard]] std::expected<DeleteList, S3Error> parse_delete_list(std::span<const std::byte> xml);

struct DeleteOutcome {
    std::string key;
    std::optional<S3Error> error;  // nothing if the object is deleted
};

[[nodiscard]] std::string to_xml(const std::vector<DeleteOutcome>& outcomes, bool quiet);

}  // namespace ostore::http
