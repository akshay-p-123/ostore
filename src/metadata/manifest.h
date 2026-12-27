#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include "metadata/error.h"
#include "metadata/file.h"

namespace ostore {

// Says which files make up the store. Files it does not cover are leftovers from a crash.
//
// On disk: magic "OSTMAN01", first log u64, last log u64, number of sorted files u64, their numbers u64
// each, and a CRC-32C of everything before it.
struct Manifest {
    std::uint64_t first_log = 0;              // replay the logs from this one
    std::uint64_t last_log = 0;               // up to and including this one
    std::vector<std::uint64_t> sorted_files;  // oldest first

    bool operator==(const Manifest&) const = default;
};

// Replaces the manifest. After a crash or an error it is either the old one or the new one;
// on success it is permanently the new one.
[[nodiscard]] Result<void> write_manifest(Directory& directory, const Manifest& manifest);

// Returns nothing if the directory has no manifest. Fails if it is damaged.
[[nodiscard]] Result<std::optional<Manifest>> read_manifest(Directory& directory);

}  // namespace ostore
