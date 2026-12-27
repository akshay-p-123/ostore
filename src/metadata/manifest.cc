#include "metadata/manifest.h"

#include <algorithm>
#include <span>
#include <string>
#include <string_view>

#include "metadata/bytes.h"
#include "metadata/log.h"

namespace ostore {
namespace {

const std::string kName = "MANIFEST";
const std::string kTemporaryName = "MANIFEST.tmp";
constexpr std::string_view kMagic = "OSTMAN01";
constexpr std::size_t kFixedSize = 36;  // everything except the sorted file numbers

Result<bool> exists(Directory& directory, const std::string& name) {
    auto names = directory.list();
    if (!names) return std::unexpected(names.error());
    return std::ranges::contains(*names, name);
}

}  // namespace

Result<void> write_manifest(Directory& directory, const Manifest& manifest) {
    std::vector<std::byte> bytes;
    append_text(bytes, kMagic);
    append_u64(bytes, manifest.first_log);
    append_u64(bytes, manifest.last_log);
    append_u64(bytes, manifest.sorted_files.size());
    for (std::uint64_t number : manifest.sorted_files) append_u64(bytes, number);
    append_u32(bytes, crc32c(bytes));

    auto leftover = exists(directory, kTemporaryName);
    if (!leftover) return std::unexpected(leftover.error());
    if (*leftover) {
        if (auto done = directory.remove(kTemporaryName); !done) return done;
    }

    auto file = directory.create(kTemporaryName);
    if (!file) return std::unexpected(file.error());
    if (auto done = (*file)->append(bytes); !done) return done;
    // The contents must be permanent before the name points to them.
    if (auto done = (*file)->flush(); !done) return done;
    return directory.replace(kTemporaryName, kName);
}

Result<std::optional<Manifest>> read_manifest(Directory& directory) {
    auto found = exists(directory, kName);
    if (!found) return std::unexpected(found.error());
    if (!*found) return std::nullopt;

    auto file = directory.open(kName);
    if (!file) return std::unexpected(file.error());
    auto contents = (*file)->read_all();
    if (!contents) return std::unexpected(contents.error());

    std::span<const std::byte> bytes(*contents);
    auto damaged = std::unexpected(Error{ErrorCode::corrupt, "damaged manifest"});
    if (bytes.size() < kFixedSize || (bytes.size() - kFixedSize) % 8 != 0) return damaged;
    if (crc32c(bytes.first(bytes.size() - 4)) != read_u32(bytes.last(4))) return damaged;
    if (to_text(bytes.first(8)) != kMagic) return damaged;
    std::size_t count = (bytes.size() - kFixedSize) / 8;
    if (read_u64(bytes.subspan(24)) != count) return damaged;

    Manifest manifest;
    manifest.first_log = read_u64(bytes.subspan(8));
    manifest.last_log = read_u64(bytes.subspan(16));
    if (manifest.first_log > manifest.last_log) return damaged;
    for (std::size_t i = 0; i < count; ++i) {
        manifest.sorted_files.push_back(read_u64(bytes.subspan(32 + 8 * i)));
    }
    return manifest;
}

}  // namespace ostore
