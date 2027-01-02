#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "data/data_file.h"
#include "data/error.h"
#include "data/file.h"

namespace ostore::data {

// One PUT or DELETE. A higher number is a later change.
struct Change {
    std::uint64_t number;
    std::string name;
    std::string etag;      // identifies the object's content for clients, and is saved as it is
    bool removed = false;  // a DELETE, which has no bytes and no ETag

    bool operator==(const Change&) const = default;
};

struct Record {
    Change change;
    std::span<const std::byte> bytes;  // of the object. Not owned
};

// A data file that also says which change its bytes belong to, so that lost locations can be
// restored from it. Several threads may use it at the same time.
class RecordFile {
public:
    // Every record starts at a multiple of this, so a scan can find the next one after damage.
    static constexpr std::uint64_t kAlignment = 4096;
    static constexpr std::size_t kMaxNameSize = 65535;
    static constexpr std::size_t kMaxEtagSize = 255;
    // Each block of an object has its own checksum, so a part can be checked without the rest.
    static constexpr std::uint64_t kBlockSize = 4096;

    // `file` must be new and empty. `id` must be random and never shown to clients: it is what
    // keeps an object's bytes from passing for a record.
    [[nodiscard]] static Result<std::unique_ptr<RecordFile>> create(
        std::unique_ptr<File> file, std::uint64_t id,
        std::uint64_t size_limit = DataFile::kSizeLimit);

    // Opens a file from before a restart. It takes no more appends. Fails if its start is damaged.
    [[nodiscard]] static Result<std::unique_ptr<RecordFile>> open(std::unique_ptr<File> file);

    // Returns where the object's bytes are, once the whole record is on permanent storage.
    // After an error, the change may still be found by a scan.
    [[nodiscard]] Result<Range> append(const Change& change, std::span<const std::byte> bytes);
    // The same for several records, with one write and one shared flush. Writes nothing if one of
    // them is invalid. After any other error, a scan may find only some of the changes.
    [[nodiscard]] Result<std::vector<Range>> append(std::span<const Record> records);

    // Returns part of an object, or an error if a block it touches is damaged. `object` must come
    // from a successful append. `part` is relative to the object's start and must be inside it.
    [[nodiscard]] Result<std::vector<std::byte>> read(Range object, Range part) const;

    // How much of the file the record of such an object takes up.
    [[nodiscard]] static std::uint64_t record_size(std::size_t name_size, std::size_t etag_size,
                                                   std::uint64_t object_size);
    // The size of all records in the file, also of damaged and unfinished ones.
    [[nodiscard]] Result<std::uint64_t> records_size() const;

private:
    RecordFile(std::unique_ptr<File> file, std::uint64_t id, std::uint64_t size_limit);

    DataFile file_;
    const std::uint64_t id_;
};

struct FoundRecord {
    Change change;
    Range range;  // the object's bytes

    bool operator==(const FoundRecord&) const = default;
};

// Part of a file without a complete record: an unfinished append, or damage. The file alone
// cannot tell which.
struct Suspect {
    Range range;                        // from the start of a record to the next good one
    std::optional<FoundRecord> record;  // if only the object's bytes are damaged or missing
};

struct ScanResult {
    std::vector<FoundRecord> records;  // complete and undamaged, in file order
    std::vector<Suspect> suspects;
    std::optional<Error> read_error;  // the first part the disk could not read, if any
};

// Finds the records in a file from before a restart. Fails if the file's start is damaged or
// cannot be read. Any other part that cannot be read is a suspect.
[[nodiscard]] Result<ScanResult> scan(File& file);

}  // namespace ostore::data
