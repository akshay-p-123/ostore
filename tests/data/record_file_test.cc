#include "data/record_file.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "simulated_file.h"

namespace {

using namespace std::chrono_literals;
using ostore::data::Change;
using ostore::data::ErrorCode;
using ostore::data::FoundRecord;
using ostore::data::Range;
using ostore::data::RecordFile;
using ostore::data::Result;
using ostore::data::ScanResult;
using Bytes = std::vector<std::byte>;

constexpr std::uint64_t kId = 0x1122334455667788;
constexpr std::uint64_t kOtherId = 0x8877665544332211;

Bytes filled(std::size_t size, int value) { return Bytes(size, std::byte(value)); }

std::unique_ptr<RecordFile> make_file(SimulatedDisk& disk, std::uint64_t id = kId) {
    return RecordFile::create(std::make_unique<SimulatedFile>(disk), id).value();
}

Result<ScanResult> scan_after_restart(Bytes contents,
                                      std::uint64_t unreadable = SimulatedDisk::kNever) {
    SimulatedDisk disk(std::move(contents));
    disk.fail_reads_of(unreadable);
    SimulatedFile file(disk);
    return ostore::data::scan(file);
}

std::uint64_t record_start(Range range) {
    return range.offset / RecordFile::kAlignment * RecordFile::kAlignment;
}

void flip(Bytes& contents, std::uint64_t offset) { contents.at(offset) ^= std::byte{0xff}; }

// X, then Y, both acknowledged.
class RecordFileTest : public testing::Test {
protected:
    void SetUp() override {
        const auto file = make_file(disk);
        x = {{1, "x", "tag-x"}, file->append({1, "x", "tag-x"}, filled(100, 1)).value()};
        y = {{2, "y", "tag-y"}, file->append({2, "y", "tag-y"}, filled(5000, 2)).value()};
        contents = disk.durable();
    }

    SimulatedDisk disk;
    FoundRecord x, y;
    Bytes contents;
};

TEST_F(RecordFileTest, ScanFindsEveryAcknowledgedChange) {
    SimulatedDisk other;
    const auto file = make_file(other);
    const auto put = file->append({7, "a", "tag-a"}, filled(5000, 1));
    const auto empty = file->append({8, "empty", "tag-empty"}, {});
    const auto removed = file->append({9, "a", "", true}, {});
    ASSERT_TRUE(put && empty && removed);
    EXPECT_EQ(file->read(*put, {0, 5000}).value(), filled(5000, 1));
    EXPECT_EQ(file->read(*empty, {0, 0}).value(), Bytes());

    const auto found = scan_after_restart(other.durable());
    ASSERT_TRUE(found);
    EXPECT_EQ(found->records, (std::vector<FoundRecord>{{{7, "a", "tag-a"}, *put},
                                                        {{8, "empty", "tag-empty"}, *empty},
                                                        {{9, "a", "", true}, *removed}}));
    EXPECT_TRUE(found->suspects.empty());
    EXPECT_FALSE(found->read_error);
}

TEST(RecordFile, HalfWrittenRecordIsNotRestoredButALaterOneIs) {
    SimulatedDisk disk;
    const auto file = make_file(disk);
    const auto first = file->append({1, "first", "tag-first"}, filled(10, 1));
    ASSERT_TRUE(first);
    const auto x_start = disk.durable().size();
    disk.pause_write_at(x_start);
    auto x = std::async(std::launch::async,
                        [&] { return file->append({2, "x", "tag-x"}, filled(20000, 2)); });
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!disk.write_is_paused() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    const bool paused = disk.write_is_paused();
    const auto y = file->append({3, "y", "tag-y"}, filled(10, 3));
    const auto contents = disk.durable();  // power is lost here
    disk.release_write();
    EXPECT_TRUE(x.get());
    ASSERT_TRUE(paused);
    ASSERT_TRUE(y);

    const auto found = scan_after_restart(contents);
    ASSERT_TRUE(found);
    EXPECT_EQ(found->records,
              (std::vector<FoundRecord>{{{1, "first", "tag-first"}, *first}, {{3, "y", "tag-y"}, *y}}));
    ASSERT_EQ(found->suspects.size(), 1u);
    EXPECT_EQ(found->suspects[0].range.offset, x_start);
}

TEST_F(RecordFileTest, HoleLeftByAnUnfinishedAppendIsPassed) {
    const auto from = contents.begin() + static_cast<std::ptrdiff_t>(record_start(x.range));
    const auto to = contents.begin() + static_cast<std::ptrdiff_t>(record_start(y.range));
    std::fill(from, to, std::byte{0});
    const auto found = scan_after_restart(contents);
    ASSERT_TRUE(found);
    EXPECT_EQ(found->records, std::vector<FoundRecord>{y});
    ASSERT_EQ(found->suspects.size(), 1u);
    EXPECT_EQ(found->suspects[0].range.offset, record_start(x.range));
}

// The start of X is damaged, so the scan has to look for the next record inside X's bytes.
TEST(RecordFile, ObjectThatLooksLikeARecordIsNotRestored) {
    SimulatedDisk other;
    const auto fake = make_file(other, kOtherId)->append({99, "fake", "tag-fake"}, filled(10, 9));
    ASSERT_TRUE(fake);
    const auto all = other.durable();
    const Bytes fake_record(
        all.begin() + static_cast<std::ptrdiff_t>(record_start(*fake)), all.end());

    SimulatedDisk disk;
    const auto file = make_file(disk);
    // A name of the same length, to learn where in a block the bytes of "x" will start.
    const auto probe = file->append({1, "p", "tag-p"}, filled(10, 1));
    ASSERT_TRUE(probe);
    Bytes object = filled(RecordFile::kAlignment - probe->offset % RecordFile::kAlignment, 5);
    object.insert(object.end(), fake_record.begin(), fake_record.end());
    const auto x = file->append({2, "x", "tag-x"}, object);
    const auto y = file->append({3, "y", "tag-y"}, filled(10, 3));
    ASSERT_TRUE(x && y);

    auto contents = disk.durable();
    flip(contents, record_start(*x));
    const auto found = scan_after_restart(contents);
    ASSERT_TRUE(found);
    EXPECT_EQ(found->records, (std::vector<FoundRecord>{{{1, "p", "tag-p"}, *probe}, {{3, "y", "tag-y"}, *y}}));
}

TEST_F(RecordFileTest, FileCutShortNeverGivesAPartialObject) {
    const auto header = record_start(x.range);
    for (std::uint64_t size = 0; size < contents.size(); ++size) {
        SCOPED_TRACE("cut to " + std::to_string(size) + " bytes");
        const auto found = scan_after_restart(
            Bytes(contents.begin(), contents.begin() + static_cast<std::ptrdiff_t>(size)));
        if (!found) {
            // Only the start of the file is needed to read the rest.
            ASSERT_LT(size, header);
            ASSERT_EQ(found.error().code, ErrorCode::corrupt);
            continue;
        }
        for (const auto& record : found->records) {
            ASSERT_TRUE(record == x || record == y);
            ASSERT_LE(record.range.offset + record.range.size, size);
        }
        if (size >= record_start(y.range)) {
            ASSERT_FALSE(found->records.empty());
            ASSERT_EQ(found->records[0], x);
        }
        // Whatever is left of Y is reported.
        if (size > record_start(y.range) && size < y.range.offset + y.range.size) {
            ASSERT_EQ(found->records.size(), 1u);
            ASSERT_EQ(found->suspects.size(), 1u);
            ASSERT_EQ(found->suspects[0].range.offset, record_start(y.range));
        }
    }
}

TEST_F(RecordFileTest, DamagedObjectIsReportedWithItsName) {
    for (std::uint64_t i = 0; i < x.range.size; ++i) {
        SCOPED_TRACE("damaged byte " + std::to_string(i) + " of the object");
        auto damaged = contents;
        flip(damaged, x.range.offset + i);
        const auto found = scan_after_restart(damaged);
        ASSERT_TRUE(found);
        ASSERT_EQ(found->records, std::vector<FoundRecord>{y});
        ASSERT_EQ(found->suspects.size(), 1u);
        ASSERT_EQ(found->suspects[0].range.offset, record_start(x.range));
        ASSERT_EQ(found->suspects[0].record, x);
    }
}

// The scan checks a large object in parts.
TEST(RecordFile, DamageAnywhereInALargeObjectIsFound) {
    constexpr std::size_t kSize = (std::size_t{3} << 20) + 10;
    SimulatedDisk disk;
    const auto x = make_file(disk)->append({1, "x", "tag-x"}, filled(kSize, 1));
    ASSERT_TRUE(x);
    const FoundRecord record{{1, "x", "tag-x"}, *x};
    const auto contents = disk.durable();
    const auto undamaged = scan_after_restart(contents);
    ASSERT_TRUE(undamaged);
    EXPECT_EQ(undamaged->records, std::vector<FoundRecord>{record});
    for (std::size_t i = 0; i < kSize; i += std::size_t{1} << 19) {
        SCOPED_TRACE("damaged byte " + std::to_string(i));
        auto damaged = contents;
        flip(damaged, x->offset + i);
        const auto found = scan_after_restart(damaged);
        ASSERT_TRUE(found);
        EXPECT_TRUE(found->records.empty());
        ASSERT_EQ(found->suspects.size(), 1u);
        EXPECT_EQ(found->suspects[0].record, record);
    }
}

TEST_F(RecordFileTest, DamagedNameOrSizeIsReportedByPosition) {
    ASSERT_LT(record_start(x.range), x.range.offset) << "there is nothing before the object";
    for (auto offset = record_start(x.range); offset < x.range.offset; ++offset) {
        SCOPED_TRACE("damaged byte " + std::to_string(offset));
        auto damaged = contents;
        flip(damaged, offset);
        const auto found = scan_after_restart(damaged);
        ASSERT_TRUE(found);
        ASSERT_EQ(found->records, std::vector<FoundRecord>{y});
        ASSERT_EQ(found->suspects.size(), 1u);
        ASSERT_EQ(found->suspects[0].range.offset, record_start(x.range));
        ASSERT_FALSE(found->suspects[0].record);
    }
}

TEST_F(RecordFileTest, UnreadableObjectIsReportedWithItsName) {
    constexpr std::uint64_t kChecksumSize = 8;  // follows the object
    for (std::uint64_t i = 0; i < x.range.size + kChecksumSize; ++i) {
        SCOPED_TRACE("unreadable byte " + std::to_string(i) + " from the object's start");
        const auto found = scan_after_restart(contents, x.range.offset + i);
        ASSERT_TRUE(found);
        ASSERT_EQ(found->records, std::vector<FoundRecord>{y});
        ASSERT_EQ(found->suspects.size(), 1u);
        ASSERT_EQ(found->suspects[0].range.offset, record_start(x.range));
        ASSERT_EQ(found->suspects[0].record, x);
        ASSERT_TRUE(found->read_error);
        ASSERT_EQ(found->read_error->code, ErrorCode::io);
    }
}

TEST_F(RecordFileTest, UnreadableNameOrSizeIsReportedByPosition) {
    for (auto offset = record_start(x.range); offset < x.range.offset; ++offset) {
        SCOPED_TRACE("unreadable byte " + std::to_string(offset));
        const auto found = scan_after_restart(contents, offset);
        ASSERT_TRUE(found);
        ASSERT_EQ(found->records, std::vector<FoundRecord>{y});
        ASSERT_EQ(found->suspects.size(), 1u);
        ASSERT_EQ(found->suspects[0].range.offset, record_start(x.range));
        ASSERT_FALSE(found->suspects[0].record);
        ASSERT_TRUE(found->read_error);
        ASSERT_EQ(found->read_error->code, ErrorCode::io);
    }
}

TEST_F(RecordFileTest, UnreadableFileStartFailsTheScan) {
    const auto found = scan_after_restart(contents, 0);
    ASSERT_FALSE(found);
    EXPECT_EQ(found.error().code, ErrorCode::io);
}

// An object of three whole blocks and a short one, with another record after it.
class ObjectPartTest : public testing::Test {
protected:
    static constexpr std::uint64_t kBlock = RecordFile::kBlockSize;
    static constexpr std::uint64_t kSize = 3 * kBlock + 100;
    static constexpr std::uint64_t kBlocks = 4;
    static constexpr std::uint64_t kChecksumSize = 8;

    void SetUp() override {
        for (std::uint64_t i = 0; i < kSize; ++i) bytes.push_back(std::byte(i % 251));
        object = file->append({1, "x", "tag-x"}, bytes).value();
        ASSERT_TRUE(file->append({2, "y", "tag-y"}, filled(10000, 9)));
    }

    // Reads every range between two of these edges. Those that touch the damaged block must
    // fail, and the others must return the right bytes.
    void check_ranges(std::uint64_t damaged_block) const {
        const std::vector<std::uint64_t> edges{
            0, 1, kBlock - 1, kBlock, kBlock + 1, 2 * kBlock - 1, 2 * kBlock, 2 * kBlock + 1,
            3 * kBlock - 1, 3 * kBlock, 3 * kBlock + 1, kSize - 1, kSize};
        for (const auto from : edges) {
            for (const auto to : edges) {
                if (to < from) continue;
                SCOPED_TRACE("bytes " + std::to_string(from) + " to " + std::to_string(to));
                const auto part = file->read(object, {from, to - from});
                const bool touches = from < to && from < (damaged_block + 1) * kBlock &&
                                     to > damaged_block * kBlock;
                if (touches) {
                    ASSERT_FALSE(part);
                    ASSERT_EQ(part.error().code, ErrorCode::corrupt);
                } else {
                    ASSERT_TRUE(part);
                    ASSERT_EQ(*part, Bytes(bytes.begin() + static_cast<std::ptrdiff_t>(from),
                                           bytes.begin() + static_cast<std::ptrdiff_t>(to)));
                }
            }
        }
    }

    SimulatedDisk disk;
    std::unique_ptr<RecordFile> file = make_file(disk);
    Bytes bytes;
    Range object;
};

TEST_F(ObjectPartTest, ReturnsExactlyTheBytesAskedFor) { check_ranges(kBlocks); }

TEST_F(ObjectPartTest, DamagedBlockFailsOnlyReadsThatTouchIt) {
    for (std::uint64_t block = 0; block < kBlocks; ++block) {
        const auto last = std::min((block + 1) * kBlock, kSize) - 1;
        for (const auto byte : {block * kBlock, last}) {
            SCOPED_TRACE("damaged byte " + std::to_string(byte));
            disk.damage(object.offset + byte);
            check_ranges(block);
            disk.damage(object.offset + byte);  // changes it back
        }
    }
}

TEST_F(ObjectPartTest, DamagedChecksumFailsOnlyReadsThatTouchItsBlock) {
    for (std::uint64_t block = 0; block < kBlocks; ++block) {
        SCOPED_TRACE("damaged checksum of block " + std::to_string(block));
        const auto checksum = object.offset + kSize + block * kChecksumSize;
        disk.damage(checksum);
        check_ranges(block);
        disk.damage(checksum);
    }
}

TEST_F(ObjectPartTest, ReadsOnlyTheBlocksItTouches) {
    const auto large = file->append({3, "large", "tag-large"}, filled(1 << 20, 5));
    ASSERT_TRUE(large);
    const auto before = disk.bytes_read();
    ASSERT_TRUE(file->read(*large, {100 * kBlock + 10, 100}));
    EXPECT_EQ(disk.bytes_read() - before, kBlock + kChecksumSize);
    ASSERT_TRUE(file->read(*large, {100 * kBlock - 10, 100}));
    EXPECT_EQ(disk.bytes_read() - before, 3 * (kBlock + kChecksumSize));
}

TEST_F(ObjectPartTest, RefusesARangePastTheEnd) {
    constexpr auto kMax = std::numeric_limits<std::uint64_t>::max();
    for (const auto part : {Range{0, kSize + 1}, Range{kSize, 1}, Range{kSize + 1, 0},
                            Range{1, kMax}, Range{kMax, 1}}) {
        SCOPED_TRACE(std::to_string(part.size) + " bytes from " + std::to_string(part.offset));
        const auto read = file->read(object, part);
        ASSERT_FALSE(read);
        EXPECT_EQ(read.error().code, ErrorCode::invalid);
    }
}

TEST(RecordFile, EtagCanHaveAnyLengthUpToTheLimit) {
    SimulatedDisk disk;
    const auto file = make_file(disk);
    std::vector<FoundRecord> expected;
    for (const std::size_t size : {std::size_t{0}, std::size_t{1}, RecordFile::kMaxEtagSize}) {
        const Change change{expected.size() + 1, "x", std::string(size, 'e')};
        expected.push_back({change, file->append(change, filled(5000, 1)).value()});
    }
    const auto too_long =
        file->append({9, "x", std::string(RecordFile::kMaxEtagSize + 1, 'e')}, filled(10, 1));
    ASSERT_FALSE(too_long);
    EXPECT_EQ(too_long.error().code, ErrorCode::invalid);
    const auto deleted = file->append({9, "x", "e", true}, {});
    ASSERT_FALSE(deleted);
    EXPECT_EQ(deleted.error().code, ErrorCode::invalid);
    const auto found = scan_after_restart(disk.durable());
    ASSERT_TRUE(found);
    EXPECT_EQ(found->records, expected);
    EXPECT_TRUE(found->suspects.empty());
}

TEST(RecordFile, RecordsOfAnySizeAreWholeAfterARestart) {
    SimulatedDisk disk;
    const auto file = make_file(disk);
    std::vector<FoundRecord> expected;
    // The steps are smaller than the ETag, so some records fit in one block less without it.
    const std::string etag(RecordFile::kMaxEtagSize, 'e');
    for (std::size_t size = 0; size <= 2 * RecordFile::kAlignment; size += 100) {
        const Change change{expected.size() + 1, "x", etag};
        const auto object = file->append(change, filled(size, 1));
        ASSERT_TRUE(object);
        const auto bytes = file->read(*object, {0, size});
        ASSERT_TRUE(bytes) << size;
        EXPECT_EQ(*bytes, filled(size, 1)) << size;
        expected.push_back({change, *object});
    }
    const auto found = scan_after_restart(disk.durable());
    ASSERT_TRUE(found);
    EXPECT_EQ(found->records, expected);
    EXPECT_TRUE(found->suspects.empty());
}

}  // namespace
