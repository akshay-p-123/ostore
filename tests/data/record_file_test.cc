#include "data/record_file.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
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
        x = {{1, "x"}, file->append({1, "x"}, filled(100, 1)).value()};
        y = {{2, "y"}, file->append({2, "y"}, filled(5000, 2)).value()};
        contents = disk.durable();
    }

    SimulatedDisk disk;
    FoundRecord x, y;
    Bytes contents;
};

TEST_F(RecordFileTest, ScanFindsEveryAcknowledgedChange) {
    SimulatedDisk other;
    const auto file = make_file(other);
    const auto put = file->append({7, "a"}, filled(5000, 1));
    const auto empty = file->append({8, "empty"}, {});
    const auto removed = file->append({9, "a", true}, {});
    ASSERT_TRUE(put && empty && removed);
    EXPECT_EQ(file->read(*put).value(), filled(5000, 1));

    const auto found = scan_after_restart(other.durable());
    ASSERT_TRUE(found);
    EXPECT_EQ(found->records, (std::vector<FoundRecord>{{{7, "a"}, *put},
                                                        {{8, "empty"}, *empty},
                                                        {{9, "a", true}, *removed}}));
    EXPECT_TRUE(found->suspects.empty());
    EXPECT_FALSE(found->read_error);
}

TEST(RecordFile, HalfWrittenRecordIsNotRestoredButALaterOneIs) {
    SimulatedDisk disk;
    const auto file = make_file(disk);
    const auto first = file->append({1, "first"}, filled(10, 1));
    ASSERT_TRUE(first);
    const auto x_start = disk.durable().size();
    disk.pause_write_at(x_start);
    auto x = std::async(std::launch::async,
                        [&] { return file->append({2, "x"}, filled(20000, 2)); });
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!disk.write_is_paused() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    const bool paused = disk.write_is_paused();
    const auto y = file->append({3, "y"}, filled(10, 3));
    const auto contents = disk.durable();  // power is lost here
    disk.release_write();
    EXPECT_TRUE(x.get());
    ASSERT_TRUE(paused);
    ASSERT_TRUE(y);

    const auto found = scan_after_restart(contents);
    ASSERT_TRUE(found);
    EXPECT_EQ(found->records,
              (std::vector<FoundRecord>{{{1, "first"}, *first}, {{3, "y"}, *y}}));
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
    const auto fake = make_file(other, kOtherId)->append({99, "fake"}, filled(10, 9));
    ASSERT_TRUE(fake);
    const auto all = other.durable();
    const Bytes fake_record(
        all.begin() + static_cast<std::ptrdiff_t>(record_start(*fake)), all.end());

    SimulatedDisk disk;
    const auto file = make_file(disk);
    // A name of the same length, to learn where in a block the bytes of "x" will start.
    const auto probe = file->append({1, "p"}, filled(10, 1));
    ASSERT_TRUE(probe);
    Bytes object = filled(RecordFile::kAlignment - probe->offset % RecordFile::kAlignment, 5);
    object.insert(object.end(), fake_record.begin(), fake_record.end());
    const auto x = file->append({2, "x"}, object);
    const auto y = file->append({3, "y"}, filled(10, 3));
    ASSERT_TRUE(x && y);

    auto contents = disk.durable();
    flip(contents, record_start(*x));
    const auto found = scan_after_restart(contents);
    ASSERT_TRUE(found);
    EXPECT_EQ(found->records, (std::vector<FoundRecord>{{{1, "p"}, *probe}, {{3, "y"}, *y}}));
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

}  // namespace
