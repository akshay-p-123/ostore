#include "data/data_file.h"

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "simulated_file.h"

namespace {

using namespace std::chrono_literals;
using ostore::data::create_file;
using ostore::data::DataFile;
using ostore::data::ErrorCode;
using ostore::data::Range;
using ostore::data::Result;
using Bytes = std::vector<std::byte>;

Bytes filled(std::size_t size, int value) { return Bytes(size, std::byte(value)); }

// The bytes of `range` that a power failure would leave, or nothing if the file ends before it.
Bytes after_power_loss(const SimulatedDisk& disk, Range range) {
    const auto all = disk.durable();
    if (range.offset + range.size > all.size()) return {};
    const auto from = all.begin() + static_cast<std::ptrdiff_t>(range.offset);
    return Bytes(from, from + static_cast<std::ptrdiff_t>(range.size));
}

[[nodiscard]] bool eventually(const std::function<bool()>& condition) {
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!condition()) {
        if (std::chrono::steady_clock::now() > deadline) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

bool is_done(const std::future<Result<Range>>& append) {
    return append.wait_for(0s) == std::future_status::ready;
}

class DataFileTest : public testing::Test {
protected:
    std::future<Result<Range>> append_later(std::size_t size, int value) {
        return std::async(std::launch::async,
                          [this, size, value] { return file.append(filled(size, value)); });
    }

    SimulatedDisk disk;
    DataFile file{std::make_unique<SimulatedFile>(disk)};
};

TEST_F(DataFileTest, AppendedBytesAreDurableAndReadable) {
    const auto a = file.append(filled(10, 1));
    const auto b = file.append(filled(20, 2));
    ASSERT_TRUE(a && b);
    EXPECT_EQ(after_power_loss(disk, *a), filled(10, 1));
    EXPECT_EQ(after_power_loss(disk, *b), filled(20, 2));
    EXPECT_EQ(file.read(*a).value(), filled(10, 1));
    EXPECT_EQ(file.read(*b).value(), filled(20, 2));
}

TEST_F(DataFileTest, AppendsDuringAFlushShareTheNextOne) {
    disk.allow_flushes(0);
    auto first = append_later(10, 1);
    ASSERT_TRUE(eventually([&] { return disk.flushes_started() == 1; }));
    std::vector<std::future<Result<Range>>> later;
    for (int value = 2; value <= 4; ++value) later.push_back(append_later(10, value));
    ASSERT_TRUE(eventually([&] { return file.waiting() == 3; }));

    // The first flush started before the later bytes were written, so it does not cover them.
    disk.allow_flushes(1);
    ASSERT_TRUE(first.get());
    ASSERT_TRUE(eventually([&] { return disk.flushes_started() == 2; }));
    for (const auto& append : later) EXPECT_FALSE(is_done(append));

    disk.allow_flushes(SimulatedDisk::kNever);
    for (int value = 2; value <= 4; ++value) {
        const auto range = later[static_cast<std::size_t>(value - 2)].get();
        ASSERT_TRUE(range);
        EXPECT_EQ(after_power_loss(disk, *range), filled(10, value));
    }
    EXPECT_EQ(disk.flushes_started(), 2u);
}

TEST_F(DataFileTest, FailedFlushFailsEveryAppendThatSharesIt) {
    const auto saved = file.append(filled(10, 1));
    ASSERT_TRUE(saved);
    disk.allow_flushes(1);
    disk.fail_flush(3);
    auto second = append_later(10, 2);
    ASSERT_TRUE(eventually([&] { return disk.flushes_started() == 2; }));
    std::vector<std::future<Result<Range>>> shared;
    for (int value = 3; value <= 5; ++value) shared.push_back(append_later(10, value));
    ASSERT_TRUE(eventually([&] { return file.waiting() == 3; }));
    disk.allow_flushes(SimulatedDisk::kNever);

    EXPECT_TRUE(second.get());
    for (auto& append : shared) EXPECT_FALSE(append.get());

    // The next flush would succeed, so only the file itself can refuse this.
    const auto refused = file.append(filled(10, 6));
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error().code, ErrorCode::stopped);
    EXPECT_EQ(disk.flushes_started(), 3u);
    EXPECT_EQ(file.read(*saved).value(), filled(10, 1));
    EXPECT_EQ(after_power_loss(disk, *saved), filled(10, 1));
}

TEST_F(DataFileTest, UnfinishedAppendDoesNotAffectItsNeighbor) {
    disk.pause_write_at(0);
    auto x = append_later(100, 1);
    ASSERT_TRUE(eventually([&] { return disk.write_is_paused(); }));
    const auto y = file.append(filled(10, 2));
    ASSERT_TRUE(y);
    EXPECT_EQ(y->offset, 100u);
    EXPECT_EQ(after_power_loss(disk, *y), filled(10, 2));
    EXPECT_FALSE(is_done(x));

    disk.release_write();
    const auto range = x.get();
    ASSERT_TRUE(range);
    EXPECT_EQ(after_power_loss(disk, *range), filled(100, 1));
}

TEST_F(DataFileTest, FlushFailureAlsoFailsAnAppendThatIsStillWriting) {
    disk.pause_write_at(0);
    disk.fail_flush(1);
    auto x = append_later(100, 1);
    ASSERT_TRUE(eventually([&] { return disk.write_is_paused(); }));
    EXPECT_FALSE(file.append(filled(10, 2)));

    // The failed flush dropped the first half of X. Another flush would succeed without it.
    disk.release_write();
    EXPECT_FALSE(x.get());
    EXPECT_EQ(disk.flushes_started(), 1u);
}

TEST_F(DataFileTest, FailedWriteStopsTheFile) {
    const auto saved = file.append(filled(10, 1));
    ASSERT_TRUE(saved);
    disk.fail_write_at(10);
    const auto failed = file.append(filled(10, 2));
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error().code, ErrorCode::io);
    const auto refused = file.append(filled(10, 3));
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error().code, ErrorCode::stopped);
    EXPECT_EQ(file.read(*saved).value(), filled(10, 1));
}

TEST(DataFileLimitTest, LastObjectMayPassTheLimit) {
    SimulatedDisk disk;
    DataFile file(std::make_unique<SimulatedFile>(disk), 100);
    ASSERT_TRUE(file.append(filled(60, 1)));
    const auto last = file.append(filled(60, 2));
    ASSERT_TRUE(last);
    const auto refused = file.append(filled(1, 3));
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error().code, ErrorCode::full);
    EXPECT_EQ(file.read(*last).value(), filled(60, 2));
}

class LinuxDataFileTest : public testing::Test {
protected:
    void SetUp() override {
        std::string pattern = testing::TempDir() + "/data-file-XXXXXX";
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        directory = pattern;
    }
    void TearDown() override {
        if (!directory.empty()) std::filesystem::remove_all(directory);
    }

    std::string directory;
};

TEST_F(LinuxDataFileTest, ManyThreadsGetSeparateRanges) {
    auto created = create_file(directory, "1.data");
    ASSERT_TRUE(created) << created.error().message;
    DataFile file(std::move(*created));

    constexpr int kThreads = 8;
    constexpr int kAppends = 25;
    std::vector<std::vector<Result<Range>>> ranges(kThreads);
    {
        std::vector<std::jthread> threads;
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&, t] {
                for (int i = 0; i < kAppends; ++i) {
                    ranges[static_cast<std::size_t>(t)].push_back(
                        file.append(filled(static_cast<std::size_t>(1000 + 37 * i), t * kAppends + i)));
                }
            });
        }
    }
    // Every append used its own byte value, so an overlap would show as a wrong value.
    std::uint64_t total = 0;
    for (int t = 0; t < kThreads; ++t) {
        for (int i = 0; i < kAppends; ++i) {
            const auto& range = ranges[static_cast<std::size_t>(t)][static_cast<std::size_t>(i)];
            ASSERT_TRUE(range) << range.error().message;
            const auto bytes = file.read(*range);
            ASSERT_TRUE(bytes) << bytes.error().message;
            EXPECT_EQ(*bytes, filled(static_cast<std::size_t>(1000 + 37 * i), t * kAppends + i));
            total += range->size;
        }
    }
    EXPECT_EQ(std::filesystem::file_size(directory + "/1.data"), total);
}

TEST_F(LinuxDataFileTest, CreateRefusesATakenName) {
    ASSERT_TRUE(create_file(directory, "1.data"));
    EXPECT_FALSE(create_file(directory, "1.data"));
}

}  // namespace
