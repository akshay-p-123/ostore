#include "metadata/metadata_store.h"

#include <gtest/gtest.h>

#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include "simulated_file.h"

namespace ostore {
namespace {

using Model = std::map<std::string, std::string>;

const std::vector<Change> kChanges = {
    {"logs/a", "1"}, {"logs/b", "22"}, {"logs/a", std::nullopt}, {"other", ""}, {"logs/c", "333"},
};

void apply(Model& model, const Change& change) {
    if (change.value) {
        model[change.name] = *change.value;
    } else {
        model.erase(change.name);
    }
}

Model contents(const MetadataStore& store) {
    auto entries = store.list("");
    return Model(entries.begin(), entries.end());
}

auto open_simulated(SimulatedDisk& disk) {
    return MetadataStore::open(std::make_unique<SimulatedFile>(disk));
}

Result<void> commit(MetadataStore& store, const Change& change) {
    return change.value ? store.put(change.name, *change.value) : store.remove(change.name);
}

SimulatedDisk disk_with(std::vector<std::byte> bytes) {
    SimulatedDisk disk;
    disk.cached = bytes;
    disk.durable = std::move(bytes);
    return disk;
}

constexpr std::uint32_t kLogId = 12345;

// The log for kChanges, and the position where each record ends.
struct SampleLog {
    std::vector<std::byte> bytes;
    std::vector<std::size_t> ends;
};

SampleLog sample_log() {
    SampleLog log;
    log.bytes = encode_log_header(kLogId);
    for (const Change& change : kChanges) {
        auto record = encode(change, kLogId).value();
        log.bytes.insert(log.bytes.end(), record.begin(), record.end());
        log.ends.push_back(log.bytes.size());
    }
    return log;
}

TEST(Log, ChecksumMatchesPublishedValue) {
    std::string text = "123456789";
    EXPECT_EQ(crc32c(std::as_bytes(std::span(text))), 0xE3069283u);
}

TEST(Log, RecordsReadBackAsWritten) {
    auto log = sample_log();
    auto recovered = recover(log.bytes);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(recovered->changes, kChanges);
    EXPECT_EQ(recovered->valid_size, log.bytes.size());
}

TEST(Log, LargestRecordReadsBackAndLargerIsRefused) {
    std::string value(kMaxPayload - kMinPayload - 1, 'v');
    auto record = encode({"n", value}, kLogId);
    ASSERT_TRUE(record);
    auto log = encode_log_header(kLogId);
    log.insert(log.end(), record->begin(), record->end());
    auto recovered = recover(log);
    ASSERT_TRUE(recovered);
    ASSERT_EQ(recovered->changes.size(), 1u);
    EXPECT_EQ(recovered->changes[0].value, value);

    auto refused = encode({"n", value + "v"}, kLogId);
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error().code, ErrorCode::too_large);
}

TEST(Store, ReadsListsAndDeletes) {
    SimulatedDisk disk;
    auto store = open_simulated(disk).value();
    for (const Change& change : kChanges) ASSERT_TRUE(commit(*store, change));

    EXPECT_EQ(store->get("logs/b"), "22");
    EXPECT_EQ(store->get("other"), "");
    EXPECT_EQ(store->get("logs/a"), std::nullopt);
    EXPECT_EQ(store->get("missing"), std::nullopt);
    std::vector<std::pair<std::string, std::string>> expected = {{"logs/b", "22"},
                                                                 {"logs/c", "333"}};
    EXPECT_EQ(store->list("logs/"), expected);
}

// Invariants 2 and 4: a log cut off anywhere recovers every complete record and nothing else.
TEST(Crash, LogCutAtEveryByte) {
    auto log = sample_log();
    for (std::size_t cut = 0; cut <= log.bytes.size(); ++cut) {
        SCOPED_TRACE(cut);
        Model expected;
        for (std::size_t i = 0; i < kChanges.size(); ++i) {
            if (log.ends[i] <= cut) apply(expected, kChanges[i]);
        }
        auto disk = disk_with({log.bytes.begin(), log.bytes.begin() + std::ptrdiff_t(cut)});

        auto store = open_simulated(disk);
        ASSERT_TRUE(store);
        EXPECT_EQ(contents(**store), expected);

        // The store must still work, including after another restart.
        ASSERT_TRUE((*store)->put("after", "crash"));
        expected["after"] = "crash";
        disk.lose_power();
        auto reopened = open_simulated(disk);
        ASSERT_TRUE(reopened);
        EXPECT_EQ(contents(**reopened), expected);
    }
}

TEST(Crash, CreatingTheLogCanStopAtEveryByte) {
    for (std::size_t kept = 0; kept <= kLogHeaderSize; ++kept) {
        SCOPED_TRACE(kept);
        SimulatedDisk disk;
        disk.append_fails_after = kept;
        ASSERT_FALSE(open_simulated(disk));
        disk.lose_power(kept);
        ASSERT_EQ(disk.durable.size(), kept);

        auto store = open_simulated(disk);
        ASSERT_TRUE(store);
        ASSERT_TRUE((*store)->put("a", "1"));
        disk.lose_power();
        EXPECT_EQ(contents(*open_simulated(disk).value()), (Model{{"a", "1"}}));
    }
}

TEST(Log, EachLogGetsItsOwnId) {
    SimulatedDisk first, second;
    ASSERT_TRUE(open_simulated(first));
    ASSERT_TRUE(open_simulated(second));
    EXPECT_NE(recover(first.durable)->log_id, recover(second.durable)->log_id);
}

// A client can store bytes that look like a log record. If a crash cuts off the record holding
// them, recovery must not mistake them for one of ours.
TEST(Crash, CutOffRecordContainingARecord) {
    auto inner = encode({"x", "y"}, kLogId).value();
    std::string value(reinterpret_cast<const char*>(inner.data()), inner.size());
    SimulatedDisk disk;
    auto store = open_simulated(disk).value();
    ASSERT_TRUE(store->put("a", "1"));
    std::size_t start = disk.durable.size();
    ASSERT_TRUE(store->put("b", value + "tail"));
    auto log = disk.durable;

    for (std::size_t cut = start; cut < log.size(); ++cut) {
        SCOPED_TRACE(cut);
        auto cut_disk = disk_with({log.begin(), log.begin() + std::ptrdiff_t(cut)});
        auto reopened = open_simulated(cut_disk);
        ASSERT_TRUE(reopened) << reopened.error().message;
        EXPECT_EQ(contents(**reopened), (Model{{"a", "1"}}));
    }
}

// Invariant 5: every single-bit error before the last record stops the store.
TEST(Damage, AnyBitBeforeTheLastRecordIsDetected) {
    auto log = sample_log();
    std::size_t last_record = log.ends[log.ends.size() - 2];
    for (std::size_t bit = 0; bit < last_record * 8; ++bit) {
        SCOPED_TRACE(bit);
        auto damaged = log.bytes;
        damaged[bit / 8] ^= std::byte(1 << (bit % 8));
        auto disk = disk_with(damaged);
        auto store = open_simulated(disk);
        ASSERT_FALSE(store);
        EXPECT_EQ(store.error().code, ErrorCode::corrupt);
        EXPECT_EQ(disk.cached, damaged) << "a damaged log must be left as it was";
    }
}

// Known limit: damage to the last record looks the same as an unfinished write.
TEST(Damage, InTheLastRecordLooksLikeACrash) {
    auto log = sample_log();
    log.bytes.back() ^= std::byte{1};
    auto disk = disk_with(log.bytes);
    auto store = open_simulated(disk);
    ASSERT_TRUE(store);
    EXPECT_EQ((*store)->get("logs/c"), std::nullopt);
    EXPECT_EQ((*store)->get("logs/b"), "22");
}

TEST(Crash, ZerosAtTheEndAreNotRecords) {
    auto log = sample_log();
    log.bytes.resize(log.bytes.size() + 64);
    auto recovered = recover(log.bytes);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(recovered->changes, kChanges);
}

// Invariants 1 and 3: a change is acknowledged and visible only after a successful flush.
TEST(Failure, FailedFlushIsNotAcknowledgedOrVisible) {
    SimulatedDisk disk;
    auto store = open_simulated(disk).value();
    ASSERT_TRUE(store->put("a", "old"));

    disk.flush_fails = true;
    auto failed = store->put("a", "new");
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error().code, ErrorCode::io);
    EXPECT_EQ(store->get("a"), "old");

    // Invariant 6: changes stay refused even if the disk seems to recover.
    disk.flush_fails = false;
    auto refused = store->put("b", "x");
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error().code, ErrorCode::read_only);

    disk.lose_power();
    EXPECT_EQ(contents(*open_simulated(disk).value()), (Model{{"a", "old"}}));
}

TEST(Failure, AppendStoppedAtEveryByte) {
    std::size_t size = encode({"a", "new"}, kLogId)->size();
    for (std::size_t kept = 0; kept <= size; ++kept) {
        SCOPED_TRACE(kept);
        SimulatedDisk disk;
        auto store = open_simulated(disk).value();
        ASSERT_TRUE(store->put("a", "old"));
        disk.append_fails_after = kept;
        ASSERT_FALSE(store->put("a", "new"));
        disk.append_fails_after.reset();
        ASSERT_FALSE(store->put("b", "x"));
        EXPECT_EQ(store->get("a"), "old");

        // Restart without a power failure: the change is fully there or not there at all.
        auto reopened = open_simulated(disk);
        ASSERT_TRUE(reopened);
        EXPECT_EQ((*reopened)->get("a"), kept == size ? "new" : "old");
    }
}

// Invariant 3 across restarts: an unflushed record found in the log becomes visible, so it
// must be made permanent first.
TEST(Crash, RecoveredChangeSurvivesALaterPowerFailure) {
    SimulatedDisk disk;
    auto store = open_simulated(disk).value();
    disk.flush_fails = true;
    ASSERT_FALSE(store->put("a", "1"));
    EXPECT_FALSE(open_simulated(disk)) << "must not open if the flush fails";

    disk.flush_fails = false;
    ASSERT_EQ(open_simulated(disk).value()->get("a"), "1");
    disk.lose_power();
    EXPECT_EQ(open_simulated(disk).value()->get("a"), "1");
}

// Random changes, failures and power losses, compared with a plain map.
TEST(Crash, RandomOperationsMatchAModel) {
    for (unsigned seed = 0; seed < 300; ++seed) {
        SCOPED_TRACE(seed);
        std::mt19937 random(seed);
        auto pick = [&](unsigned limit) { return random() % limit; };
        SimulatedDisk disk;
        auto store = open_simulated(disk).value();
        Model model;

        for (int step = 0; step < 200; ++step) {
            Change change{"k" + std::to_string(pick(20)), std::nullopt};
            if (pick(3) != 0) change.value = std::string(pick(30), char('a' + pick(26)));

            unsigned fault = pick(20);
            if (fault == 0) disk.flush_fails = true;
            if (fault == 1) disk.append_fails_after = pick(40);
            bool acknowledged = commit(*store, change).has_value();
            ASSERT_EQ(acknowledged, fault > 1);
            if (acknowledged) apply(model, change);
            ASSERT_EQ(contents(*store), model);

            if (!acknowledged || pick(20) == 0) {
                store.reset();
                disk.lose_power(pick(60));
                auto reopened = open_simulated(disk);
                ASSERT_TRUE(reopened);
                store = std::move(*reopened);
                // The change in progress may have survived, but only as a whole.
                if (!acknowledged && contents(*store) != model) apply(model, change);
                ASSERT_EQ(contents(*store), model);
            }
        }
    }
}

TEST(Threads, ConcurrentChangesAllSurvive) {
    SimulatedDisk disk;
    auto store = open_simulated(disk).value();
    {
        std::vector<std::jthread> threads;
        for (int t = 0; t < 4; ++t) {
            threads.emplace_back([&store, t] {
                for (int i = 0; i < 200; ++i) {
                    std::string name = std::to_string(t) + "/" + std::to_string(i);
                    EXPECT_TRUE(store->put(name, name));
                    EXPECT_EQ(store->get(name), name);
                    store->list(std::to_string(t));
                }
            });
        }
    }
    disk.lose_power();
    EXPECT_EQ(contents(*open_simulated(disk).value()).size(), 800u);
}

// The tests below use real files.
class LinuxFileTest : public testing::Test {
protected:
    void SetUp() override {
        std::string pattern = testing::TempDir() + "ostore-XXXXXX";
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        directory_ = pattern;
        path_ = directory_ + "/log";
    }
    void TearDown() override { std::filesystem::remove_all(directory_); }

    std::string directory_;
    std::string path_;
};

TEST_F(LinuxFileTest, RecoversAndRemovesAnUnfinishedRecord) {
    ASSERT_TRUE(MetadataStore::open(open_file(path_).value()).value()->put("a", "1"));
    auto size = std::filesystem::file_size(path_);
    std::ofstream(path_, std::ios::app) << "unfinished";

    EXPECT_EQ(MetadataStore::open(open_file(path_).value()).value()->get("a"), "1");
    EXPECT_EQ(std::filesystem::file_size(path_), size);
}

TEST_F(LinuxFileTest, RefusesASecondOpenAndAMissingDirectory) {
    auto first = open_file(path_);
    ASSERT_TRUE(first);
    EXPECT_FALSE(open_file(path_));
    EXPECT_FALSE(open_file(directory_ + "/missing/log"));
}

// Kills a process while it writes, then checks that everything it acknowledged is there.
TEST_F(LinuxFileTest, AcknowledgedChangesSurviveKill) {
    std::mt19937 random(1);
    int acknowledged = 0;
    for (int round = 0; round < 20; ++round) {
        int pipe_ends[2];
        ASSERT_EQ(::pipe(pipe_ends), 0);
        pid_t child = ::fork();
        ASSERT_GE(child, 0);
        if (child == 0) {
            ::close(pipe_ends[0]);
            auto store = MetadataStore::open(open_file(path_).value()).value();
            for (int i = acknowledged;; ++i) {
                if (!store->put(std::to_string(i), "value")) ::_exit(1);
                if (::write(pipe_ends[1], &i, sizeof i) != sizeof i) ::_exit(1);
            }
        }
        ::close(pipe_ends[1]);
        int last = 0;
        ASSERT_EQ(::read(pipe_ends[0], &last, sizeof last), ssize_t(sizeof last));
        ::usleep(random() % 10000);
        ::kill(child, SIGKILL);
        ::waitpid(child, nullptr, 0);
        while (::read(pipe_ends[0], &last, sizeof last) == ssize_t(sizeof last)) {
        }
        ::close(pipe_ends[0]);
        acknowledged = last + 1;

        auto store = MetadataStore::open(open_file(path_).value());
        ASSERT_TRUE(store);
        for (int i = 0; i < acknowledged; ++i) {
            ASSERT_EQ((*store)->get(std::to_string(i)), "value") << i;
        }
    }
    RecordProperty("acknowledged", acknowledged);
}

}  // namespace
}  // namespace ostore
