#include "metadata/metadata_store.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "faulty_file_system.h"

// The packaged RocksDB is not built for the data race checker, which therefore cannot see how
// RocksDB hands memory between threads. To share a flush, one thread copies the changes of the
// others with string::append. Ignore reports in that copy, and in RocksDB itself.
extern "C" const char* __tsan_default_suppressions() {
    return "race:librocksdb.so\nrace:basic_string*_M_append\n";
}

namespace {

using namespace std::chrono_literals;
using ostore::data::ErrorCode;
using ostore::metadata::Entry;
using ostore::metadata::Location;
using ostore::metadata::MetadataStore;

// Every byte differs, so a byte in the wrong place shows.
const Entry kA{0x3132333435363738,
                   Location{0x0102030405060708, {0x1112131415161718, 0x2122232425262728}, "tag-a"}};
const Entry kB{0x3132333435363739, Location{7, {0, 100}, std::string(255, 'e')}};
const Entry kDeleted{0x4142434445464748, std::nullopt};

[[nodiscard]] bool eventually(const std::function<bool()>& condition) {
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!condition()) {
        if (std::chrono::steady_clock::now() > deadline) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

class MetadataStoreTest : public testing::Test {
protected:
    void SetUp() override {
        std::string pattern = testing::TempDir() + "/metadata-XXXXXX";
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        root = pattern;
        directory = root + "/db";
        std::filesystem::create_directory(directory);
        open(directory);
    }
    void TearDown() override {
        store.reset();
        if (!root.empty()) std::filesystem::remove_all(root);
    }

    void open(const std::string& path) {
        store.reset();
        auto opened = MetadataStore::open(path, true, env.get());
        ASSERT_TRUE(opened) << opened.error().message;
        store = std::move(*opened);
    }
    void lose_power() {
        const auto copy = root + "/after-" + std::to_string(++copies);
        system->copy_after_power_loss(directory, copy, Names::flushed);
        open(copy);
        directory = copy;
    }
    // Must not open the store before the logs are emptied: opening moves their changes to a table.
    void lose_power_and_logs() {
        const auto copy = root + "/after-" + std::to_string(++copies);
        system->copy_after_power_loss(directory, copy, Names::flushed);
        for (const auto& entry : std::filesystem::directory_iterator(copy)) {
            if (entry.path().extension() == ".log") std::filesystem::resize_file(entry.path(), 0);
        }
        open(copy);
        directory = copy;
    }
    // The only log that has records in it.
    std::filesystem::path log() const {
        std::vector<std::filesystem::path> logs;
        for (const auto& entry : std::filesystem::directory_iterator(directory)) {
            if (entry.path().extension() == ".log" && entry.file_size() > 0) {
                logs.push_back(entry.path());
            }
        }
        EXPECT_EQ(logs.size(), 1u);
        return logs.at(0);
    }

    std::shared_ptr<FaultyFileSystem> system = std::make_shared<FaultyFileSystem>();
    std::unique_ptr<rocksdb::Env> env = rocksdb::NewCompositeEnv(system);
    std::string root;
    std::string directory;
    int copies = 0;
    std::unique_ptr<MetadataStore> store;
};

TEST_F(MetadataStoreTest, PutReplaceAndRemove) {
    EXPECT_EQ(store->get("x").value(), std::nullopt);
    ASSERT_TRUE(store->save("x", kA));
    EXPECT_EQ(store->get("x").value(), kA);
    ASSERT_TRUE(store->save("x", kB));
    EXPECT_EQ(store->get("x").value(), kB);
    ASSERT_TRUE(store->save("x", kDeleted));
    EXPECT_EQ(store->get("x").value(), kDeleted);
    ASSERT_TRUE(store->save("x", kA));
    EXPECT_EQ(store->get("x").value(), kA);
}

TEST_F(MetadataStoreTest, AcknowledgedChangesSurvivePowerLoss) {
    ASSERT_TRUE(store->save("kept", kA));
    ASSERT_TRUE(store->save("replaced", kA));
    ASSERT_TRUE(store->save("removed", kA));
    lose_power();
    EXPECT_EQ(store->get("removed").value(), kA);
    ASSERT_TRUE(store->save("replaced", kB));
    ASSERT_TRUE(store->save("removed", kDeleted));
    lose_power();
    EXPECT_EQ(store->get("kept").value(), kA);
    EXPECT_EQ(store->get("replaced").value(), kB);
    EXPECT_EQ(store->get("removed").value(), kDeleted);
}

TEST_F(MetadataStoreTest, ChangeIsHiddenUntilItIsFlushed) {
    ASSERT_TRUE(store->save("x", kA));
    const auto before = system->log_flushes();
    system->hold_log_flushes(true);
    auto put = std::async(std::launch::async, [&] { return store->save("x", kB); });
    const bool flushing = eventually([&] { return system->log_flushes() > before; });
    const auto during = store->get("x");
    const bool returned = put.wait_for(0s) == std::future_status::ready;
    system->hold_log_flushes(false);

    EXPECT_TRUE(put.get());
    EXPECT_TRUE(flushing);
    EXPECT_FALSE(returned);
    EXPECT_EQ(during.value(), kA);
    EXPECT_EQ(store->get("x").value(), kB);
}

TEST_F(MetadataStoreTest, FailedFlushRefusesChangesUntilRestart) {
    ASSERT_TRUE(store->save("x", kA));
    system->fail_flushes(".log");
    const auto failed = store->save("x", kB);
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error().code, ErrorCode::io);

    // The disk works again, but only a restart may accept changes.
    system->fail_flushes("");
    const auto put = store->save("y", kB);
    ASSERT_FALSE(put);
    EXPECT_EQ(put.error().code, ErrorCode::stopped);
    EXPECT_FALSE(store->save("x", kDeleted));
    EXPECT_EQ(store->get("x").value(), kA);
    EXPECT_EQ(store->get("y").value(), std::nullopt);

    lose_power();
    EXPECT_EQ(store->get("x").value(), kA);
    EXPECT_TRUE(store->save("y", kB));
}

TEST_F(MetadataStoreTest, RefusesToOpenIfTheLogIsDamagedInTheMiddle) {
    for (const auto* name : {"x", "y", "z"}) ASSERT_TRUE(store->save(name, kA));
    store.reset();
    std::fstream file(log(), std::ios::in | std::ios::out | std::ios::binary);
    file.seekg(20);  // inside the first record
    const auto byte = static_cast<char>(file.get());
    file.seekp(20);
    file.put(static_cast<char>(byte ^ 1));
    file.close();
    ASSERT_TRUE(file);

    const auto opened = MetadataStore::open(directory, true, env.get());
    ASSERT_FALSE(opened);
    EXPECT_EQ(opened.error().code, ErrorCode::corrupt);
}

// A crash can leave part of a change that was still being saved. It must not block the store.
TEST_F(MetadataStoreTest, OpensIfAnUnacknowledgedChangeWasCutOff) {
    for (const auto* name : {"x", "y"}) ASSERT_TRUE(store->save(name, kA));
    const auto path = log();
    const auto acknowledged = std::filesystem::file_size(path);
    system->fail_flushes(".log");
    ASSERT_FALSE(store->save("z", kA));
    store.reset();
    system->fail_flushes("");
    const auto written = std::filesystem::file_size(path);
    ASSERT_GT(written, acknowledged + 1);

    for (const auto size : {written - 1, acknowledged + 1, acknowledged}) {
        SCOPED_TRACE(size);
        const auto copy = root + "/cut-" + std::to_string(size);
        std::filesystem::copy(directory, copy);
        std::filesystem::resize_file(std::filesystem::path(copy) / path.filename(), size);
        open(copy);
        if (HasFatalFailure()) return;
        EXPECT_EQ(store->get("x").value(), kA);
        EXPECT_EQ(store->get("y").value(), kA);
        EXPECT_EQ(store->get("z").value(), std::nullopt);
        EXPECT_TRUE(store->save("z", kB));
    }
}

TEST_F(MetadataStoreTest, RefusesToMakeANewStoreInPlaceOfAnother) {
    ASSERT_TRUE(store->save("x", kA));
    store.reset();
    const auto current = std::filesystem::path(directory) / "CURRENT";
    const auto aside = std::filesystem::path(root) / "CURRENT";
    std::filesystem::rename(current, aside);
    EXPECT_FALSE(MetadataStore::open(directory, false, env.get()));
    std::filesystem::rename(aside, current);
    EXPECT_FALSE(MetadataStore::open(root + "/missing", false, env.get()));
    // The refusals changed nothing.
    open(directory);
    EXPECT_EQ(store->get("x").value(), kA);
}

TEST_F(MetadataStoreTest, FileNumbersAreNeverRepeated) {
    EXPECT_EQ(store->next_file(0).value(), 1u);
    EXPECT_EQ(store->next_file(0).value(), 2u);
    EXPECT_EQ(store->next_file(6).value(), 7u);
    lose_power_and_logs();
    EXPECT_EQ(store->next_file(3).value(), 8u);
    EXPECT_FALSE(store->save("", kA)) << "the empty name holds the file number";
}

// Every open starts a new log. Lose power after every step of three opens, with one change each.
TEST_F(MetadataStoreTest, PowerLossAtAnyStepLosesNothingAcknowledged) {
    struct Copy {
        std::string path;
        int acknowledged;
    };
    std::mutex mutex;
    std::vector<Copy> after;
    std::atomic<int> acknowledged = 0;
    store.reset();
    directory = root + "/steps";
    std::filesystem::create_directory(directory);
    system->on_step = [&] {
        std::lock_guard lock(mutex);
        for (const auto names : {Names::flushed, Names::all}) {
            const int saved = acknowledged;
            const auto path = root + "/step-" + std::to_string(after.size());
            system->copy_after_power_loss(directory, path, names);
            after.push_back({path, saved});
        }
    };
    for (int i = 0; i < 3; ++i) {
        open(directory);
        ASSERT_TRUE(store->save(std::to_string(i), kA));
        ++acknowledged;
    }
    store.reset();
    system->on_step = nullptr;

    EXPECT_GT(after.size(), 100u);
    for (const auto& copy : after) {
        SCOPED_TRACE(copy.path);
        open(copy.path);
        if (HasFatalFailure()) return;
        for (int i = 0; i < copy.acknowledged; ++i) {
            EXPECT_EQ(store->get(std::to_string(i)).value(), kA);
        }
        EXPECT_TRUE(store->save("new", kB));
    }
}

// RocksDB also starts a new log once it holds 64 MiB of changes. Long names get there quickly.
TEST_F(MetadataStoreTest, RemembersFinishedFiles) {
    ASSERT_TRUE(store->mark_finished(2));
    ASSERT_TRUE(store->mark_finished(0x0102030405060708));
    lose_power();
    EXPECT_FALSE(store->is_finished(1).value());
    EXPECT_TRUE(store->is_finished(2).value());
    EXPECT_TRUE(store->is_finished(0x0102030405060708).value());
}

TEST_F(MetadataStoreTest, ChangesInSeveralLogsSurvivePowerLoss) {
    const auto newest = [&] {
        std::string name;
        for (const auto& entry : std::filesystem::directory_iterator(directory)) {
            if (entry.path().extension() == ".log") {
                name = std::max(name, entry.path().filename().string());
            }
        }
        return name;
    };
    const auto name = [](int i) { return std::string(4 << 20, 'n') + std::to_string(i); };
    const auto first = newest();
    int saved = 0;
    while (newest() == first && saved < 40) ASSERT_TRUE(store->save(name(saved++), kA));
    ASSERT_NE(newest(), first);
    lose_power();
    for (int i = 0; i < saved; ++i) EXPECT_EQ(store->get(name(i)).value(), kA);
}

TEST_F(MetadataStoreTest, ChangesSavedOutsideTheLogSurviveItsLoss) {
    ASSERT_TRUE(store->save("x", kA));
    ASSERT_TRUE(store->save("y", kA));
    ASSERT_TRUE(store->save("y", kDeleted));
    ASSERT_TRUE(store->save_outside_log());
    lose_power_and_logs();
    EXPECT_EQ(store->get("x").value(), kA);
    EXPECT_EQ(store->get("y").value(), kDeleted);
}

TEST_F(MetadataStoreTest, FailureToSaveOutsideTheLogIsReported) {
    ASSERT_TRUE(store->save("x", kA));
    system->fail_flushes(".sst");
    EXPECT_FALSE(store->save_outside_log());
    EXPECT_FALSE(store->save("y", kB));
    EXPECT_EQ(store->get("x").value(), kA);
    system->fail_flushes("");
    lose_power();
    EXPECT_EQ(store->get("x").value(), kA);
}

TEST_F(MetadataStoreTest, WaitingChangesShareAFlush) {
    constexpr int kWaiting = 8;
    const auto before = system->log_flushes();
    system->hold_log_flushes(true);
    std::vector<std::future<bool>> puts;
    for (int i = 0; i <= kWaiting; ++i) {
        puts.push_back(std::async(std::launch::async, [this, i] {
            return store->save(std::to_string(i), kA).has_value();
        }));
    }
    const bool flushing = eventually([&] { return system->log_flushes() > before; });
    std::this_thread::sleep_for(100ms);  // time for the others to start waiting
    system->hold_log_flushes(false);
    for (auto& put : puts) EXPECT_TRUE(put.get());
    EXPECT_TRUE(flushing);
    EXPECT_LT(system->log_flushes() - before, 1u + kWaiting);
}

}  // namespace
