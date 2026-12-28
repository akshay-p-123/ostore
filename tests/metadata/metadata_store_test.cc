#include "metadata/metadata_store.h"

#include <gtest/gtest.h>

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
using ostore::metadata::Location;
using ostore::metadata::MetadataStore;

// Every byte differs, so a byte in the wrong place shows.
constexpr Location kA{0x0102030405060708, {0x1112131415161718, 0x2122232425262728}};
constexpr Location kB{7, {0, 100}};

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
        auto opened = MetadataStore::open(path, env.get());
        ASSERT_TRUE(opened) << opened.error().message;
        store = std::move(*opened);
    }
    void lose_power() {
        const auto copy = root + "/after-" + std::to_string(++copies);
        system->copy_after_power_loss(directory, copy, Names::flushed);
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
    ASSERT_TRUE(store->put("x", kA));
    EXPECT_EQ(store->get("x").value(), kA);
    ASSERT_TRUE(store->put("x", kB));
    EXPECT_EQ(store->get("x").value(), kB);
    ASSERT_TRUE(store->remove("x"));
    EXPECT_EQ(store->get("x").value(), std::nullopt);
    EXPECT_TRUE(store->remove("x"));
}

TEST_F(MetadataStoreTest, AcknowledgedChangesSurvivePowerLoss) {
    ASSERT_TRUE(store->put("kept", kA));
    ASSERT_TRUE(store->put("replaced", kA));
    ASSERT_TRUE(store->put("removed", kA));
    lose_power();
    EXPECT_EQ(store->get("removed").value(), kA);
    ASSERT_TRUE(store->put("replaced", kB));
    ASSERT_TRUE(store->remove("removed"));
    lose_power();
    EXPECT_EQ(store->get("kept").value(), kA);
    EXPECT_EQ(store->get("replaced").value(), kB);
    EXPECT_EQ(store->get("removed").value(), std::nullopt);
}

TEST_F(MetadataStoreTest, ChangeIsHiddenUntilItIsFlushed) {
    ASSERT_TRUE(store->put("x", kA));
    const auto before = system->log_flushes();
    system->hold_log_flushes(true);
    auto put = std::async(std::launch::async, [&] { return store->put("x", kB); });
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
    ASSERT_TRUE(store->put("x", kA));
    system->fail_flushes(".log");
    const auto failed = store->put("x", kB);
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error().code, ErrorCode::io);

    // The disk works again, but only a restart may accept changes.
    system->fail_flushes("");
    const auto put = store->put("y", kB);
    ASSERT_FALSE(put);
    EXPECT_EQ(put.error().code, ErrorCode::stopped);
    EXPECT_FALSE(store->remove("x"));
    EXPECT_EQ(store->get("x").value(), kA);
    EXPECT_EQ(store->get("y").value(), std::nullopt);

    lose_power();
    EXPECT_EQ(store->get("x").value(), kA);
    EXPECT_TRUE(store->put("y", kB));
}

TEST_F(MetadataStoreTest, RefusesToOpenIfTheLogIsDamagedInTheMiddle) {
    for (const auto* name : {"x", "y", "z"}) ASSERT_TRUE(store->put(name, kA));
    store.reset();
    std::fstream file(log(), std::ios::in | std::ios::out | std::ios::binary);
    file.seekg(20);  // inside the first record
    const auto byte = static_cast<char>(file.get());
    file.seekp(20);
    file.put(static_cast<char>(byte ^ 1));
    file.close();
    ASSERT_TRUE(file);

    const auto opened = MetadataStore::open(directory, env.get());
    ASSERT_FALSE(opened);
    EXPECT_EQ(opened.error().code, ErrorCode::corrupt);
}

// A crash can leave part of a change that was still being saved. It must not block the store.
TEST_F(MetadataStoreTest, OpensIfAnUnacknowledgedChangeWasCutOff) {
    for (const auto* name : {"x", "y"}) ASSERT_TRUE(store->put(name, kA));
    const auto path = log();
    const auto acknowledged = std::filesystem::file_size(path);
    system->fail_flushes(".log");
    ASSERT_FALSE(store->put("z", kA));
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
        EXPECT_TRUE(store->put("z", kB));
    }
}

// Each of these would otherwise open with changes missing, or as a new store.
TEST_F(MetadataStoreTest, RefusesToOpenIfAFileIsMissing) {
    ASSERT_TRUE(store->put("x", kA));
    store.reset();
    for (const auto& name : {log().filename().string(), std::string("NEWEST_LOG"),
                             std::string("CURRENT")}) {
        const auto file = std::filesystem::path(directory) / name;
        const auto aside = std::filesystem::path(root) / name;
        std::filesystem::rename(file, aside);
        const auto opened = MetadataStore::open(directory, env.get());
        ASSERT_FALSE(opened) << name;
        EXPECT_EQ(opened.error().code, ErrorCode::corrupt) << name;
        std::filesystem::rename(aside, file);
    }
    EXPECT_FALSE(MetadataStore::open(root + "/missing", env.get()));
    // The refusals changed nothing.
    open(directory);
    EXPECT_EQ(store->get("x").value(), kA);
}

TEST_F(MetadataStoreTest, RefusesToOpenIfTheNewestLogNameIsDamaged) {
    store.reset();
    for (const auto* text : {"", "000004.log", "000004\n"}) {
        std::ofstream(directory + "/NEWEST_LOG", std::ios::trunc) << text;
        const auto opened = MetadataStore::open(directory, env.get());
        ASSERT_FALSE(opened) << text;
        EXPECT_EQ(opened.error().code, ErrorCode::corrupt) << text;
    }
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
        for (const auto names : {Names::flushed, Names::flushed_and_newest_log, Names::all}) {
            const int saved = acknowledged;
            const auto path = root + "/step-" + std::to_string(after.size());
            system->copy_after_power_loss(directory, path, names);
            after.push_back({path, saved});
        }
    };
    for (int i = 0; i < 3; ++i) {
        open(directory);
        ASSERT_TRUE(store->put(std::to_string(i), kA));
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
        EXPECT_TRUE(store->put("new", kB));
    }
}

// RocksDB also starts a new log once it holds 64 MiB of changes. Long names get there quickly.
TEST_F(MetadataStoreTest, TracksLogsStartedWhileOpen) {
    const auto newest = [&] {
        std::string name;
        std::getline(std::ifstream(directory + "/NEWEST_LOG") >> std::ws, name);
        return name;
    };
    const auto name = [](int i) { return std::string(4 << 20, 'n') + std::to_string(i); };
    const auto first = newest();
    int saved = 0;
    while (newest() == first && saved < 40) ASSERT_TRUE(store->put(name(saved++), kA));
    ASSERT_NE(newest(), first);
    lose_power();
    for (int i = 0; i < saved; ++i) EXPECT_EQ(store->get(name(i)).value(), kA);

    // If the name of the next log cannot be saved, changes are refused.
    system->fail_flushes("NEWEST_LOG");
    int more = saved;
    while (more < saved + 40 && store->put(name(more), kA)) ++more;
    ASSERT_LT(more, saved + 40);
    system->fail_flushes("");
    EXPECT_FALSE(store->put("x", kA));
    lose_power();
    for (int i = 0; i < more; ++i) EXPECT_EQ(store->get(name(i)).value(), kA);
}

TEST_F(MetadataStoreTest, WaitingChangesShareAFlush) {
    constexpr int kWaiting = 8;
    const auto before = system->log_flushes();
    system->hold_log_flushes(true);
    std::vector<std::future<bool>> puts;
    for (int i = 0; i <= kWaiting; ++i) {
        puts.push_back(std::async(std::launch::async, [this, i] {
            return store->put(std::to_string(i), kA).has_value();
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
