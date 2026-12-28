#include "store/object_store.h"

#include <gtest/gtest.h>
#include <rocksdb/env.h>
#include <stdlib.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "../metadata/faulty_file_system.h"

namespace {

namespace fs = std::filesystem;
using ostore::data::ErrorCode;
using ostore::data::File;
using ostore::data::Result;
using ostore::store::ObjectStore;
using ostore::store::Problem;
using Bytes = std::vector<std::byte>;
using Objects = std::map<std::string, Bytes>;

constexpr std::uint64_t kAlignment = 4096;  // every record starts at a multiple of this

Bytes filled(std::size_t size, int value) { return Bytes(size, std::byte(value)); }

Bytes read_file(const fs::path& path) {
    std::ifstream in(path, std::ios::binary);
    const std::string text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    const auto* start = reinterpret_cast<const std::byte*>(text.data());
    return Bytes(start, start + text.size());
}

void flip(const fs::path& path, std::uint64_t offset) {
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    file.seekg(static_cast<std::streamoff>(offset));
    const auto byte = file.get();
    file.seekp(static_cast<std::streamoff>(offset));
    file.put(static_cast<char>(byte ^ 0xff));
    ASSERT_TRUE(file.good());
}

// A real file that keeps a copy of what was flushed, as it would be after a power failure.
class TrackedFile : public File {
public:
    TrackedFile(std::unique_ptr<File> file, fs::path path, fs::path flushed,
                std::function<void()> on_step)
        : file_(std::move(file)),
          path_(std::move(path)),
          flushed_(std::move(flushed)),
          on_step_(std::move(on_step)) {}

    Result<void> write_at(std::uint64_t offset, std::span<const std::byte> bytes) override {
        auto result = file_->write_at(offset, bytes);
        on_step_();
        return result;
    }
    Result<Bytes> read(std::uint64_t offset, std::size_t size) override {
        return file_->read(offset, size);
    }
    Result<std::uint64_t> size() override { return file_->size(); }
    Result<void> flush() override {
        auto result = file_->flush();
        if (result) fs::copy_file(path_, flushed_, fs::copy_options::overwrite_existing);
        on_step_();
        return result;
    }

private:
    const std::unique_ptr<File> file_;
    const fs::path path_, flushed_;
    const std::function<void()> on_step_;
};

class ObjectStoreTest : public testing::Test {
protected:
    void SetUp() override {
        std::string pattern = testing::TempDir() + "/store-XXXXXX";
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        root = pattern;
        directory = root / "store";
        fs::create_directory(directory);
        open();
    }
    void TearDown() override {
        store.reset();
        if (!root.empty()) fs::remove_all(root);
    }

    void open() {
        store.reset();
        auto opened = ObjectStore::open(directory);
        ASSERT_TRUE(opened) << opened.error().message;
        store = std::move(*opened);
    }
    void put(const std::string& name, const Bytes& bytes) { ASSERT_TRUE(store->put(name, bytes)); }

    // RocksDB's log that has changes in it.
    fs::path log() const {
        fs::path found;
        for (const auto& entry : fs::directory_iterator(directory / "metadata")) {
            if (entry.path().extension() == ".log" && entry.file_size() > 0) found = entry.path();
        }
        return found;
    }
    // Loses every location that RocksDB has only in its log.
    void empty_log() {
        store.reset();
        ASSERT_FALSE(log().empty());
        fs::resize_file(log(), 0);
    }
    // The first data file, which holds everything saved before the first restart.
    fs::path data_file() const { return directory / "1.data"; }
    // Where these bytes are in the first data file.
    std::uint64_t find(const Bytes& bytes) const {
        const auto contents = read_file(data_file());
        const auto at = std::search(contents.begin(), contents.end(), bytes.begin(), bytes.end());
        EXPECT_NE(at, contents.end());
        return static_cast<std::uint64_t>(at - contents.begin());
    }
    bool has_problem(Problem::Kind kind, const std::string& name) const {
        return std::ranges::any_of(store->problems(), [&](const Problem& problem) {
            return problem.kind == kind && problem.name == name;
        });
    }

    fs::path root, directory;
    std::unique_ptr<ObjectStore> store;
};

TEST_F(ObjectStoreTest, PutReplaceAndRemove) {
    EXPECT_EQ(store->get("x").value(), std::nullopt);
    put("x", filled(10000, 1));
    EXPECT_EQ(store->get("x").value(), filled(10000, 1));
    put("x", filled(20, 2));
    put("empty", {});
    EXPECT_EQ(store->get("x").value(), filled(20, 2));
    EXPECT_EQ(store->get("empty").value(), Bytes());
    ASSERT_TRUE(store->remove("x"));
    EXPECT_EQ(store->get("x").value(), std::nullopt);
}

// Cases 1, 3 and 4 of a lost log end: plain, replaced and deleted objects.
TEST_F(ObjectStoreTest, LogCutAnywhereLosesNothingAcknowledged) {
    std::vector<std::uint64_t> sizes;
    const auto changed = [&] { sizes.push_back(fs::file_size(log())); };
    put("kept", filled(5000, 1));
    ASSERT_FALSE(log().empty());
    changed();
    put("replaced", filled(10, 2));
    changed();
    put("deleted", filled(10, 3));
    changed();
    put("replaced", filled(20, 4));
    changed();
    ASSERT_TRUE(store->remove("deleted"));
    changed();
    store.reset();
    for (std::uint64_t size = 0; size < sizes.back(); size += 9) sizes.push_back(size);

    const auto original = directory;
    const auto name = log().filename();
    for (const auto size : sizes) {
        SCOPED_TRACE("log cut to " + std::to_string(size) + " bytes");
        directory = root / ("cut-" + std::to_string(size));
        if (fs::exists(directory)) continue;
        fs::copy(original, directory, fs::copy_options::recursive);
        fs::resize_file(directory / "metadata" / name, size);
        ASSERT_NO_FATAL_FAILURE(open());
        EXPECT_EQ(store->get("kept").value(), filled(5000, 1));
        EXPECT_EQ(store->get("replaced").value(), filled(20, 4));
        EXPECT_EQ(store->get("deleted").value(), std::nullopt);
        EXPECT_TRUE(store->problems().empty());
    }
}

TEST_F(ObjectStoreTest, MissingNewestLogLosesNothingAcknowledged) {
    put("x", filled(10, 1));
    put("y", filled(10, 2));
    ASSERT_TRUE(store->remove("y"));
    store.reset();
    ASSERT_FALSE(log().empty());
    fs::remove(log());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(store->get("x").value(), filled(10, 1));
    EXPECT_EQ(store->get("y").value(), std::nullopt);
}

TEST_F(ObjectStoreTest, SameWinnerBeforeAndAfterARestore) {
    constexpr int kNames = 20;
    for (int i = 0; i < kNames; ++i) {
        std::vector<std::future<bool>> puts;
        for (int value = 1; value <= 4; ++value) {
            puts.push_back(std::async(std::launch::async, [this, i, value] {
                return store->put(std::to_string(i), filled(10, value)).has_value();
            }));
        }
        for (auto& one : puts) EXPECT_TRUE(one.get());
    }
    std::vector<std::optional<Bytes>> winners;
    for (int i = 0; i < kNames; ++i) {
        winners.push_back(store->get(std::to_string(i)).value());
        ASSERT_TRUE(winners.back());
    }
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(open());
    for (int i = 0; i < kNames; ++i) {
        EXPECT_EQ(store->get(std::to_string(i)).value(), winners[static_cast<std::size_t>(i)]);
    }
}

TEST_F(ObjectStoreTest, ChangesToDifferentNamesAtTheSameTime) {
    constexpr int kThreads = 4;
    constexpr int kNames = 20;  // per thread
    const auto name = [](int thread, int i) {
        return std::to_string(thread) + "-" + std::to_string(i);
    };
    const auto bytes = [](int thread, int i) { return filled(5000, thread * kNames + i); };
    const auto is_removed = [](int i) { return i % 3 == 0; };
    const auto is_right = [&](int thread, int i) {
        const auto got = store->get(name(thread, i));
        return got && (is_removed(i) ? !*got : *got == bytes(thread, i));
    };

    std::vector<std::future<int>> threads;
    for (int thread = 0; thread < kThreads; ++thread) {
        threads.push_back(std::async(std::launch::async, [&, thread] {
            int right = 0;
            for (int i = 0; i < kNames; ++i) {
                const auto saved = store->put(name(thread, i), bytes(thread, i));
                const auto got = store->get(name(thread, i));
                const bool read_back = saved && got && *got == bytes(thread, i);
                const bool removed = !is_removed(i) || store->remove(name(thread, i));
                right += read_back && removed && is_right(thread, i);
            }
            return right;
        }));
    }
    for (auto& thread : threads) EXPECT_EQ(thread.get(), kNames);

    // Once with RocksDB's log, and once restored from the data file alone.
    const auto original = directory;
    store.reset();
    for (const bool lose_log : {false, true}) {
        SCOPED_TRACE(lose_log ? "log lost" : "log kept");
        directory = root / (lose_log ? "lost" : "kept");
        fs::copy(original, directory, fs::copy_options::recursive);
        if (lose_log) {
            ASSERT_NO_FATAL_FAILURE(empty_log());
        }
        ASSERT_NO_FATAL_FAILURE(open());
        for (int thread = 0; thread < kThreads; ++thread) {
            for (int i = 0; i < kNames; ++i) EXPECT_TRUE(is_right(thread, i)) << name(thread, i);
        }
    }
}

TEST_F(ObjectStoreTest, DataFileCutShortIsReportedAndNeverGivesWrongBytes) {
    put("x", filled(5000, 1));
    put("y", filled(5000, 2));
    store.reset();
    ASSERT_TRUE(fs::exists(data_file()));
    const auto original = directory;
    const auto y_end = find(filled(5000, 2)) + 5000;
    for (std::uint64_t size = 0; size < y_end; size += 1000) {
        SCOPED_TRACE("data file cut to " + std::to_string(size) + " bytes");
        directory = root / ("cut-" + std::to_string(size));
        fs::copy(original, directory, fs::copy_options::recursive);
        fs::resize_file(data_file(), size);
        ASSERT_NO_FATAL_FAILURE(open());
        // An error is right for either. "Not found" would hide the loss.
        const auto x = store->get("x");
        if (x) {
            EXPECT_EQ(*x, filled(5000, 1));
        }
        EXPECT_FALSE(store->get("y"));
        // The new data file must not give its bytes to old locations.
        put("z", filled(5000, 3));
        EXPECT_FALSE(store->get("y"));
        EXPECT_EQ(store->get("z").value(), filled(5000, 3));
    }
}

TEST_F(ObjectStoreTest, DamagedObjectIsReportedAndOthersStillWork) {
    put("x", filled(5000, 1));
    put("y", filled(5000, 2));
    store.reset();
    ASSERT_TRUE(fs::exists(data_file()));
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), find(filled(5000, 1)) + 100));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(has_problem(Problem::Kind::damaged, "x"));
    const auto x = store->get("x");
    ASSERT_FALSE(x);
    EXPECT_EQ(x.error().code, ErrorCode::corrupt);
    EXPECT_EQ(store->get("y").value(), filled(5000, 2));
}

TEST_F(ObjectStoreTest, OlderVersionDoesNotReplaceADamagedOne) {
    put("x", filled(5000, 1));
    put("x", filled(5000, 2));
    store.reset();
    ASSERT_TRUE(fs::exists(data_file()));
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), find(filled(5000, 2)) + 100));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(has_problem(Problem::Kind::damaged, "x"));
    EXPECT_FALSE(store->get("x"));
}

TEST_F(ObjectStoreTest, DamagedObjectWithoutALocationIsASuspect) {
    put("x", filled(5000, 1));
    put("y", filled(5000, 2));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), find(filled(5000, 1)) + 100));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(has_problem(Problem::Kind::suspect, "x"));
    EXPECT_EQ(store->get("y").value(), filled(5000, 2));
}

TEST_F(ObjectStoreTest, DeletedObjectStaysDeletedIfTheRecordOfTheDeleteIsDamaged) {
    put("x", filled(10, 1));
    ASSERT_TRUE(store->remove("x"));
    store.reset();
    ASSERT_TRUE(fs::exists(data_file()));
    // The last record in the file.
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), fs::file_size(data_file()) - kAlignment));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_FALSE(store->problems().empty());
    EXPECT_EQ(store->get("x").value(), std::nullopt);
}

TEST_F(ObjectStoreTest, ObjectPutAgainAfterADeleteIsReturned) {
    put("x", filled(10, 1));
    ASSERT_TRUE(store->remove("x"));
    put("x", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(store->get("x").value(), filled(10, 2));
    // Also when the changes are in different data files.
    ASSERT_TRUE(store->remove("x"));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(store->get("x").value(), std::nullopt);
    put("x", filled(10, 3));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(store->get("x").value(), filled(10, 3));
}

// The number of the damaged DELETE must not be used again, although the scan cannot find it.
TEST_F(ObjectStoreTest, ObjectPutAgainSurvivesIfADamagedDeleteCameBefore) {
    put("x", filled(10, 1));
    ASSERT_TRUE(store->remove("x"));
    store.reset();
    ASSERT_TRUE(fs::exists(data_file()));
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), fs::file_size(data_file()) - kAlignment));
    ASSERT_NO_FATAL_FAILURE(open());
    // Opening moved the DELETE out of the log, so only this PUT is lost with it.
    put("x", filled(10, 3));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(store->get("x").value(), filled(10, 3));
}

TEST_F(ObjectStoreTest, NumberOfALostDataFileIsNotUsedAgain) {
    put("old", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    put("x", filled(10, 2));
    store.reset();
    const auto lost = directory / "2.data";
    ASSERT_TRUE(fs::remove(lost));
    ASSERT_NO_FATAL_FAILURE(open());
    // The same size and place in the new file as "x" had in the lost one.
    put("y", filled(10, 3));
    EXPECT_FALSE(fs::exists(lost));
    EXPECT_FALSE(store->get("x"));
    EXPECT_EQ(store->get("y").value(), filled(10, 3));
    EXPECT_EQ(store->get("old").value(), filled(10, 1));
}

TEST_F(ObjectStoreTest, RefusesToOpenWithoutItsMetadata) {
    put("x", filled(10, 1));
    store.reset();
    ASSERT_TRUE(fs::exists(directory / "metadata"));
    fs::rename(directory / "metadata", root / "aside");
    EXPECT_FALSE(ObjectStore::open(directory));
}

// Lose power after every step of two opens, with a PUT, a replacement and a DELETE in each.
TEST_F(ObjectStoreTest, PowerLossAtAnyStepLosesNothingAcknowledged) {
    const auto faulty = std::make_shared<FaultyFileSystem>();
    const auto env = rocksdb::NewCompositeEnv(faulty);
    const auto live = root / "live";
    const auto flushed = root / "flushed";
    fs::create_directory(live);
    fs::create_directory(flushed);

    std::vector<Objects> history{{}};  // after each acknowledged change
    std::atomic<std::size_t> acknowledged = 0;
    struct Copy {
        fs::path path;
        std::size_t acknowledged;
    };
    std::mutex mutex;
    std::vector<Copy> copies;
    // One copy has only what was flushed, and the other everything that was written.
    const std::function<void()> step = [&] {
        std::lock_guard lock(mutex);
        for (const auto names : {Names::flushed, Names::all}) {
            const Copy copy{root / ("after-" + std::to_string(copies.size())), acknowledged};
            fs::create_directory(copy.path);
            for (const auto& entry : fs::directory_iterator(names == Names::all ? live : flushed)) {
                if (entry.path().extension() == ".data") {
                    fs::copy_file(entry.path(), copy.path / entry.path().filename());
                }
            }
            faulty->copy_after_power_loss(live / "metadata", copy.path / "metadata", names);
            copies.push_back(copy);
        }
    };
    ObjectStore::System system;
    system.env = env.get();
    system.create_file = [&](const std::string& in,
                             const std::string& name) -> Result<std::unique_ptr<File>> {
        auto file = ostore::data::create_file(in, name);
        if (!file) return file;
        std::ofstream(flushed / name).flush();
        step();
        return std::make_unique<TrackedFile>(std::move(*file), fs::path(in) / name, flushed / name,
                                             step);
    };

    faulty->on_step = step;
    for (int round = 1; round <= 2; ++round) {
        const auto opened = ObjectStore::open(live, system);
        ASSERT_TRUE(opened) << opened.error().message;
        const auto value = 10 * round;
        const auto change = [&](const std::string& name, std::optional<Bytes> bytes) {
            auto next = history.back();
            next.erase(name);
            if (bytes) next[name] = *bytes;
            {
                std::lock_guard lock(mutex);
                history.push_back(next);
            }
            ASSERT_TRUE(bytes ? (*opened)->put(name, *bytes) : (*opened)->remove(name));
            acknowledged = history.size() - 1;
        };
        ASSERT_NO_FATAL_FAILURE(change("x", filled(5000, value + 1)));
        ASSERT_NO_FATAL_FAILURE(change("y", filled(10, value + 2)));
        ASSERT_NO_FATAL_FAILURE(change("x", filled(5000, value + 3)));
        ASSERT_NO_FATAL_FAILURE(change("y", std::nullopt));
    }
    faulty->on_step = nullptr;

    // Each change writes and flushes a data file and a log.
    ASSERT_GE(copies.size(), 2u * 8 * 3);
    for (const auto& copy : copies) {
        SCOPED_TRACE(copy.path.filename().string() + ", with " +
                     std::to_string(copy.acknowledged) + " changes acknowledged");
        directory = copy.path;
        ASSERT_NO_FATAL_FAILURE(open());
        Objects found;
        for (const std::string name : {"x", "y"}) {
            const auto object = store->get(name);
            ASSERT_TRUE(object) << object.error().message;
            if (*object) found[name] = **object;
        }
        // The change in progress may or may not have been saved.
        const auto next = std::min(copy.acknowledged + 1, history.size() - 1);
        EXPECT_TRUE(found == history[copy.acknowledged] || found == history[next]);
        put("new", filled(10, 9));
        ASSERT_NO_FATAL_FAILURE(open());
        EXPECT_EQ(store->get("new").value(), filled(10, 9));
    }
}

}  // namespace
