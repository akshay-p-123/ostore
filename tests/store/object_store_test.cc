#include "store/object_store.h"

#include <gtest/gtest.h>
#include <rocksdb/db.h>
#include <rocksdb/env.h>
#include <stdlib.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "../data/simulated_file.h"
#include "../metadata/faulty_file_system.h"
#include "metadata/metadata_store.h"

namespace {

namespace fs = std::filesystem;
using ostore::data::Error;
using ostore::data::ErrorCode;
using ostore::data::File;
using ostore::data::Result;
using ostore::metadata::MetadataStore;
using ostore::store::FromTo;
using ostore::store::Last;
using ostore::store::ObjectStore;
using ostore::store::Part;
using ostore::store::Problem;
using Bytes = std::vector<std::byte>;
using Objects = std::map<std::string, Bytes>;

constexpr std::uint64_t kAlignment = 4096;  // every record starts at a multiple of this

Bytes filled(std::size_t size, int value) { return Bytes(size, std::byte(value)); }

// Different for different bytes, and not always equally long.
std::string tag_of(const Bytes& bytes) {
    std::uint64_t hash = 14695981039346656037U;
    for (const auto byte : bytes) hash = (hash ^ static_cast<std::uint64_t>(byte)) * 1099511628211U;
    return "tag-" + std::to_string(hash) + std::string(hash % 50, '.');
}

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
    // `mutex` protects the copy.
    TrackedFile(std::unique_ptr<File> file, fs::path path, fs::path flushed, std::mutex& mutex,
                std::function<void()> on_step)
        : mutex_(mutex),
          file_(std::move(file)),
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
        if (result) {
            std::lock_guard lock(mutex_);
            fs::copy_file(path_, flushed_, fs::copy_options::overwrite_existing);
        }
        on_step_();
        return result;
    }

private:
    std::mutex& mutex_;
    const std::unique_ptr<File> file_;
    const fs::path path_, flushed_;
    const std::function<void()> on_step_;
};

// Whether this thread is reclaiming space. What it reads and writes then is for copies.
thread_local bool reclaiming = false;

Result<void> reclaim_here(ObjectStore& store) {
    reclaiming = true;
    auto result = store.reclaim();
    reclaiming = false;
    return result;
}

class ObjectStoreTest : public testing::Test {
protected:
    void SetUp() override {
        std::string pattern = testing::TempDir() + "/store-XXXXXX";
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        root = pattern;
        directory = root / "store";
        fs::create_directory(directory);
        // The disk of the machine that runs the tests must not matter.
        system.used_share = [this](const std::string&) -> Result<double> { return used_share(); };
        system.env = env.get();
        open();
    }
    void TearDown() override {
        store.reset();
        if (!root.empty()) fs::remove_all(root);
    }

    void open() {
        store.reset();
        auto opened = ObjectStore::open(directory, system);
        ASSERT_TRUE(opened) << opened.error().message;
        store = std::move(*opened);
    }
    // Leaves the files as they are at this moment. Closing normally would finish the data files, so
    // that the next start scans none.
    void crash() {
        faulty->stopped = true;
        store.reset();
        faulty->stopped = false;
    }
    // Every object in these tests gets an ETag made from its bytes, and every GET checks it. So the
    // ETag and the bytes must stay together through everything that these tests do.
    Result<void> try_put(const std::string& name, const Bytes& bytes) {
        return store->put(name, bytes, tag_of(bytes));
    }
    void put(const std::string& name, const Bytes& bytes) { ASSERT_TRUE(try_put(name, bytes)); }
    Result<std::optional<Bytes>> get(const std::string& name) const {
        auto object = store->get(name);
        if (!object) return std::unexpected(object.error());
        if (!*object) return std::nullopt;
        EXPECT_EQ((*object)->etag, tag_of((*object)->bytes)) << name;
        return std::move((*object)->bytes);
    }

    // Damages the first record of a file, before its object. The object can still be read, but a
    // scan of the file reports a problem.
    void damage_first_record(int file) const {
        flip(directory / (std::to_string(file) + ".data"), kAlignment + 5);
    }
    bool has_problem_in(std::uint64_t file) const {
        return std::ranges::any_of(store->problems(),
                                   [&](const Problem& problem) { return problem.file == file; });
    }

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
        crash();
        ASSERT_FALSE(log().empty());
        fs::resize_file(log(), 0);
    }
    // The first data file, which holds everything saved before the first restart.
    fs::path data_file() const { return directory / "1.data"; }
    std::vector<std::uint64_t> data_files() const {
        std::vector<std::uint64_t> numbers;
        for (const auto& entry : fs::directory_iterator(directory)) {
            if (entry.path().extension() == ".data") {
                numbers.push_back(std::stoull(entry.path().stem().string()));
            }
        }
        std::ranges::sort(numbers);
        return numbers;
    }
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

    const std::shared_ptr<FaultyFileSystem> faulty = std::make_shared<FaultyFileSystem>();
    const std::unique_ptr<rocksdb::Env> env = rocksdb::NewCompositeEnv(faulty);
    fs::path root, directory;
    std::function<double()> used_share = [] { return 0.5; };
    ObjectStore::System system;
    std::unique_ptr<ObjectStore> store;
};

TEST_F(ObjectStoreTest, PutReplaceAndRemove) {
    EXPECT_EQ(get("x").value(), std::nullopt);
    put("x", filled(10000, 1));
    EXPECT_EQ(get("x").value(), filled(10000, 1));
    put("x", filled(20, 2));
    put("empty", {});
    EXPECT_EQ(get("x").value(), filled(20, 2));
    EXPECT_EQ(get("empty").value(), Bytes());
    ASSERT_TRUE(store->remove("x"));
    EXPECT_EQ(get("x").value(), std::nullopt);
}

TEST_F(ObjectStoreTest, EtagIsSavedAsItIsGiven) {
    using ostore::store::Object;
    const auto bytes = filled(5000, 1);
    // The same bytes may have different ETags, so the store must not make its own.
    const std::vector<std::string> etags = {"first", "", "0123-12", std::string(255, 'e')};
    for (const auto& etag : etags) {
        ASSERT_TRUE(store->put("x", bytes, etag));
        EXPECT_EQ(store->get("x").value(), (Object{bytes, etag, 0, bytes.size()}));
        ASSERT_NO_FATAL_FAILURE(open());
        EXPECT_EQ(store->get("x").value(), (Object{bytes, etag, 0, bytes.size()}));
    }
    const auto too_long = store->put("x", filled(10, 2), std::string(256, 'e'));
    ASSERT_FALSE(too_long);
    EXPECT_EQ(too_long.error().code, ErrorCode::invalid);
    EXPECT_EQ(store->get("x").value(), (Object{bytes, etags.back(), 0, bytes.size()}));
}

TEST_F(ObjectStoreTest, StoreInAnOlderFormatIsRefusedAndNotChanged) {
    put("x", filled(5000, 1));
    ASSERT_TRUE(store->remove("y"));
    store.reset();
    // As the format before ETags: number 2 in every entry, and in the marker of a data file.
    const auto entries = [&](bool make_old) {
        std::map<std::string, std::string> all;
        rocksdb::DB* raw = nullptr;
        EXPECT_TRUE(rocksdb::DB::Open({}, directory / "metadata", &raw).ok());
        const std::unique_ptr<rocksdb::DB> db(raw);
        const std::unique_ptr<rocksdb::Iterator> at(db->NewIterator({}));
        for (at->SeekToFirst(); at->Valid(); at->Next()) {
            auto value = at->value().ToString();
            if (make_old && !value.empty()) {
                value[0] = 2;
                EXPECT_TRUE(db->Put({}, at->key(), value).ok());
            }
            all[at->key().ToString()] = value;
        }
        return all;
    };
    const auto old_entries = entries(true);
    ASSERT_GE(old_entries.size(), 3u);
    {
        std::fstream file(data_file(), std::ios::in | std::ios::out | std::ios::binary);
        file.seekp(7);
        file.put('2');
    }
    const auto old_file = read_file(data_file());
    const auto opened = ObjectStore::open(directory, system);
    ASSERT_FALSE(opened);
    EXPECT_EQ(opened.error().code, ErrorCode::corrupt);
    EXPECT_EQ(entries(false), old_entries);
    EXPECT_EQ(read_file(data_file()), old_file);
    EXPECT_EQ(data_files(), std::vector<std::uint64_t>{1});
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
    crash();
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
        EXPECT_EQ(get("kept").value(), filled(5000, 1));
        EXPECT_EQ(get("replaced").value(), filled(20, 4));
        EXPECT_EQ(get("deleted").value(), std::nullopt);
        EXPECT_TRUE(store->problems().empty());
    }
}

TEST_F(ObjectStoreTest, MissingNewestLogLosesNothingAcknowledged) {
    put("x", filled(10, 1));
    put("y", filled(10, 2));
    ASSERT_TRUE(store->remove("y"));
    crash();
    ASSERT_FALSE(log().empty());
    fs::remove(log());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), filled(10, 1));
    EXPECT_EQ(get("y").value(), std::nullopt);
}

TEST_F(ObjectStoreTest, SameWinnerBeforeAndAfterARestore) {
    constexpr int kNames = 20;
    for (int i = 0; i < kNames; ++i) {
        std::vector<std::future<bool>> puts;
        for (int value = 1; value <= 4; ++value) {
            puts.push_back(std::async(std::launch::async, [this, i, value] {
                return try_put(std::to_string(i), filled(10, value)).has_value();
            }));
        }
        for (auto& one : puts) EXPECT_TRUE(one.get());
    }
    std::vector<std::optional<Bytes>> winners;
    for (int i = 0; i < kNames; ++i) {
        winners.push_back(get(std::to_string(i)).value());
        ASSERT_TRUE(winners.back());
    }
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(open());
    for (int i = 0; i < kNames; ++i) {
        EXPECT_EQ(get(std::to_string(i)).value(), winners[static_cast<std::size_t>(i)]);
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
        const auto got = get(name(thread, i));
        return got && (is_removed(i) ? !*got : *got == bytes(thread, i));
    };

    std::vector<std::future<int>> threads;
    for (int thread = 0; thread < kThreads; ++thread) {
        threads.push_back(std::async(std::launch::async, [&, thread] {
            int right = 0;
            for (int i = 0; i < kNames; ++i) {
                const auto saved = try_put(name(thread, i), bytes(thread, i));
                const auto got = get(name(thread, i));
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
    crash();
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
        const auto x = get("x");
        if (x) {
            EXPECT_EQ(*x, filled(5000, 1));
        }
        EXPECT_FALSE(get("y"));
        // The new data file must not give its bytes to old locations.
        put("z", filled(5000, 3));
        EXPECT_FALSE(get("y"));
        EXPECT_EQ(get("z").value(), filled(5000, 3));
    }
}

TEST_F(ObjectStoreTest, DamagedObjectIsReportedAndOthersStillWork) {
    put("x", filled(5000, 1));
    put("y", filled(5000, 2));
    crash();
    ASSERT_TRUE(fs::exists(data_file()));
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), find(filled(5000, 1)) + 100));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(has_problem(Problem::Kind::damaged, "x"));
    const auto x = get("x");
    ASSERT_FALSE(x);
    EXPECT_EQ(x.error().code, ErrorCode::corrupt);
    EXPECT_EQ(get("y").value(), filled(5000, 2));
}

TEST_F(ObjectStoreTest, OlderVersionDoesNotReplaceADamagedOne) {
    put("x", filled(5000, 1));
    put("x", filled(5000, 2));
    crash();
    ASSERT_TRUE(fs::exists(data_file()));
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), find(filled(5000, 2)) + 100));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(has_problem(Problem::Kind::damaged, "x"));
    EXPECT_FALSE(get("x"));
}

TEST_F(ObjectStoreTest, DamagedObjectWithoutALocationIsASuspect) {
    put("x", filled(5000, 1));
    put("y", filled(5000, 2));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), find(filled(5000, 1)) + 100));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(has_problem(Problem::Kind::suspect, "x"));
    EXPECT_EQ(get("y").value(), filled(5000, 2));
}

TEST_F(ObjectStoreTest, DeletedObjectStaysDeletedIfTheRecordOfTheDeleteIsDamaged) {
    put("x", filled(10, 1));
    ASSERT_TRUE(store->remove("x"));
    crash();
    ASSERT_TRUE(fs::exists(data_file()));
    // The last record in the file.
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), fs::file_size(data_file()) - kAlignment));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_FALSE(store->problems().empty());
    EXPECT_EQ(get("x").value(), std::nullopt);
}

TEST_F(ObjectStoreTest, ObjectPutAgainAfterADeleteIsReturned) {
    put("x", filled(10, 1));
    ASSERT_TRUE(store->remove("x"));
    put("x", filled(10, 2));
    crash();
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), filled(10, 2));
    // Also when the changes are in different data files.
    ASSERT_TRUE(store->remove("x"));
    crash();
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), std::nullopt);
    put("x", filled(10, 3));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), filled(10, 3));
}

// The number of the damaged DELETE must not be used again, although the scan cannot find it.
TEST_F(ObjectStoreTest, ObjectPutAgainSurvivesIfADamagedDeleteCameBefore) {
    put("x", filled(10, 1));
    ASSERT_TRUE(store->remove("x"));
    crash();
    ASSERT_TRUE(fs::exists(data_file()));
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), fs::file_size(data_file()) - kAlignment));
    ASSERT_NO_FATAL_FAILURE(open());
    // Opening moved the DELETE out of the log, so only this PUT is lost with it.
    put("x", filled(10, 3));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), filled(10, 3));
}

TEST_F(ObjectStoreTest, NumberOfALostDataFileIsNotUsedAgain) {
    put("old", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    put("x", filled(10, 2));
    crash();
    const auto lost = directory / "2.data";
    ASSERT_TRUE(fs::remove(lost));
    ASSERT_NO_FATAL_FAILURE(open());
    // The same size and place in the new file as "x" had in the lost one.
    put("y", filled(10, 3));
    EXPECT_FALSE(fs::exists(lost));
    EXPECT_FALSE(get("x"));
    EXPECT_EQ(get("y").value(), filled(10, 3));
    EXPECT_EQ(get("old").value(), filled(10, 1));
}

TEST_F(ObjectStoreTest, RefusesToOpenWithoutItsMetadata) {
    put("x", filled(10, 1));
    store.reset();
    ASSERT_TRUE(fs::exists(directory / "metadata"));
    fs::rename(directory / "metadata", root / "aside");
    EXPECT_FALSE(ObjectStore::open(directory));
}

// A file takes changes until it reaches the limit, so it can end after it.
constexpr std::uint64_t kOneChange = 2 * kAlignment;   // the file's start, and one small change
constexpr std::uint64_t kTwoChanges = 3 * kAlignment;

TEST_F(ObjectStoreTest, ChangesContinueInANewFileWhenOneIsFull) {
    system.file_size_limit = kOneChange;
    ASSERT_NO_FATAL_FAILURE(open());  // starts 2.data
    put("x", filled(10, 1));
    put("y", filled(20000, 2));
    ASSERT_TRUE(store->remove("x"));
    put("z", filled(10, 3));
    EXPECT_TRUE(fs::exists(directory / "5.data"));
    for (int restart = 0; restart < 2; ++restart) {
        EXPECT_EQ(get("x").value(), std::nullopt);
        EXPECT_EQ(get("y").value(), filled(20000, 2));
        EXPECT_EQ(get("z").value(), filled(10, 3));
        ASSERT_NO_FATAL_FAILURE(open());
    }
}

TEST_F(ObjectStoreTest, SeveralThreadsCanFindTheFileFull) {
    constexpr int kThreads = 4;
    constexpr int kNames = 10;  // per thread
    system.file_size_limit = kOneChange;
    ASSERT_NO_FATAL_FAILURE(open());
    const auto name = [](int thread, int i) {
        return std::to_string(thread) + "-" + std::to_string(i);
    };
    std::vector<std::future<int>> threads;
    for (int thread = 0; thread < kThreads; ++thread) {
        threads.push_back(std::async(std::launch::async, [&, thread] {
            int saved = 0;
            for (int i = 0; i < kNames; ++i) {
                saved += try_put(name(thread, i), filled(10, thread * kNames + i)).has_value();
            }
            return saved;
        }));
    }
    for (auto& thread : threads) EXPECT_EQ(thread.get(), kNames);
    for (int restart = 0; restart < 2; ++restart) {
        for (int thread = 0; thread < kThreads; ++thread) {
            for (int i = 0; i < kNames; ++i) {
                EXPECT_EQ(get(name(thread, i)).value(), filled(10, thread * kNames + i));
            }
        }
        ASSERT_NO_FATAL_FAILURE(open());
    }
}

TEST_F(ObjectStoreTest, FullFileIsNotScannedAgainEvenIfTheLogIsLost) {
    system.file_size_limit = kOneChange;
    store.reset();
    fs::remove_all(directory);
    fs::create_directory(directory);
    ASSERT_NO_FATAL_FAILURE(open());
    put("x", filled(10, 1));
    put("y", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    put("z", filled(10, 3));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(damage_first_record(1));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_FALSE(has_problem_in(1)) << "1.data was scanned";
    EXPECT_EQ(get("x").value(), filled(10, 1));
    EXPECT_EQ(get("y").value(), filled(10, 2));
    EXPECT_EQ(get("z").value(), filled(10, 3));
}

TEST_F(ObjectStoreTest, ObjectStaysDeletedIfOnlyTheFileWithItsPutIsScanned) {
    put("damaged", filled(10, 1));
    put("x", filled(10, 2));
    crash();
    ASSERT_NO_FATAL_FAILURE(damage_first_record(1));  // so that 1.data is always scanned
    system.file_size_limit = kOneChange;
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_TRUE(store->remove("x"));  // fills 2.data
    put("y", filled(10, 3));
    store.reset();
    ASSERT_NO_FATAL_FAILURE(damage_first_record(2));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(has_problem_in(1));
    EXPECT_FALSE(has_problem_in(2)) << "2.data was scanned";
    EXPECT_EQ(get("x").value(), std::nullopt);
}

TEST_F(ObjectStoreTest, FileWithoutProblemsIsScannedOnlyOnTheNextStart) {
    put("x", filled(10, 1));
    // Loses the location, so that only a scan can find the object.
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), filled(10, 1));
    put("y", filled(10, 2));
    store.reset();
    ASSERT_NO_FATAL_FAILURE(damage_first_record(1));
    for (int start = 0; start < 2; ++start) {
        ASSERT_NO_FATAL_FAILURE(open());
        EXPECT_TRUE(store->problems().empty()) << "1.data was scanned";
        EXPECT_EQ(get("x").value(), filled(10, 1));
        EXPECT_EQ(get("y").value(), filled(10, 2));
    }
}

// The store keeps its own notes next to the object names in RocksDB, under these keys.
TEST_F(ObjectStoreTest, ObjectsNamedLikeInternalKeysAreOrdinary) {
    put("damaged", filled(10, 1));
    put("f1", filled(10, 2));  // "1.data is finished"
    put("l", filled(10, 3));   // the number of the last data file
    crash();
    ASSERT_NO_FATAL_FAILURE(damage_first_record(1));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(has_problem_in(1)) << "1.data was not scanned";
    EXPECT_TRUE(fs::exists(directory / "2.data"));
    EXPECT_EQ(get("f1").value(), filled(10, 2));
    EXPECT_EQ(get("l").value(), filled(10, 3));
    ASSERT_TRUE(store->remove("f1"));
    ASSERT_TRUE(store->remove("l"));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(fs::exists(directory / "3.data"));
    EXPECT_EQ(get("f1").value(), std::nullopt);
    EXPECT_EQ(get("l").value(), std::nullopt);
}

TEST_F(ObjectStoreTest, FileWithProblemsIsReportedOnEveryStart) {
    put("suspect", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(damage_first_record(1));
    ASSERT_NO_FATAL_FAILURE(open());
    put("damaged", filled(777, 2));
    crash();
    // Inside the object, whose location is kept.
    ASSERT_NO_FATAL_FAILURE(flip(directory / "2.data", kAlignment + 400));
    for (int start = 0; start < 3; ++start) {
        SCOPED_TRACE("start " + std::to_string(start));
        ASSERT_NO_FATAL_FAILURE(open());
        EXPECT_TRUE(has_problem_in(1));
        EXPECT_TRUE(has_problem(Problem::Kind::damaged, "damaged"));
        EXPECT_FALSE(get("damaged"));
    }
}

// 1.data holds "a", and is full with "b", whose PUT waits after writing its record.
class WaitingFileTest : public ObjectStoreTest {
protected:
    void SetUp() override {
        system.file_size_limit = kTwoChanges;
        system.create_file = [this](const std::string& in,
                                    const std::string& name) -> Result<std::unique_ptr<File>> {
            auto file = ostore::data::create_file(in, name);
            if (!file || name != "1.data") return file;
            return std::make_unique<TrackedFile>(std::move(*file), fs::path(in) / name,
                                                 root / "flushed", copying, [this] { wait(); });
        };
        ASSERT_NO_FATAL_FAILURE(ObjectStoreTest::SetUp());
        put("a", filled(10, 1));
        hold(true);
        b = std::async(std::launch::async, [this] { return try_put("b", filled(10, 2)); });
        std::unique_lock lock(mutex);
        ASSERT_TRUE(changed.wait_for(lock, std::chrono::seconds(10), [&] { return waiting; }));
    }
    void TearDown() override {
        hold(false);
        if (b.valid()) b.wait();
        ObjectStoreTest::TearDown();
    }

    void hold(bool value) {
        std::lock_guard lock(mutex);
        held = value;
        changed.notify_all();
    }
    void wait() {
        std::unique_lock lock(mutex);
        waiting = held;
        changed.notify_all();
        changed.wait(lock, [&] { return !held; });
    }
    // Lets "b" continue while flushes of these files fail, then restarts without failures.
    void restart_after_failure(const std::string& failing, bool b_is_saved) {
        ASSERT_TRUE(try_put("c", filled(10, 3)));
        faulty->fail_flushes(failing);
        hold(false);
        EXPECT_EQ(b.get().has_value(), b_is_saved);
        store.reset();
        faulty->fail_flushes("");
        ASSERT_NO_FATAL_FAILURE(damage_first_record(1));
        ASSERT_NO_FATAL_FAILURE(open());
        EXPECT_TRUE(has_problem_in(1)) << "1.data was not scanned";
        EXPECT_EQ(get("a").value(), filled(10, 1));
        if (b_is_saved) {
            EXPECT_EQ(get("b").value(), filled(10, 2));
        }
        EXPECT_EQ(get("c").value(), filled(10, 3));
    }

    std::mutex copying, mutex;
    std::condition_variable changed;
    bool held = false, waiting = false;
    std::future<Result<void>> b;
};

TEST_F(WaitingFileTest, ChangesInTheNewFileDoNotWaitForTheOldOne) {
    auto others = std::async(std::launch::async, [this] {
        return try_put("c", filled(10, 3)) && try_put("d", filled(10, 4)) &&
               try_put("e", filled(10, 5));
    });
    const auto status = others.wait_for(std::chrono::seconds(10));
    hold(false);
    EXPECT_EQ(status, std::future_status::ready) << "waited for the change in 1.data";
    EXPECT_TRUE(others.get());
    EXPECT_TRUE(b.get());
    store.reset();
    ASSERT_NO_FATAL_FAILURE(damage_first_record(1));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_FALSE(has_problem_in(1)) << "1.data was scanned";
    int value = 1;
    for (const std::string name : {"a", "b", "c", "d", "e"}) {
        EXPECT_EQ(get(name).value(), filled(10, value++));
    }
}

TEST_F(WaitingFileTest, FileIsScannedIfAChangeInItWasNotSaved) {
    restart_after_failure(".log", false);
}

TEST_F(WaitingFileTest, FileIsScannedIfRocksDBDidNotFinishItsTable) {
    restart_after_failure(".sst", true);
}

enum class Reclaims { never, deleting, copying };

// The file size limit, how space is reclaimed, and whether the newest log is lost too.
class PowerLossTest : public ObjectStoreTest,
                      public testing::WithParamInterface<std::tuple<std::uint64_t, Reclaims, bool>> {
protected:
    // Empties the log that takes new changes. Older ones cannot be lost this way.
    void empty_newest_log() const {
        std::map<std::uint64_t, fs::path> logs;
        for (const auto& entry : fs::directory_iterator(directory / "metadata")) {
            if (entry.path().extension() != ".log") continue;
            logs[std::stoull(entry.path().stem().string())] = entry.path();
        }
        if (!logs.empty()) fs::resize_file(logs.rbegin()->second, 0);
    }
};
INSTANTIATE_TEST_SUITE_P(FileSizeLimits, PowerLossTest,
                         testing::Combine(testing::Values(ostore::data::DataFile::kSizeLimit,
                                                          kOneChange),
                                          testing::Values(Reclaims::never, Reclaims::deleting,
                                                          Reclaims::copying),
                                          testing::Bool()));

// Lose power after every step of two opens, with a PUT, a replacement and a DELETE in each.
TEST_P(PowerLossTest, NothingAcknowledgedIsLostAtAnyStep) {
    const auto [size_limit, how, loses_log] = GetParam();
    const bool reclaims = how != Reclaims::never;
    if (how == Reclaims::copying) used_share = [] { return 0.9; };
    int files_for_copies = 0;
    store.reset();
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
            // First, because another thread may add an object now, with its location last.
            faulty->copy_after_power_loss(live / "metadata", copy.path / "metadata", names);
            for (const auto& entry : fs::directory_iterator(names == Names::all ? live : flushed)) {
                if (entry.path().extension() == ".data") {
                    fs::copy_file(entry.path(), copy.path / entry.path().filename());
                }
            }
            copies.push_back(copy);
        }
    };
    ObjectStore::System system;
    system.env = env.get();
    system.file_size_limit = size_limit;
    system.used_share = [this](const std::string&) -> Result<double> { return used_share(); };
    system.create_file = [&](const std::string& in,
                             const std::string& name) -> Result<std::unique_ptr<File>> {
        files_for_copies += reclaiming;
        auto file = ostore::data::create_file(in, name);
        if (!file) return file;
        {
            std::lock_guard lock(mutex);
            std::ofstream(flushed / name).flush();
        }
        step();
        return std::make_unique<TrackedFile>(std::move(*file), fs::path(in) / name, flushed / name,
                                             mutex, step);
    };

    // The flushed copy keeps the file, because a power failure can undo a deletion.
    system.remove_file = [&](const std::string& in, const std::string& name) -> Result<void> {
        {
            std::lock_guard lock(mutex);
            fs::remove(fs::path(in) / name);
        }
        step();
        return {};
    };

    faulty->on_step = step;
    for (int round = 1; round <= 2; ++round) {
        faulty->stopped = false;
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
            ASSERT_TRUE(bytes ? (*opened)->put(name, *bytes, tag_of(*bytes)) : (*opened)->remove(name));
            acknowledged = history.size() - 1;
        };
        if (reclaims) {
            ASSERT_TRUE(reclaim_here(**opened));  // round 2 forgets that "y" was deleted
        }
        ASSERT_NO_FATAL_FAILURE(change("x", filled(5000, value + 1)));
        ASSERT_NO_FATAL_FAILURE(change("y", filled(10, value + 2)));
        ASSERT_NO_FATAL_FAILURE(change("x", filled(5000, value + 3)));
        ASSERT_NO_FATAL_FAILURE(change("y", std::nullopt));
        if (reclaims) {
            ASSERT_TRUE(reclaim_here(**opened));
        }
        // The first round ends in a crash, so that the second one restores. The second closes.
        faulty->stopped = round == 1;
    }
    faulty->on_step = nullptr;
    if (reclaims) {
        EXPECT_FALSE(fs::exists(live / "1.data"));
    }
    if (how == Reclaims::copying && size_limit != kOneChange) {
        EXPECT_GT(files_for_copies, 0);
    }

    // Each change writes and flushes a data file and a log.
    ASSERT_GE(copies.size(), 2u * 8 * 3);
    for (const auto& copy : copies) {
        SCOPED_TRACE(copy.path.filename().string() + ", with " +
                     std::to_string(copy.acknowledged) + " changes acknowledged");
        directory = copy.path;
        if (loses_log && fs::exists(directory / "metadata")) empty_newest_log();
        ASSERT_NO_FATAL_FAILURE(open());
        Objects found;
        const auto find_objects = [&] {
            found.clear();
            for (const std::string name : {"x", "y"}) {
                const auto object = get(name);
                ASSERT_TRUE(object) << object.error().message;
                if (*object) found[name] = **object;
            }
        };
        ASSERT_NO_FATAL_FAILURE(find_objects());
        // The change in progress may or may not have been saved.
        const auto next = std::min(copy.acknowledged + 1, history.size() - 1);
        EXPECT_TRUE(found == history[copy.acknowledged] || found == history[next]);
        put("new", filled(10, 9));
        ASSERT_NO_FATAL_FAILURE(open());
        EXPECT_EQ(get("new").value(), filled(10, 9));
        if (!reclaims) continue;

        // A later call completes the work, and nothing changes for a client.
        const auto before = found;
        ASSERT_TRUE(store->reclaim());
        // A file with an unfinished change is kept. Otherwise, one file for each object and one
        // for new changes are enough.
        if (store->problems().empty()) {
            EXPECT_LE(data_files().size(), before.size() + 2);
        }
        ASSERT_NO_FATAL_FAILURE(open());
        ASSERT_NO_FATAL_FAILURE(find_objects());
        EXPECT_EQ(found, before);
        EXPECT_EQ(get("new").value(), filled(10, 9));
    }
}


// Stops a thread at one point, so that a test can do something at that moment.
class Gate {
public:
    void close() {
        std::lock_guard lock(mutex_);
        closed_ = true;
        reached_ = false;
    }
    void open() {
        std::lock_guard lock(mutex_);
        closed_ = false;
        changed_.notify_all();
    }
    void pass() {
        std::unique_lock lock(mutex_);
        reached_ = true;
        changed_.notify_all();
        changed_.wait(lock, [&] { return !closed_; });
    }
    [[nodiscard]] bool wait_until_reached() {
        std::unique_lock lock(mutex_);
        return changed_.wait_for(lock, std::chrono::seconds(10), [&] { return reached_; });
    }

private:
    std::mutex mutex_;
    std::condition_variable changed_;
    bool closed_ = false, reached_ = false;
};

// A real file whose reads can wait or fail.
class GatedFile : public File {
public:
    GatedFile(std::unique_ptr<File> file, Gate& gate, const std::atomic<bool>& fails,
              std::function<Result<void>(std::uint64_t offset)> before_write =
                  [](std::uint64_t) { return Result<void>(); },
              std::function<Result<void>()> before_flush = [] { return Result<void>(); })
        : file_(std::move(file)),
          gate_(gate),
          fails_(fails),
          before_write_(std::move(before_write)),
          before_flush_(std::move(before_flush)) {}

    Result<void> write_at(std::uint64_t offset, std::span<const std::byte> bytes) override {
        if (auto allowed = before_write_(offset); !allowed) return allowed;
        return file_->write_at(offset, bytes);
    }
    Result<Bytes> read(std::uint64_t offset, std::size_t size) override {
        if (!reclaiming) gate_.pass();
        if (fails_) return std::unexpected(Error{ErrorCode::io, "simulated failure"});
        return file_->read(offset, size);
    }
    Result<std::uint64_t> size() override { return file_->size(); }
    Result<void> flush() override {
        if (auto allowed = before_flush_(); !allowed) return allowed;
        return file_->flush();
    }

private:
    const std::unique_ptr<File> file_;
    Gate& gate_;
    const std::atomic<bool>& fails_;
    const std::function<Result<void>(std::uint64_t offset)> before_write_;
    const std::function<Result<void>()> before_flush_;
};

// Each start finishes the files from before it, unless they have problems, and makes a new one.
class ReclaimTest : public ObjectStoreTest {
protected:
    using Files = std::vector<std::uint64_t>;

    void SetUp() override {
        system.open_file = [this](const std::string& in,
                                  const std::string& name) -> Result<std::unique_ptr<File>> {
            auto file = ostore::data::open_file(in, name);
            if (!file) return file;
            return std::make_unique<GatedFile>(std::move(*file), reading, reads_fail);
        };
        system.create_file = [this](const std::string& in,
                                    const std::string& name) -> Result<std::unique_ptr<File>> {
            if (reclaiming && !can_create) return std::unexpected(Error{ErrorCode::io, "simulated"});
            auto file = ostore::data::create_file(in, name);
            if (!file) return file;
            const auto before_write = [this](std::uint64_t offset) -> Result<void> {
                // The first write only marks the start of the file.
                if (offset == 0) return {};
                if (!reclaiming) {
                    if (can_put) return {};
                    return std::unexpected(Error{ErrorCode::io, "simulated failure"});
                }
                ++copy_writes;
                if (!can_write) return std::unexpected(Error{ErrorCode::io, "simulated failure"});
                if (const auto act = std::exchange(during_copy, nullptr)) {
                    reclaiming = false;
                    act();
                    reclaiming = true;
                }
                return {};
            };
            const auto before_flush = [this]() -> Result<void> {
                if (!reclaiming || copy_writes == 0) return {};
                if (const auto act = std::exchange(during_copy_flush, nullptr)) act();
                return {};
            };
            return std::make_unique<GatedFile>(std::move(*file), reading, reads_fail, before_write,
                                               before_flush);
        };
        system.after_lookup = [this] { looked_up.pass(); };
        system.remove_file = [this](const std::string& in, const std::string& name) {
            return remove_file(in, name);
        };
        ASSERT_NO_FATAL_FAILURE(ObjectStoreTest::SetUp());
    }
    void TearDown() override {
        reading.open();
        looked_up.open();
        if (getting.valid()) getting.wait();
        ObjectStoreTest::TearDown();
    }

    void remove(const std::string& name) { ASSERT_TRUE(store->remove(name)); }
    void reclaim() {
        const auto result = reclaim_here(*store);
        ASSERT_TRUE(result) << result.error().message;
    }
    // Starts a GET for "x" and returns once it is at the gate.
    void get_until(Gate& gate) {
        gate.close();
        getting = std::async(std::launch::async, [this] { return get("x"); });
        ASSERT_TRUE(gate.wait_until_reached());
    }
    // Saves objects of equal size, `0` to `count - 1`, and starts a new file. Equal sizes make the
    // dead share of the file the share of its objects that are deleted.
    static Bytes object(int i) { return filled(20000, i + 1); }
    void put_and_finish(int first, int count) {
        for (int i = first; i < first + count; ++i) put(std::to_string(i), object(i));
        ASSERT_NO_FATAL_FAILURE(open());
    }
    void remove(int first, int count) {
        for (int i = first; i < first + count; ++i) remove(std::to_string(i));
    }
    void expect_objects(int first, int count) const {
        for (int i = first; i < first + count; ++i) {
            const auto got = get(std::to_string(i));
            ASSERT_TRUE(got) << got.error().message;
            EXPECT_EQ(*got, object(i)) << i;
        }
    }
    // The data files that hold these bytes.
    Files files_with(const Bytes& bytes) const {
        auto files = data_files();
        std::erase_if(files, [&](std::uint64_t number) {
            const auto contents = read_file(directory / (std::to_string(number) + ".data"));
            return std::ranges::search(contents, bytes).empty();
        });
        return files;
    }
    // Reclaims space, then goes back to how things were just before the first copy was flushed.
    // Returns the path of the file with that copy. Leaves the store closed.
    fs::path crash_before_copy_is_flushed() {
        // RocksDB may delete its own files at any time while the store is open.
        store.reset();
        const auto crashed = root / "crashed";
        fs::copy(directory, crashed, fs::copy_options::recursive);
        open();
        fs::path copy;
        during_copy_flush = [&] {
            copy = std::to_string(data_files().back()) + ".data";
            fs::copy_file(directory / copy, crashed / copy);
        };
        reclaim();
        EXPECT_FALSE(copy.empty()) << "nothing was copied";
        store.reset();
        directory = crashed;
        return directory / copy;
    }
    // Whether RocksDB has an entry for the name, also if it was deleted. Closes the store.
    bool is_remembered(const std::string& name) {
        crash();
        const auto metadata = MetadataStore::open(directory / "metadata", false);
        EXPECT_TRUE(metadata);
        return metadata && (*metadata)->get(name).value().has_value();
    }

    Gate reading, looked_up;
    std::atomic<bool> reads_fail = false;
    std::atomic<int> copy_writes = 0;
    bool can_create = true, can_write = true;  // for copies
    std::atomic<bool> can_put = true;
    std::function<void()> during_copy;         // runs once, before a copy is written
    std::function<void()> during_copy_flush;   // runs once, after that and before its flush
    std::function<Result<void>(const std::string&, const std::string&)> remove_file =
        ostore::data::remove_file;
    std::future<Result<std::optional<Bytes>>> getting;
};

// Bytes that differ from their neighbors, so that a shifted range cannot look right.
Bytes counting(std::size_t size) {
    Bytes bytes(size);
    for (std::size_t i = 0; i < size; ++i) bytes[i] = std::byte(i % 251);
    return bytes;
}

TEST_F(ObjectStoreTest, GetReturnsOnlyThePartThatWasAskedFor) {
    const auto bytes = counting(10000);
    put("x", bytes);
    const auto expect_part = [&](Part part, std::uint64_t offset, std::uint64_t size) {
        const auto x = store->get("x", part);
        ASSERT_TRUE(x && *x);
        const auto from = bytes.begin() + static_cast<std::ptrdiff_t>(offset);
        EXPECT_EQ((*x)->bytes, Bytes(from, from + static_cast<std::ptrdiff_t>(size)));
        EXPECT_EQ((*x)->offset, offset);
        EXPECT_EQ((*x)->size, bytes.size());
        EXPECT_EQ((*x)->etag, tag_of(bytes));
    };
    // Every pair of positions around the edges of the 4 KiB blocks and of the object.
    const std::vector<std::uint64_t> edges = {0, 1, 4095, 4096, 4097, 8191, 8192, 8193, 9998, 9999};
    for (const auto first : edges) {
        for (const auto last : edges) {
            SCOPED_TRACE(std::to_string(first) + "-" + std::to_string(last));
            if (first <= last) expect_part(FromTo{first, last}, first, last - first + 1);
        }
        expect_part(FromTo{first}, first, 10000 - first);
        expect_part(FromTo{first, 10000}, first, 10000 - first);
        expect_part(Last{first + 1}, 10000 - (first + 1), first + 1);
    }
    expect_part(Last{10001}, 0, 10000);
    expect_part(Last{std::numeric_limits<std::uint64_t>::max()}, 0, 10000);
}

TEST_F(ObjectStoreTest, PartOutsideTheObjectIsEmpty) {
    put("x", filled(10, 1));
    put("empty", {});
    const auto max = std::numeric_limits<std::uint64_t>::max();
    const auto expect_nothing = [&](const std::string& name, Part part, std::uint64_t size) {
        const auto object = store->get(name, part);
        ASSERT_TRUE(object && *object);
        EXPECT_TRUE((*object)->bytes.empty());
        EXPECT_EQ((*object)->size, size);
    };
    expect_nothing("x", FromTo{10}, 10);
    expect_nothing("x", FromTo{max, max}, 10);
    expect_nothing("x", Last{0}, 10);
    expect_nothing("empty", FromTo{}, 0);
    expect_nothing("empty", FromTo{0, 0}, 0);
    expect_nothing("empty", Last{5}, 0);
    EXPECT_EQ(store->get("unknown", Last{5}).value(), std::nullopt);
}

TEST_F(ObjectStoreTest, OnlyDamageInABlockOfThePartStopsAGet) {
    const auto bytes = counting(12288);
    put("x", bytes);
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), find(bytes) + 5000));  // in the second of 3 blocks
    EXPECT_TRUE(store->get("x", FromTo{0, 4095}));
    EXPECT_TRUE(store->get("x", FromTo{8192}));
    // None of these includes the damaged byte, except the last. They touch its block.
    for (const Part part : {Part(FromTo{4096, 4096}), Part(FromTo{0, 4096}), Part(FromTo{8191}),
                            Part(Last{4097}), Part(FromTo{})}) {
        const auto x = store->get("x", part);
        ASSERT_FALSE(x);
        EXPECT_EQ(x.error().code, ErrorCode::corrupt);
    }
}

TEST_F(ObjectStoreTest, PartIsReturnedOnlyIfTheEtagIsTheExpectedOne) {
    const auto bytes = counting(10);
    put("x", bytes);
    const auto tag = tag_of(bytes);
    const Bytes end(bytes.begin() + 7, bytes.end());
    using ostore::store::Object;
    EXPECT_EQ(store->get("x", Last{3}, tag).value(), (Object{end, tag, 7, 10}));
    for (const std::string other : {"", "other", "tag-"}) {
        EXPECT_EQ(store->get("x", Last{3}, other).value(), (Object{bytes, tag, 0, 10}));
        EXPECT_EQ(store->get("x", FromTo{10}, other).value(), (Object{bytes, tag, 0, 10}));
    }
    EXPECT_EQ(store->get("unknown", Last{3}, tag).value(), std::nullopt);
}

// The GET finds the old version, whose file is then deleted, so it returns the new one. The client
// has a part of the old or of the new version, and must get a part only in the second case.
TEST_F(ReclaimTest, ExpectedEtagIsComparedWithTheVersionThatIsReturned) {
    const auto before = filled(5000, 1);
    const auto after = filled(9000, 2);
    for (const bool client_has_new : {false, true}) {
        SCOPED_TRACE(client_has_new);
        put("x", before);
        ASSERT_NO_FATAL_FAILURE(open());
        const auto expected = tag_of(client_has_new ? after : before);
        looked_up.close();
        auto part = std::async(std::launch::async,
                               [&] { return store->get("x", Last{5}, expected); });
        const bool reached = looked_up.wait_until_reached();
        const auto replaced = try_put("x", after);
        const auto reclaimed = reclaim_here(*store);
        looked_up.open();
        const auto x = part.get();
        ASSERT_TRUE(reached && replaced && reclaimed);
        ASSERT_TRUE(x && *x);
        EXPECT_EQ((*x)->etag, tag_of(after));
        EXPECT_EQ((*x)->bytes, client_has_new ? filled(5, 2) : after);
        EXPECT_EQ((*x)->offset, client_has_new ? 8995U : 0U);
    }
}

// Replaces a 5000-byte object by one of 9000 bytes while a GET of its last 5 bytes is running.
TEST_F(ReclaimTest, PartComesFromOneVersionWhileTheObjectIsReplaced) {
    for (const bool file_is_deleted : {false, true}) {
        SCOPED_TRACE(file_is_deleted);
        put("x", filled(5000, 1));
        ASSERT_NO_FATAL_FAILURE(open());
        looked_up.close();
        auto part = std::async(std::launch::async, [this] { return store->get("x", Last{5}); });
        const bool reached = looked_up.wait_until_reached();
        const auto replaced = try_put("x", filled(9000, 2));
        const auto reclaimed = file_is_deleted ? reclaim_here(*store) : Result<void>();
        looked_up.open();
        const auto x = part.get();
        ASSERT_TRUE(reached && replaced && reclaimed);
        ASSERT_TRUE(x && *x);
        // The old version, unless its file is gone.
        const auto whole = file_is_deleted ? filled(9000, 2) : filled(5000, 1);
        EXPECT_EQ((*x)->bytes, Bytes(5, whole[0]));
        EXPECT_EQ((*x)->offset, whole.size() - 5);
        EXPECT_EQ((*x)->size, whole.size());
        EXPECT_EQ((*x)->etag, tag_of(whole));
    }
}

TEST_F(ReclaimTest, FileWithOnlyDeletedObjectsIsDeleted) {
    put("x", filled(5000, 1));
    put("y", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    put("kept", filled(10, 3));
    remove("x");
    remove("y");
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{2});
    for (int start = 0; start < 2; ++start) {
        EXPECT_EQ(get("x").value(), std::nullopt);
        EXPECT_EQ(get("y").value(), std::nullopt);
        EXPECT_EQ(get("kept").value(), filled(10, 3));
        ASSERT_NO_FATAL_FAILURE(open());
    }
}

TEST_F(ReclaimTest, FileWithOnlyReplacedObjectsIsDeleted) {
    put("x", filled(5000, 1));
    put("y", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    put("x", filled(20, 3));
    put("y", filled(20, 4));
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{2});
    for (int start = 0; start < 2; ++start) {
        EXPECT_EQ(get("x").value(), filled(20, 3));
        EXPECT_EQ(get("y").value(), filled(20, 4));
        ASSERT_NO_FATAL_FAILURE(open());
    }
}

TEST_F(ReclaimTest, FileWithOneLiveObjectStays) {
    put("x", filled(5000, 1));
    put("live", filled(20000, 2));
    put("y", filled(10, 3));
    ASSERT_NO_FATAL_FAILURE(open());
    remove("x");
    remove("y");
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), (Files{1, 2}));
    EXPECT_EQ(get("live").value(), filled(20000, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("live").value(), filled(20000, 2));
}

TEST_F(ReclaimTest, FileThatTakesChangesStays) {
    put("x", filled(10, 1));
    remove("x");
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{1});
    put("y", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), std::nullopt);
    EXPECT_EQ(get("y").value(), filled(10, 2));
}

TEST_F(WaitingFileTest, FileStaysIfAPutInItIsNotSavedYet) {
    ASSERT_TRUE(store->remove("a"));
    ASSERT_TRUE(store->reclaim());
    EXPECT_TRUE(fs::exists(data_file()));
    hold(false);
    ASSERT_TRUE(b.get());
    EXPECT_EQ(get("b").value(), filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_TRUE(store->reclaim());
    EXPECT_EQ(get("a").value(), std::nullopt);
    EXPECT_EQ(get("b").value(), filled(10, 2));
}

TEST_F(ReclaimTest, NumberOfADeletedFileIsNotUsedAgain) {
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    remove("x");
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{3});
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{4});
}

TEST_F(ReclaimTest, GetInProgressKeepsItsFile) {
    put("x", filled(5000, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(get_until(reading));
    remove("x");
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), (Files{1, 2}));
    reading.open();
    EXPECT_EQ(getting.get().value(), filled(5000, 1));
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{2});
}

TEST_F(ReclaimTest, GetFindsNothingIfItsFileIsDeletedAfterTheLookup) {
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(get_until(looked_up));
    remove("x");
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{2});
    looked_up.open();
    const auto x = getting.get();
    ASSERT_TRUE(x) << x.error().message;
    EXPECT_EQ(*x, std::nullopt);
}

TEST_F(ReclaimTest, GetReturnsTheNewVersionIfItsFileIsDeletedAfterTheLookup) {
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(get_until(looked_up));
    put("x", filled(20, 2));
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{2});
    looked_up.open();
    const auto x = getting.get();
    ASSERT_TRUE(x) << x.error().message;
    EXPECT_EQ(*x, filled(20, 2));
}

TEST_F(ReclaimTest, FailedGetDoesNotKeepItsFile) {
    put("x", filled(5000, 1));
    put("y", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    reads_fail = true;
    EXPECT_FALSE(get("y"));
    reads_fail = false;
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), find(filled(5000, 1)) + 100));
    EXPECT_FALSE(get("x"));
    remove("x");
    remove("y");
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{2});
}

TEST_F(ReclaimTest, DeletedNameIsForgottenOnceNoFileCouldBringItBack) {
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    remove("x");
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_TRUE(is_remembered("x")) << "2.data was still taking changes";
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(is_remembered("x"));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), std::nullopt);
}

// The file is scanned on every start.
TEST_F(ReclaimTest, DeletedNameIsRememberedWhileAFileCouldBringItBack) {
    put("damaged", filled(10, 1));
    put("x", filled(10, 2));
    crash();
    ASSERT_NO_FATAL_FAILURE(damage_first_record(1));
    ASSERT_NO_FATAL_FAILURE(open());
    remove("x");
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_TRUE(is_remembered("x"));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), std::nullopt);
}

// The file cannot be read now, but can be after a later start.
TEST_F(ReclaimTest, DeletedNameIsRememberedWhileAFileCannotBeRead) {
    put("x", filled(10, 1));
    crash();
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), 0));
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_TRUE(has_problem_in(1));
    remove("x");
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_TRUE(is_remembered("x"));
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), 0));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_FALSE(has_problem_in(1));
    EXPECT_EQ(get("x").value(), std::nullopt);
}

// Files are deleted after the scan and before any name is forgotten.
TEST_F(ReclaimTest, ObjectPutAgainDuringReclaimIsKept) {
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    remove("x");
    ASSERT_NO_FATAL_FAILURE(open());
    int deleted = 0;
    remove_file = [&](const std::string& in, const std::string& name) {
        if (++deleted == 1) put("x", filled(20, 2));
        return ostore::data::remove_file(in, name);
    };
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(deleted, 2);
    EXPECT_EQ(get("x").value(), filled(20, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), filled(20, 2));
}

// A power failure can undo the deletion of one file and not of another.
TEST_F(ReclaimTest, DeletedFileThatComesBackDoesNotBringBackItsObjects) {
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    fs::copy_file(data_file(), root / "copy");
    remove("x");
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(is_remembered("x"));
    EXPECT_EQ(data_files(), Files{3});
    fs::copy_file(root / "copy", data_file());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), std::nullopt);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(fs::exists(data_file()));
}

TEST_F(ReclaimTest, FailureToDeleteAFileIsReportedAndTriedAgain) {
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    put("y", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    put("kept", filled(10, 3));
    remove("x");
    remove("y");
    remove_file = [](const std::string& in, const std::string& name) -> Result<void> {
        if (name != "1.data") return ostore::data::remove_file(in, name);
        return std::unexpected(Error{ErrorCode::io, "simulated failure"});
    };
    EXPECT_FALSE(store->reclaim());
    EXPECT_EQ(data_files(), (Files{1, 3})) << "one file must not hold up the others";
    EXPECT_EQ(get("x").value(), std::nullopt);
    EXPECT_EQ(get("kept").value(), filled(10, 3));
    remove_file = ostore::data::remove_file;
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), Files{3});
    EXPECT_EQ(get("kept").value(), filled(10, 3));
}

TEST_F(ReclaimTest, FileWithProblemsStays) {
    put("damaged", filled(10, 1));
    put("x", filled(10, 2));
    crash();
    ASSERT_NO_FATAL_FAILURE(damage_first_record(1));
    ASSERT_NO_FATAL_FAILURE(open());
    remove("damaged");
    remove("x");
    for (int start = 0; start < 2; ++start) {
        ASSERT_NO_FATAL_FAILURE(reclaim());
        EXPECT_TRUE(fs::exists(data_file()));
        EXPECT_TRUE(has_problem_in(1));
        ASSERT_NO_FATAL_FAILURE(open());
    }
}

// The first entries are in memory after a start, and the others must be read.
TEST_F(ReclaimTest, NothingIsDeletedIfAnEntryCannotBeRead) {
    put("z", filled(10, 1));
    put("0", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    for (int i = 0; i < 100; ++i) put("m" + std::to_string(i) + std::string(200, 'm'), {});
    remove("0");
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(open());
    faulty->fail_reads = true;
    EXPECT_FALSE(store->reclaim());
    faulty->fail_reads = false;
    EXPECT_TRUE(fs::exists(data_file()));
    EXPECT_EQ(get("z").value(), filled(10, 1));
    EXPECT_TRUE(is_remembered("0"));
}

enum class Passes { deleting, copying, by_itself };

// Each name has one thread that changes it, so its versions have a known order.
class ReclaimWithThreadsTest : public ReclaimTest, public testing::WithParamInterface<Passes> {};
INSTANTIATE_TEST_SUITE_P(Copying, ReclaimWithThreadsTest,
                         testing::Values(Passes::deleting, Passes::copying, Passes::by_itself));

TEST_P(ReclaimWithThreadsTest, EveryGetIsRight) {
    if (GetParam() != Passes::deleting) used_share = [] { return 0.9; };
    if (GetParam() == Passes::by_itself) {
        system.check_interval = std::chrono::milliseconds(1);
        used_share = [] {
            reclaiming = true;  // only the store's own thread asks until the threads are done
            return 0.9;
        };
    }
    constexpr int kNames = 3;
    constexpr int kVersions = 60;
    struct Name {
        std::atomic<int> started = 0, saved = 0;
    };
    std::array<Name, kNames> names;
    const auto is_deleted = [](int version) { return version % 3 == 0; };  // also before the first
    system.file_size_limit = kTwoChanges;
    ASSERT_NO_FATAL_FAILURE(open());

    std::atomic<bool> done = false;
    std::vector<std::future<int>> writers;
    std::vector<std::future<std::string>> others;
    for (int i = 0; i < kNames; ++i) {
        writers.push_back(std::async(std::launch::async, [&, i] {
            int saved = 0;
            auto& name = names[static_cast<std::size_t>(i)];
            for (int version = 1; version <= kVersions; ++version) {
                name.started = version;
                saved += (is_deleted(version) ? store->remove(std::to_string(i))
                                              : try_put(std::to_string(i), filled(5000, version)))
                             .has_value();
                name.saved = version;
            }
            return saved;
        }));
        others.push_back(std::async(std::launch::async, [&, i]() -> std::string {
            auto& name = names[static_cast<std::size_t>(i)];
            while (!done) {
                const int first = name.saved;
                const auto got = get(std::to_string(i));
                const int last = name.started;
                if (!got) return got.error().message;
                bool right = false;
                for (int version = first; version <= last; ++version) {
                    right |= is_deleted(version) ? !*got : *got == filled(5000, version);
                }
                if (!right) return "wrong version of " + std::to_string(i);
            }
            return "";
        }));
    }
    others.push_back(std::async(std::launch::async, [&]() -> std::string {
        while (!done && GetParam() != Passes::by_itself) {
            if (const auto result = reclaim_here(*store); !result) return result.error().message;
        }
        return "";
    }));
    for (auto& writer : writers) EXPECT_EQ(writer.get(), kVersions);
    done = true;
    for (auto& other : others) EXPECT_EQ(other.get(), "");
    if (GetParam() != Passes::deleting) {
        EXPECT_GT(copy_writes, 0);
    }
    if (const auto error = store->reclaim_error()) ADD_FAILURE() << error->message;

    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files().size(), 1u);  // the last change to every name was a DELETE
}


TEST_F(ReclaimTest, LiveObjectsLeaveAMostlyDeadFile) {
    put_and_finish(0, 20);
    remove(0, 14);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(fs::exists(data_file()));
    for (int start = 0; start < 2; ++start) {
        ASSERT_NO_FATAL_FAILURE(expect_objects(14, 6));
        EXPECT_EQ(get("0").value(), std::nullopt);
        ASSERT_NO_FATAL_FAILURE(open());
    }
}

// The metadata has the ETag too, so a copy without it would only be noticed once that is lost.
TEST_F(ReclaimTest, RecordOfACopyHasTheEtag) {
    put_and_finish(0, 20);
    remove(0, 14);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    ASSERT_FALSE(fs::exists(data_file()));
    std::map<std::string, std::string> expected;
    for (int i = 14; i < 20; ++i) {
        const auto name = std::to_string(i);
        expected[name] = store->get(name).value().value().etag;
        ASSERT_FALSE(expected[name].empty());
    }
    const auto numbers = data_files();
    store.reset();
    std::map<std::string, std::string> found;
    for (const auto number : numbers) {
        const auto file = ostore::data::open_file(directory, std::to_string(number) + ".data");
        ASSERT_TRUE(file);
        const auto scanned = ostore::data::scan(**file);
        ASSERT_TRUE(scanned);
        for (const auto& record : scanned->records) {
            if (expected.contains(record.change.name)) {
                found[record.change.name] = record.change.etag;
            }
        }
    }
    EXPECT_EQ(found, expected);
}

TEST_F(ReclaimTest, FileBelowTheLimitIsNotCopied) {
    put_and_finish(0, 20);
    remove(0, 13);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(data_files(), (Files{1, 2}));
    EXPECT_EQ(copy_writes, 0);
    ASSERT_NO_FATAL_FAILURE(expect_objects(13, 7));
}

TEST_F(ReclaimTest, FullDiskLowersTheLimit) {
    used_share = [] { return 0.76; };
    put_and_finish(0, 20);
    remove(0, 6);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_TRUE(fs::exists(data_file()));
    EXPECT_EQ(copy_writes, 0);
    remove(6, 1);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(fs::exists(data_file()));
    ASSERT_NO_FATAL_FAILURE(expect_objects(7, 13));
}

TEST_F(ReclaimTest, DeadestFilesAreCopiedUntilTheDiskHasRoom) {
    put_and_finish(0, 20);
    put_and_finish(20, 20);
    put_and_finish(40, 20);
    remove(0, 8);
    remove(20, 12);
    remove(40, 14);
    used_share = [this] { return fs::exists(directory / "2.data") ? 0.76 : 0.75; };
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_TRUE(fs::exists(directory / "1.data"));
    EXPECT_FALSE(fs::exists(directory / "2.data"));
    EXPECT_FALSE(fs::exists(directory / "3.data"));
    ASSERT_NO_FATAL_FAILURE(expect_objects(8, 12));
    ASSERT_NO_FATAL_FAILURE(expect_objects(32, 8));
    ASSERT_NO_FATAL_FAILURE(expect_objects(54, 6));
}

TEST_F(ReclaimTest, CopiesAreKeptApartFromNewObjects) {
    put_and_finish(0, 20);
    remove(0, 14);
    store.reset();
    system.file_size_limit = 50000;  // two objects, or a little more
    ASSERT_NO_FATAL_FAILURE(open());
    put("before", filled(9000, 101));
    ASSERT_NO_FATAL_FAILURE(reclaim());
    put("after", filled(9000, 102));
    EXPECT_FALSE(fs::exists(data_file()));
    std::set<std::uint64_t> with_copies;
    for (int i = 14; i < 20; ++i) {
        const auto files = files_with(object(i));
        ASSERT_EQ(files.size(), 1u);
        with_copies.insert(files[0]);
    }
    EXPECT_GE(with_copies.size(), 2u);
    for (const auto& bytes : {filled(9000, 101), filled(9000, 102)}) {
        const auto files = files_with(bytes);
        ASSERT_EQ(files.size(), 1u);
        EXPECT_FALSE(with_copies.contains(files[0]));
    }
    ASSERT_NO_FATAL_FAILURE(expect_objects(14, 6));
}

TEST_F(ReclaimTest, CopyCanBeCopiedAgain) {
    put_and_finish(0, 20);
    remove(0, 14);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    const auto first = files_with(object(19));
    ASSERT_EQ(first.size(), 1u);
    EXPECT_NE(first[0], 1u);
    ASSERT_NO_FATAL_FAILURE(open());
    remove(14, 5);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    const auto second = files_with(object(19));
    ASSERT_EQ(second.size(), 1u);
    EXPECT_NE(second, first);
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(expect_objects(19, 1));
}

TEST_F(ReclaimTest, ObjectReplacedDuringItsCopyKeepsTheNewVersion) {
    put_and_finish(0, 20);
    remove(0, 19);
    during_copy = [this] { put("19", filled(30, 200)); };
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(during_copy) << "nothing was copied";
    for (int start = 0; start < 3; ++start) {
        EXPECT_EQ(get("19").value(), filled(30, 200));
        ASSERT_NO_FATAL_FAILURE(open());
        ASSERT_NO_FATAL_FAILURE(reclaim());
    }
}

TEST_F(ReclaimTest, ObjectDeletedDuringItsCopyStaysDeleted) {
    put_and_finish(0, 20);
    remove(0, 19);
    during_copy = [this] { remove("19"); };
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(during_copy) << "nothing was copied";
    for (int start = 0; start < 3; ++start) {
        EXPECT_EQ(get("19").value(), std::nullopt);
        ASSERT_NO_FATAL_FAILURE(open());
        ASSERT_NO_FATAL_FAILURE(reclaim());
    }
}

TEST_F(ReclaimTest, GetInProgressReturnsAnObjectThatMoves) {
    put("x", object(50));
    put_and_finish(0, 19);
    remove(0, 19);
    ASSERT_NO_FATAL_FAILURE(get_until(reading));
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_EQ(files_with(object(50)).size(), 2u) << "x was not copied, or its old file is gone";
    reading.open();
    EXPECT_EQ(getting.get().value(), object(50));
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(fs::exists(data_file()));
    EXPECT_EQ(get("x").value(), object(50));
}

TEST_F(ReclaimTest, GetFindsAnObjectThatMovedAfterTheLookup) {
    put("x", object(50));
    put_and_finish(0, 19);
    remove(0, 19);
    ASSERT_NO_FATAL_FAILURE(get_until(looked_up));
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(fs::exists(data_file()));
    looked_up.open();
    const auto x = getting.get();
    ASSERT_TRUE(x) << x.error().message;
    EXPECT_EQ(*x, object(50));
}

// The copy is in a newer file than the DELETE, and only the newer file is scanned on a restart.
TEST_F(ReclaimTest, DeletedNameIsRememberedWhileACopyCouldBringItBack) {
    put("x", object(50));
    put_and_finish(0, 19);
    remove(0, 19);
    system.file_size_limit = kOneChange;
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(reclaim());
    ASSERT_FALSE(fs::exists(data_file()));
    remove("x");
    put("a", filled(10, 1));  // the file with the DELETE is full, and gets finished
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (fs::exists(directory / "3.data") && std::chrono::steady_clock::now() < deadline) {
        ASSERT_NO_FATAL_FAILURE(reclaim());
    }
    ASSERT_FALSE(fs::exists(directory / "3.data"));
    EXPECT_TRUE(is_remembered("x"));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), std::nullopt);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(is_remembered("x"));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), std::nullopt);
}

// The file with the copy is scanned on every start, because another copy in it is damaged.
TEST_F(ReclaimTest, DeletedNameIsRememberedWhileADamagedFileHasACopy) {
    put_and_finish(0, 20);
    remove(0, 18);
    ASSERT_NO_FATAL_FAILURE(reclaim());
    remove("19");
    const auto with_copies = files_with(object(18));
    ASSERT_EQ(with_copies, files_with(object(19)));
    ASSERT_EQ(with_copies.size(), 1u);
    crash();
    ASSERT_NO_FATAL_FAILURE(damage_first_record(static_cast<int>(with_copies[0])));
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_TRUE(has_problem_in(with_copies[0]));
    (void)reclaim_here(*store);
    EXPECT_TRUE(is_remembered("19"));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("19").value(), std::nullopt);
}

TEST_F(ReclaimTest, InterruptedCopyIsNotReportedAsDamage) {
    put_and_finish(0, 20);
    remove(0, 18);
    const auto copy = crash_before_copy_is_flushed();
    ASSERT_FALSE(HasFailure());
    // Only a part of the copy reached the disk.
    ASSERT_GT(fs::file_size(copy), 2 * kAlignment);
    fs::resize_file(copy, 2 * kAlignment + 100);
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(store->problems().empty());
    ASSERT_NO_FATAL_FAILURE(expect_objects(18, 2));
}

// A restart can read a copy that was never flushed, as long as the power stays on.
TEST_F(ReclaimTest, RestoredObjectThatIsDeletedStaysDeletedWithoutItsOriginal) {
    put("x", object(50));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    system.file_size_limit = kOneChange;
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_EQ(files_with(object(50)), (Files{1, 2}));  // the original and its copy
    remove("x");
    put("a", filled(10, 1));  // the file with the DELETE is full, and gets finished
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (fs::exists(directory / "3.data") && std::chrono::steady_clock::now() < deadline) {
        ASSERT_NO_FATAL_FAILURE(reclaim());
    }
    ASSERT_FALSE(fs::exists(data_file()));
    ASSERT_FALSE(fs::exists(directory / "3.data"));
    ASSERT_EQ(files_with(object(50)), Files{2});  // only the copy could bring it back
    EXPECT_TRUE(is_remembered("x"));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), std::nullopt);
}

TEST_F(ReclaimTest, CopyThatWasNotFlushedIsNotTrustedAfterARestart) {
    put_and_finish(0, 20);
    remove(0, 19);
    const auto copy = crash_before_copy_is_flushed();
    ASSERT_FALSE(HasFailure());
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(expect_objects(19, 1));
    ASSERT_NO_FATAL_FAILURE(reclaim());
    store.reset();
    if (fs::exists(copy)) fs::resize_file(copy, kAlignment);  // the power fails
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(expect_objects(19, 1));
}

TEST_F(ReclaimTest, DamagedObjectIsNeverCopied) {
    put_and_finish(0, 20);
    remove(0, 18);
    ASSERT_NO_FATAL_FAILURE(flip(data_file(), find(object(18)) + 100));
    EXPECT_FALSE(reclaim_here(*store));
    for (int start = 0; start < 2; ++start) {
        EXPECT_TRUE(fs::exists(data_file()));
        EXPECT_FALSE(get("18"));
        ASSERT_NO_FATAL_FAILURE(expect_objects(19, 1));
        ASSERT_NO_FATAL_FAILURE(open());
    }
}

TEST_F(ReclaimTest, FailureToWriteACopyIsReportedAndTriedAgain) {
    put_and_finish(0, 20);
    remove(0, 14);
    for (bool* const works : {&can_create, &can_write}) {
        *works = false;
        EXPECT_FALSE(reclaim_here(*store));
        *works = true;
        EXPECT_TRUE(fs::exists(data_file()));
        ASSERT_NO_FATAL_FAILURE(expect_objects(14, 6));
        put("new", filled(10, 1));
        EXPECT_EQ(get("new").value(), filled(10, 1));
    }
    ASSERT_NO_FATAL_FAILURE(reclaim());
    EXPECT_FALSE(fs::exists(data_file()));
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(expect_objects(14, 6));
}

// The store reclaims space by itself, in its own thread.
class ReclaimByItselfTest : public ReclaimTest {
protected:
    using Clock = std::chrono::steady_clock;
    static constexpr auto kShort = std::chrono::milliseconds(1);

    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(ReclaimTest::SetUp());
        system.used_share = [this](const std::string&) -> Result<double> {
            reclaiming = true;  // only the store's own thread asks in these tests
            ++checks;
            if (!can_check) return std::unexpected(Error{ErrorCode::io, "simulated failure"});
            return share.load();
        };
    }
    void open_with(std::chrono::milliseconds interval) {
        system.check_interval = interval;
        open();
    }
    static bool wait_until(const std::function<bool()>& is_done) {
        const auto deadline = Clock::now() + std::chrono::seconds(10);
        while (!is_done() && Clock::now() < deadline) std::this_thread::sleep_for(kShort);
        return is_done();
    }
    bool wait_for_checks(int count) {
        return wait_until([&, target = checks + count] { return checks >= target; });
    }
    bool wait_until_deleted(const std::string& file) {
        return wait_until([&] { return !fs::exists(directory / file); });
    }

    std::atomic<double> share = 0.5;
    std::atomic<bool> can_check = true;
    std::atomic<int> checks = 0;
};

TEST_F(ReclaimByItselfTest, NothingIsReclaimedWhileTheDiskHasRoom) {
    put("x", filled(10, 1));
    share = 0.75;
    ASSERT_NO_FATAL_FAILURE(open_with(kShort));
    remove("x");
    ASSERT_TRUE(wait_for_checks(5));
    EXPECT_EQ(data_files(), (Files{1, 2}));
}

TEST_F(ReclaimByItselfTest, SpaceIsReclaimedOnceTheDiskIsFullEnough) {
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open_with(kShort));
    put("kept", filled(10, 2));
    remove("x");
    share = 0.76;
    EXPECT_TRUE(wait_until_deleted("1.data"));
    EXPECT_EQ(get("x").value(), std::nullopt);
    EXPECT_EQ(get("kept").value(), filled(10, 2));
    EXPECT_FALSE(store->reclaim_error());
}

TEST_F(ReclaimByItselfTest, NothingMoreIsReclaimedOnceTheDiskHasRoomAgain) {
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    put("y", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open_with(kShort));
    remove_file = [this](const std::string& in, const std::string& name) {
        share = 0.75;
        return ostore::data::remove_file(in, name);
    };
    remove("x");
    share = 0.76;
    ASSERT_TRUE(wait_until_deleted("1.data"));
    remove("y");
    ASSERT_TRUE(wait_for_checks(5));
    EXPECT_EQ(data_files(), (Files{2, 3}));
    share = 0.76;
    EXPECT_TRUE(wait_until_deleted("2.data"));
}

// How long a pass takes at least, the time between checks, and whether the pass fails.
class PauseTest : public ReclaimByItselfTest,
                  public testing::WithParamInterface<std::tuple<int, int, bool>> {};
INSTANTIATE_TEST_SUITE_P(Passes, PauseTest,
                         testing::Values(std::tuple(50, 1, false), std::tuple(50, 1, true),
                                         std::tuple(0, 300, false)));

TEST_P(PauseTest, NextPassWaits) {
    const std::chrono::milliseconds takes(std::get<0>(GetParam()));
    const std::chrono::milliseconds interval(std::get<1>(GetParam()));
    const bool fails = std::get<2>(GetParam());
    put("x", filled(10, 1));
    ASSERT_NO_FATAL_FAILURE(open());
    put("y", filled(10, 2));
    ASSERT_NO_FATAL_FAILURE(open());
    std::mutex mutex;
    std::vector<Clock::time_point> starts, ends;  // of deletions, one in each pass
    remove_file = [&](const std::string& in, const std::string& name) -> Result<void> {
        // The first pass also finds that 3.data is dead, because it only has the DELETE of "x".
        if (name != "1.data" && name != "2.data") return ostore::data::remove_file(in, name);
        const auto start = Clock::now();
        if (name == "1.data" && !fails) {
            // The scan of this pass is over, so only the next one can find that 2.data is dead.
            EXPECT_TRUE(store->remove("y"));
        }
        std::this_thread::sleep_for(takes);
        auto removed = fails ? std::unexpected(Error{ErrorCode::io, "simulated failure"})
                             : ostore::data::remove_file(in, name);
        std::lock_guard lock(mutex);
        starts.push_back(start);
        ends.push_back(Clock::now());
        return removed;
    };
    remove("x");
    ASSERT_NO_FATAL_FAILURE(open_with(interval));
    share = 0.9;
    EXPECT_TRUE(wait_until([&] {
        std::lock_guard lock(mutex);
        return ends.size() >= 2;
    }));
    store.reset();
    ASSERT_GE(ends.size(), 2u);
    EXPECT_GE(starts[1] - ends[0], std::max(10 * takes, interval));
}

TEST_F(ReclaimByItselfTest, StoreWorksWhileTheDiskCannotBeChecked) {
    put("x", filled(10, 1));
    can_check = false;
    share = 0.9;
    ASSERT_NO_FATAL_FAILURE(open_with(kShort));
    remove("x");
    ASSERT_TRUE(wait_for_checks(5));
    EXPECT_EQ(data_files(), (Files{1, 2}));
    EXPECT_TRUE(store->reclaim_error());
    put("y", filled(10, 2));
    EXPECT_EQ(get("y").value(), filled(10, 2));
    can_check = true;
    EXPECT_TRUE(wait_until_deleted("1.data"));
    EXPECT_TRUE(wait_until([&] { return !store->reclaim_error(); }));
}

TEST_F(ReclaimByItselfTest, FailedPassIsReportedAndTriedAgain) {
    put("x", filled(10, 1));
    std::atomic<bool> can_remove = false;
    remove_file = [&](const std::string& in, const std::string& name) -> Result<void> {
        if (can_remove) return ostore::data::remove_file(in, name);
        return std::unexpected(Error{ErrorCode::io, "simulated failure"});
    };
    ASSERT_NO_FATAL_FAILURE(open_with(kShort));
    remove("x");
    share = 0.9;
    ASSERT_TRUE(wait_until([&] { return store->reclaim_error().has_value(); }));
    EXPECT_EQ(store->reclaim_error()->message, "simulated failure");
    put("y", filled(10, 2));
    put("z", filled(10, 3));
    remove("z");
    EXPECT_EQ(get("y").value(), filled(10, 2));
    EXPECT_EQ(get("z").value(), std::nullopt);
    can_remove = true;
    EXPECT_TRUE(wait_until_deleted("1.data"));
    EXPECT_TRUE(wait_until([&] { return !store->reclaim_error(); }));
    store.reset();
}

TEST_F(ReclaimByItselfTest, ClosingDoesNotWaitForTheNextCheck) {
    ASSERT_NO_FATAL_FAILURE(open_with(std::chrono::seconds(30)));
    const auto start = Clock::now();
    store.reset();
    EXPECT_LT(Clock::now() - start, std::chrono::seconds(15));
}

TEST_F(ReclaimByItselfTest, ClosingStopsAPassAfterTheCurrentObject) {
    put_and_finish(0, 20);
    remove(0, 14);
    std::atomic<bool> copying = false, closing = false;
    during_copy = [&] {
        copying = true;
        EXPECT_TRUE(wait_until([&] { return closing.load(); }));
        std::this_thread::sleep_for(std::chrono::milliseconds(200));  // until it really closes
    };
    share = 0.9;
    ASSERT_NO_FATAL_FAILURE(open_with(kShort));
    ASSERT_TRUE(wait_until([&] { return copying.load(); }));
    closing = true;
    store.reset();
    EXPECT_TRUE(fs::exists(data_file())) << "it still has live objects";
    Files with_copies;
    for (int i = 14; i < 20; ++i) {
        const auto files = files_with(object(i));
        if (files.size() == 2) with_copies.push_back(files[1]);
    }
    ASSERT_EQ(with_copies.size(), 1u);
    {
        // The file for copies can be finished only after the pass has stopped using it.
        const auto metadata = MetadataStore::open(directory / "metadata", false);
        ASSERT_TRUE(metadata);
        EXPECT_TRUE((*metadata)->is_finished(with_copies[0]).value());
    }

    share = 0.5;
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(store->problems().empty());
    ASSERT_NO_FATAL_FAILURE(expect_objects(14, 6));
    share = 0.9;
    EXPECT_TRUE(wait_until_deleted("1.data"));
    ASSERT_NO_FATAL_FAILURE(expect_objects(14, 6));
}

// Both files are damaged so that only a scan would notice.
TEST_F(ReclaimTest, NothingIsScannedAfterClosingNormally) {
    for (const bool crashes : {true, false}) {
        SCOPED_TRACE(crashes ? "after a crash" : "after closing");
        ASSERT_NO_FATAL_FAILURE(put_and_finish(0, 20));
        remove(0, 18);
        ASSERT_NO_FATAL_FAILURE(reclaim());
        const auto with_copies = files_with(object(18));
        ASSERT_EQ(with_copies.size(), 1u);
        put("new", object(50));
        const auto current = files_with(object(50));
        ASSERT_EQ(current.size(), 1u);
        ASSERT_NE(current, with_copies);
        if (crashes) crash();
        store.reset();
        for (const auto file : {with_copies[0], current[0]}) {
            ASSERT_NO_FATAL_FAILURE(damage_first_record(static_cast<int>(file)));
        }
        ASSERT_NO_FATAL_FAILURE(open());
        EXPECT_EQ(has_problem_in(with_copies[0]), crashes);
        EXPECT_EQ(has_problem_in(current[0]), crashes);
        ASSERT_NO_FATAL_FAILURE(expect_objects(18, 2));
        EXPECT_EQ(get("new").value(), object(50));
        // Start again without the damaged files.
        store.reset();
        fs::remove_all(directory);
        fs::create_directory(directory);
        ASSERT_NO_FATAL_FAILURE(open());
    }
}

TEST_F(ReclaimTest, FileWithAFailedChangeIsScannedAfterClosingNormally) {
    put("x", filled(10, 1));
    can_put = false;
    EXPECT_FALSE(try_put("y", filled(10, 2)));
    can_put = true;
    store.reset();
    ASSERT_NO_FATAL_FAILURE(damage_first_record(1));
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(has_problem_in(1)) << "1.data was not scanned";
    EXPECT_EQ(get("x").value(), filled(10, 1));
}

// The program stops after it has written a second version of "x", but before that is flushed or
// acknowledged. A restart can read such bytes as long as the power stays on.
class UnflushedPutTest : public ReclaimTest {
protected:
    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(ReclaimTest::SetUp());
        put("x", filled(5000, 1));
        store.reset();
        const auto crashed = root / "crashed";
        fs::copy(directory, crashed, fs::copy_options::recursive);
        ASSERT_NO_FATAL_FAILURE(open());
        put("x", filled(5000, 2));
        store.reset();
        fs::copy_file(directory / "2.data", crashed / "2.data");
        directory = crashed;

        system.open_file = [this](const std::string& in,
                                  const std::string& name) -> Result<std::unique_ptr<File>> {
            auto file = ostore::data::open_file(in, name);
            if (!file) return file;
            const auto before_flush = [this, name]() -> Result<void> {
                if (name == "2.data" && !can_flush) {
                    return std::unexpected(Error{ErrorCode::io, "simulated failure"});
                }
                flushed.insert(name);
                return {};
            };
            return std::make_unique<GatedFile>(
                std::move(*file), reading, reads_fail,
                [](std::uint64_t) { return Result<void>(); }, before_flush);
        };
    }
    void lose_power() {
        store.reset();
        if (!flushed.contains("2.data")) fs::resize_file(directory / "2.data", kAlignment);
    }

    bool can_flush = true;          // the file with the second version
    std::set<std::string> flushed;  // files flushed since the program stopped
};

TEST_F(UnflushedPutTest, RestoredObjectSurvivesPowerLoss) {
    ASSERT_NO_FATAL_FAILURE(open());
    const auto before = get("x");
    ASSERT_TRUE(before) << before.error().message;
    EXPECT_TRUE(*before == filled(5000, 1) || *before == filled(5000, 2));
    lose_power();
    ASSERT_NO_FATAL_FAILURE(open());
    const auto after = get("x");
    ASSERT_TRUE(after) << after.error().message;
    EXPECT_EQ(*after, *before);
}

TEST_F(UnflushedPutTest, NothingIsRestoredFromAFileThatCannotBeFlushed) {
    can_flush = false;
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_FALSE(has_problem_in(1));
    EXPECT_TRUE(has_problem_in(2));
    EXPECT_EQ(get("x").value(), filled(5000, 1));
    lose_power();
    can_flush = true;
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), filled(5000, 1));
}

// Every data file is on its own simulated disk. The disks outlive the store, as the memory of the
// machine does when only the program stops.
class RestoreTest : public ObjectStoreTest {
protected:
    void SetUp() override {
        system.create_file = [this](const std::string& in,
                                    const std::string& name) -> Result<std::unique_ptr<File>> {
            // The store finds its files by listing the directory.
            if (auto made = ostore::data::create_file(in, name); !made) return made;
            auto& disk = disks[name] = std::make_unique<SimulatedDisk>();
            return std::make_unique<FileWithSteps>(*disk, *this);
        };
        system.open_file = [this](const std::string&,
                                  const std::string& name) -> Result<std::unique_ptr<File>> {
            return std::make_unique<SimulatedFile>(*disks.at(name));
        };
        ASSERT_NO_FATAL_FAILURE(ObjectStoreTest::SetUp());
    }

    enum class Fault { io_error, power_loss };

    // Starts again with an empty store.
    void start_over() {
        store.reset();
        disks.clear();
        directory = root / ("store" + std::to_string(++stores));
        fs::create_directory(directory);
        open();
    }
    // An acknowledged version, then one whose flush failed. The program stops after that.
    void put_with_failed_flush() {
        put("x", first);
        auto& disk = *disks.at("1.data");
        disk.fail_flush(disk.flushes_started() + 1);
        ASSERT_FALSE(try_put("x", second));
        store.reset();
    }
    // An acknowledged object whose location is lost. The program stops after that.
    void put_and_lose_location() {
        put("x", first);
        empty_log();
    }
    // Opens the store, with a fault at this step of writing new files. Returns whether it opened.
    bool open_with_fault(Fault kind, int step) {
        fault = kind;
        steps_left = step;
        auto opened = ObjectStore::open(directory, system);
        const bool succeeded = opened.has_value();
        if (succeeded) opened->reset();
        reached = steps_left < 0;
        steps_left = kNoFault;
        return succeeded;
    }
    void lose_power() {
        store.reset();
        faulty->stopped = false;
        for (auto& [name, disk] : disks) disk = std::make_unique<SimulatedDisk>(disk->durable());
    }
    // Whether RocksDB points to bytes of "x" that a power failure would leave, or to nothing.
    // The store must be closed.
    bool points_to_durable_bytes() {
        const auto metadata = MetadataStore::open(directory / "metadata", false);
        if (!metadata) return false;
        const auto entry = (*metadata)->get("x").value();
        if (!entry || !entry->location) return true;
        const auto [file, range, etag] = *entry->location;
        const auto bytes = disks.at(std::to_string(file) + ".data")->durable();
        if (range.offset + range.size > bytes.size()) return false;
        const auto at = bytes.begin() + static_cast<std::ptrdiff_t>(range.offset);
        const Bytes object(at, at + static_cast<std::ptrdiff_t>(range.size));
        return object == first || object == second;
    }

    const Bytes first = filled(5000, 1), second = filled(5000, 2);
    std::map<std::string, std::unique_ptr<SimulatedDisk>> disks;
    bool reached = false;  // whether the last fault happened

private:
    // Before each write and flush, and after each flush, is a step at which a fault can happen.
    class FileWithSteps : public SimulatedFile {
    public:
        FileWithSteps(SimulatedDisk& disk, RestoreTest& test) : SimulatedFile(disk), test_(test) {}
        Result<void> write_at(std::uint64_t offset, std::span<const std::byte> bytes) override {
            if (auto ready = test_.step(); !ready) return ready;
            return SimulatedFile::write_at(offset, bytes);
        }
        Result<void> flush() override {
            if (auto ready = test_.step(); !ready) return ready;
            if (auto flushed = SimulatedFile::flush(); !flushed) return flushed;
            // The bytes are safe, but the program may never learn it.
            return test_.step();
        }

    private:
        RestoreTest& test_;
    };

    static constexpr int kNoFault = std::numeric_limits<int>::max();

    Result<void> step() {
        if (steps_left == kNoFault) return {};
        if (steps_left < 0 && fault == Fault::io_error) return {};  // it happens only once
        if (steps_left >= 0 && --steps_left >= 0) return {};
        if (fault == Fault::power_loss) faulty->stopped = true;
        return std::unexpected(Error{ErrorCode::io, "simulated failure"});
    }

    Fault fault = Fault::io_error;
    int steps_left = kNoFault;
    int stores = 0;
};

TEST_F(RestoreTest, ObjectWhoseFlushFailedSurvivesPowerLossOnceItIsReturned) {
    ASSERT_NO_FATAL_FAILURE(put_with_failed_flush());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), second);
    lose_power();
    ASSERT_NO_FATAL_FAILURE(open());
    const auto after = get("x");
    ASSERT_TRUE(after) << after.error().message;
    EXPECT_EQ(*after, second);
}

TEST_F(RestoreTest, ObjectWithALostLocationIsCopiedAndItsOriginalStays) {
    ASSERT_NO_FATAL_FAILURE(put_and_lose_location());
    const auto original = disks.at("1.data")->durable();
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("x").value(), first);
    store.reset();
    EXPECT_EQ(disks.at("1.data")->durable(), original);
    const auto copies = std::ranges::count_if(disks, [&](const auto& disk) {
        const auto bytes = disk.second->durable();
        return disk.first != "1.data" && !std::ranges::search(bytes, first).empty();
    });
    EXPECT_EQ(copies, 1);
}

TEST_F(RestoreTest, PowerLossAtAnyStepOfACopyLosesNothingAcknowledged) {
    for (const bool failed_flush : {false, true}) {
        reached = true;
        for (int step = 0; reached; ++step) {
            SCOPED_TRACE((failed_flush ? "failed flush, step " : "lost location, step ") +
                         std::to_string(step));
            ASSERT_LT(step, 100);
            ASSERT_NO_FATAL_FAILURE(start_over());
            if (failed_flush) {
                ASSERT_NO_FATAL_FAILURE(put_with_failed_flush());
            } else {
                ASSERT_NO_FATAL_FAILURE(put_and_lose_location());
            }
            open_with_fault(Fault::power_loss, step);
            lose_power();
            ASSERT_NO_FATAL_FAILURE(open());
            const auto got = get("x");
            ASSERT_TRUE(got) << got.error().message;
            // The second version was never acknowledged, so either is right.
            EXPECT_TRUE(*got == first || (failed_flush && *got == second));
        }
    }
}

TEST_F(RestoreTest, FailedCopyStopsTheStoreFromOpeningUntilTheDiskWorks) {
    reached = true;
    for (int step = 0; reached; ++step) {
        SCOPED_TRACE("step " + std::to_string(step));
        ASSERT_LT(step, 100);
        ASSERT_NO_FATAL_FAILURE(start_over());
        ASSERT_NO_FATAL_FAILURE(put_with_failed_flush());
        const bool opened = open_with_fault(Fault::io_error, step);
        EXPECT_EQ(opened, !reached);
        EXPECT_TRUE(points_to_durable_bytes());
        ASSERT_NO_FATAL_FAILURE(open());
        EXPECT_EQ(get("x").value(), second);
        lose_power();
        ASSERT_NO_FATAL_FAILURE(open());
        const auto after = get("x");
        ASSERT_TRUE(after) << after.error().message;
        EXPECT_EQ(*after, second);
    }
}

TEST_F(RestoreTest, NothingIsCopiedWithoutNeed) {
    put("deleted", first);
    put("kept", second);
    const auto size = fs::file_size(log());
    ASSERT_TRUE(store->remove("deleted"));
    crash();
    ASSERT_GT(fs::file_size(log()), size);
    fs::resize_file(log(), size);
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("deleted").value(), std::nullopt);
    EXPECT_EQ(get("kept").value(), second);
    EXPECT_EQ(data_files().size(), 2U);  // the old file, and the one for new changes
}

using NameList = std::vector<std::string>;

class RemoveAllTest : public ObjectStoreTest {
protected:
    void put_all(const NameList& names) {
        int value = 1;
        for (const auto& name : names) ASSERT_NO_FATAL_FAILURE(put(name, object(value++)));
    }
    // More than one block, so that a mixed or half object would be noticed.
    static Bytes object(int value) { return filled(5000, value); }
    bool is_gone(const std::string& name) const { return get(name).value() == std::nullopt; }
};

TEST_F(RemoveAllTest, DeletedObjectsStayDeletedAndOthersStay) {
    ASSERT_NO_FATAL_FAILURE(put_all({"a", "b", "c", "other"}));
    ASSERT_TRUE(store->remove_all(NameList{"a", "b", "c"}));
    const auto check = [&] {
        for (const std::string name : {"a", "b", "c"}) EXPECT_TRUE(is_gone(name)) << name;
        EXPECT_EQ(get("other").value(), object(4));
    };
    check();
    crash();
    const auto original = directory;
    for (const bool lose_log : {false, true}) {
        SCOPED_TRACE(lose_log ? "log lost" : "log kept");
        directory = root / (lose_log ? "lost" : "kept");
        fs::copy(original, directory, fs::copy_options::recursive);
        if (lose_log) {
            ASSERT_FALSE(log().empty());
            fs::resize_file(log(), 0);
        }
        ASSERT_NO_FATAL_FAILURE(open());
        check();
        EXPECT_TRUE(store->problems().empty());
    }
}

TEST_F(RemoveAllTest, MissingAndRepeatedNamesCountAsDeleted) {
    ASSERT_NO_FATAL_FAILURE(put_all({"a"}));
    const NameList names = {"a", "missing", "a", "missing"};
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_TRUE(store->remove_all(names));
        EXPECT_TRUE(is_gone("a"));
        EXPECT_TRUE(is_gone("missing"));
    }
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_TRUE(is_gone("a"));
}

TEST_F(RemoveAllTest, NothingIsDeletedIfANameIsNotAllowed) {
    ASSERT_NO_FATAL_FAILURE(put_all({"a"}));
    for (const std::string& name : {std::string(), std::string(65536, 'n')}) {
        const auto removed = store->remove_all(NameList{"a", name});
        ASSERT_FALSE(removed);
        EXPECT_EQ(removed.error().code, ErrorCode::invalid);
        EXPECT_EQ(get("a").value(), object(1));
    }
    EXPECT_TRUE(store->remove_all(NameList{"a"}));
}

TEST_F(RemoveAllTest, PutAfterwardsSurvivesARestore) {
    ASSERT_NO_FATAL_FAILURE(put_all({"a", "b"}));
    ASSERT_TRUE(store->remove_all(NameList{"b", "a"}));
    put("a", object(7));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(open());
    EXPECT_EQ(get("a").value(), object(7));
    EXPECT_TRUE(is_gone("b"));
}

TEST_F(RemoveAllTest, ListContinuesInANewFileWhenOneIsFull) {
    system.file_size_limit = kOneChange;
    ASSERT_NO_FATAL_FAILURE(open());
    ASSERT_NO_FATAL_FAILURE(put_all({"a", "b", "c", "other"}));
    const auto full = data_files().back();
    ASSERT_TRUE(store->remove_all(NameList{"a", "b", "c"}));
    EXPECT_GT(data_files().back(), full);
    put("a", object(9));
    for (int restart = 0; restart < 2; ++restart) {
        EXPECT_EQ(get("a").value(), object(9));
        EXPECT_TRUE(is_gone("b"));
        EXPECT_TRUE(is_gone("c"));
        EXPECT_EQ(get("other").value(), object(4));
        ASSERT_NO_FATAL_FAILURE(empty_log());
        ASSERT_NO_FATAL_FAILURE(open());
    }
}

// If calls wait for each other forever, this stops the test program.
TEST_F(RemoveAllTest, CallsWithTheSameNamesDoNotWaitForEachOtherForever) {
    constexpr int kRounds = 50;
    const NameList names = {"a", "b", "c", "d", "e"};
    const NameList reversed(names.rbegin(), names.rend());
    std::vector<std::future<bool>> threads;
    for (const auto& list : {names, reversed, names, reversed}) {
        threads.push_back(std::async(std::launch::async, [this, list] {
            bool right = true;
            for (int i = 0; i < kRounds; ++i) right &= store->remove_all(list).has_value();
            return right;
        }));
    }
    for (int thread = 1; thread <= 2; ++thread) {
        threads.push_back(std::async(std::launch::async, [this, names, thread] {
            bool right = true;
            for (int i = 0; i < kRounds; ++i) {
                right &= try_put(names[static_cast<std::size_t>(i) % names.size()],
                                 object(thread)).has_value();
            }
            return right;
        }));
    }
    for (auto& thread : threads) {
        if (thread.wait_for(std::chrono::seconds(60)) != std::future_status::ready) {
            std::cerr << "the calls wait for each other\n";
            std::abort();
        }
        EXPECT_TRUE(thread.get());
    }
    // Every name has the same winner after a restore.
    std::vector<std::optional<Bytes>> winners;
    for (const auto& name : names) winners.push_back(get(name).value());
    ASSERT_NO_FATAL_FAILURE(empty_log());
    ASSERT_NO_FATAL_FAILURE(open());
    for (std::size_t i = 0; i < names.size(); ++i) EXPECT_EQ(get(names[i]).value(), winners[i]);
}

// Cuts the data file inside the records of the list, as if the program had stopped while writing.
TEST_F(RemoveAllTest, ListThatWasPartlyWrittenLeavesObjectsWholeOrGone) {
    const NameList names = {"a", "b", "c"};
    ASSERT_NO_FATAL_FAILURE(put_all(names));
    const auto before = fs::file_size(data_file());
    ASSERT_TRUE(store->remove_all(names));
    ASSERT_NO_FATAL_FAILURE(empty_log());
    const auto original = directory;
    const auto after = fs::file_size(data_file());
    ASSERT_GT(after, before);
    for (auto size = before; size <= after; size += 1000) {
        SCOPED_TRACE("data file cut to " + std::to_string(size) + " bytes");
        directory = root / ("cut-" + std::to_string(size));
        fs::copy(original, directory, fs::copy_options::recursive);
        fs::resize_file(data_file(), size);
        ASSERT_NO_FATAL_FAILURE(open());
        for (int i = 0; i < 3; ++i) {
            const auto found = get(names[static_cast<std::size_t>(i)]);
            ASSERT_TRUE(found) << found.error().message;
            EXPECT_TRUE(!*found || **found == object(i + 1));
        }
        ASSERT_TRUE(store->remove_all(names));
        for (const auto& name : names) EXPECT_TRUE(is_gone(name)) << name;
    }
}

// The parameter says whether RocksDB's newest log is lost too.
class RemoveAllPowerLossTest : public RemoveAllTest, public testing::WithParamInterface<bool> {};
INSTANTIATE_TEST_SUITE_P(LosesLog, RemoveAllPowerLossTest, testing::Bool());

TEST_P(RemoveAllPowerLossTest, ObjectsAreWholeOrGoneAtEveryStepAndASecondTryWorks) {
    const NameList names = {"a", "b", "c"};
    store.reset();
    const auto live = root / "live";
    const auto flushed = root / "flushed";
    fs::create_directory(live);
    fs::create_directory(flushed);
    struct Copy {
        fs::path path;
        bool acknowledged;
    };
    std::mutex mutex;
    std::vector<Copy> copies;
    std::atomic<bool> copying = false, acknowledged = false;
    // One copy has only what was flushed, and the other everything that was written.
    const std::function<void()> step = [&] {
        if (!copying) return;
        std::lock_guard lock(mutex);
        for (const auto kept : {Names::flushed, Names::all}) {
            const Copy copy{root / ("after-" + std::to_string(copies.size())), acknowledged};
            fs::create_directory(copy.path);
            faulty->copy_after_power_loss(live / "metadata", copy.path / "metadata", kept);
            for (const auto& entry : fs::directory_iterator(kept == Names::all ? live : flushed)) {
                if (entry.path().extension() == ".data") {
                    fs::copy_file(entry.path(), copy.path / entry.path().filename());
                }
            }
            copies.push_back(copy);
        }
    };
    auto tracked = system;
    tracked.create_file = [&](const std::string& in,
                              const std::string& name) -> Result<std::unique_ptr<File>> {
        auto file = ostore::data::create_file(in, name);
        if (!file) return file;
        return std::make_unique<TrackedFile>(std::move(*file), fs::path(in) / name, flushed / name,
                                             mutex, step);
    };
    faulty->on_step = step;
    {
        const auto opened = ObjectStore::open(live, tracked);
        ASSERT_TRUE(opened) << opened.error().message;
        for (int i = 0; i < 3; ++i) {
            const auto bytes = object(i + 1);
            ASSERT_TRUE((*opened)->put(names[static_cast<std::size_t>(i)], bytes, tag_of(bytes)));
        }
        copying = true;
        ASSERT_TRUE((*opened)->remove_all(names));
        acknowledged = true;
        step();
        copying = false;
        faulty->stopped = true;
    }
    faulty->stopped = false;
    faulty->on_step = nullptr;

    // The write and the flush of the data file, the flush of the log, and the end.
    ASSERT_GE(copies.size(), 2u * 4);
    for (const auto& copy : copies) {
        SCOPED_TRACE(copy.path.filename().string() + (copy.acknowledged ? ", acknowledged" : ""));
        directory = copy.path;
        if (GetParam() && !log().empty()) fs::resize_file(log(), 0);
        ASSERT_NO_FATAL_FAILURE(open());
        for (int i = 0; i < 3; ++i) {
            const auto found = get(names[static_cast<std::size_t>(i)]);
            ASSERT_TRUE(found) << found.error().message;
            if (copy.acknowledged) {
                EXPECT_FALSE(*found);
            }
            EXPECT_TRUE(!*found || **found == object(i + 1));
        }
        ASSERT_TRUE(store->remove_all(names));
        ASSERT_NO_FATAL_FAILURE(open());
        for (const auto& name : names) EXPECT_TRUE(is_gone(name)) << name;
    }
}

// The data file is on a disk that can pause and fail. The store cannot be opened again.
class RemoveAllFaultTest : public RemoveAllTest {
protected:
    void SetUp() override {
        system.create_file = [this](const std::string&,
                                    const std::string&) -> Result<std::unique_ptr<File>> {
            return std::make_unique<SimulatedFile>(disk);
        };
        ASSERT_NO_FATAL_FAILURE(ObjectStoreTest::SetUp());
        ASSERT_NO_FATAL_FAILURE(put_all({"a", "b"}));
    }
    void TearDown() override {
        disk.allow_flushes(SimulatedDisk::kNever);
        faulty->hold_log_flushes(false);
        for (const auto* running : {&removing, &putting, &putting_another}) {
            if (running->valid()) running->wait();
        }
        ObjectStoreTest::TearDown();
    }
    void start_removing() {
        removing = std::async(std::launch::async,
                              [this] { return store->remove_all(NameList{"a", "b"}); });
    }
    bool until(const std::function<bool()>& condition) const {
        for (int i = 0; i < 1000 && !condition(); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return condition();
    }
    bool is_waiting() const {
        return removing.wait_for(std::chrono::milliseconds(200)) == std::future_status::timeout;
    }
    void expect_changes_are_refused() {
        EXPECT_FALSE(store->remove_all(NameList{"a", "b"}));
        EXPECT_FALSE(store->remove("a"));
        EXPECT_FALSE(try_put("new", object(3)));
    }

    SimulatedDisk disk;
    std::future<Result<void>> removing, putting, putting_another;
};

TEST_F(RemoveAllFaultTest, PutOfAnyNameInTheListWaitsForIt) {
    for (const std::string name : {"a", "b"}) {
        SCOPED_TRACE(name);
        const auto log_flushes = faulty->log_flushes();
        faulty->hold_log_flushes(true);
        start_removing();
        ASSERT_TRUE(until([&] { return faulty->log_flushes() > log_flushes; }));
        const auto data_flushes = disk.flushes_started();
        putting = std::async(std::launch::async, [&] { return try_put(name, object(5)); });
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        EXPECT_EQ(disk.flushes_started(), data_flushes) << "the PUT did not wait";
        faulty->hold_log_flushes(false);
        EXPECT_TRUE(removing.get());
        EXPECT_TRUE(putting.get());
        EXPECT_EQ(get(name).value(), object(5));
    }
}

TEST_F(RemoveAllFaultTest, ListThatWaitsForANameHoldsNoOther) {
    const auto log_flushes = faulty->log_flushes();
    faulty->hold_log_flushes(true);
    putting = std::async(std::launch::async, [&] { return try_put("b", object(5)); });
    ASSERT_TRUE(until([&] { return faulty->log_flushes() > log_flushes; }));
    start_removing();
    EXPECT_TRUE(is_waiting());
    const auto data_flushes = disk.flushes_started();
    putting_another = std::async(std::launch::async, [&] { return try_put("a", object(6)); });
    EXPECT_TRUE(until([&] { return disk.flushes_started() > data_flushes; }))
        << "the list holds a name while it waits";
    faulty->hold_log_flushes(false);
    EXPECT_TRUE(putting.get());
    EXPECT_TRUE(putting_another.get());
    EXPECT_TRUE(removing.get());
}

TEST_F(RemoveAllFaultTest, AThousandNamesShareTheirFlushes) {
    NameList names;
    for (int i = 0; i < 1000; ++i) names.push_back("name-" + std::to_string(i));
    names[0] = "a";
    names[999] = "b";
    const auto data_flushes = disk.flushes_started();
    const auto log_flushes = faulty->log_flushes();
    ASSERT_TRUE(store->remove_all(names));
    EXPECT_EQ(disk.flushes_started() - data_flushes, 1u);
    EXPECT_EQ(faulty->log_flushes() - log_flushes, 1u);
    EXPECT_TRUE(is_gone("a"));
    EXPECT_TRUE(is_gone("b"));
}

TEST_F(RemoveAllFaultTest, NothingIsReportedBeforeBothFlushes) {
    const auto data_flushes = disk.flushes_started();
    const auto log_flushes = faulty->log_flushes();
    disk.allow_flushes(data_flushes);
    faulty->hold_log_flushes(true);
    start_removing();
    ASSERT_TRUE(until([&] { return disk.flushes_started() > data_flushes; }));
    EXPECT_TRUE(is_waiting());
    // RocksDB must not know of deletes that a restore could not find in the data file.
    EXPECT_EQ(faulty->log_flushes(), log_flushes);
    EXPECT_EQ(get("a").value(), object(1));

    disk.allow_flushes(SimulatedDisk::kNever);
    ASSERT_TRUE(until([&] { return faulty->log_flushes() > log_flushes; }));
    EXPECT_TRUE(is_waiting());
    faulty->hold_log_flushes(false);
    EXPECT_TRUE(removing.get());
    EXPECT_TRUE(is_gone("a"));
    EXPECT_TRUE(is_gone("b"));
}

TEST_F(RemoveAllFaultTest, FailedFlushOfTheDataFileIsReported) {
    disk.fail_flush(disk.flushes_started() + 1);
    const auto removed = store->remove_all(NameList{"a", "b"});
    ASSERT_FALSE(removed);
    EXPECT_EQ(removed.error().code, ErrorCode::stopped);
    EXPECT_EQ(get("a").value(), object(1));
    EXPECT_EQ(get("b").value(), object(2));
    expect_changes_are_refused();
}

TEST_F(RemoveAllFaultTest, FailedWriteIsReported) {
    const auto end = (disk.durable().size() + kAlignment - 1) / kAlignment * kAlignment;
    disk.fail_write_at(end);
    const auto removed = store->remove_all(NameList{"a", "b"});
    ASSERT_FALSE(removed);
    EXPECT_EQ(removed.error().code, ErrorCode::io);
    EXPECT_EQ(get("a").value(), object(1));
    EXPECT_EQ(get("b").value(), object(2));
    expect_changes_are_refused();
}

TEST_F(RemoveAllFaultTest, FailedFlushOfTheLogIsReported) {
    faulty->fail_flushes(".log");
    const auto removed = store->remove_all(NameList{"a", "b"});
    faulty->fail_flushes("");
    ASSERT_FALSE(removed);
    EXPECT_EQ(removed.error().code, ErrorCode::io);
    expect_changes_are_refused();
}

}  // namespace
