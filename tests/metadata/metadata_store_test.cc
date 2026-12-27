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

#include "metadata/manifest.h"
#include "simulated_directory.h"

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
    auto entries = store.list("").value();
    return Model(entries.begin(), entries.end());
}

auto open_simulated(std::shared_ptr<SimulatedDirectory> directory) {
    return MetadataStore::open(std::move(directory));
}

// A directory whose manifest names log-1 and nothing else.
std::shared_ptr<SimulatedDirectory> directory_with(std::vector<std::byte> log) {
    auto directory = std::make_shared<SimulatedDirectory>();
    directory->add("log-1", std::move(log));
    EXPECT_TRUE(write_manifest(*directory, {1, {}}));
    return directory;
}

Result<void> commit(MetadataStore& store, const Change& change) {
    return change.value ? store.put(change.name, *change.value) : store.remove(change.name);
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
    auto directory = std::make_shared<SimulatedDirectory>();
    auto store = open_simulated(directory).value();
    for (const Change& change : kChanges) ASSERT_TRUE(commit(*store, change));

    EXPECT_EQ(store->get("logs/b"), "22");
    EXPECT_EQ(store->get("other"), "");
    EXPECT_EQ(store->get("logs/a"), std::nullopt);
    EXPECT_EQ(store->get("missing"), std::nullopt);
    std::vector<std::pair<std::string, std::string>> expected = {{"logs/b", "22"},
                                                                 {"logs/c", "333"}};
    EXPECT_EQ(store->list("logs/").value(), expected);
}

// Invariants 2 and 4: a log cut off anywhere recovers every complete record and nothing else.
TEST(Crash, LogCutAtEveryByte) {
    auto log = sample_log();
    for (std::size_t cut = kLogHeaderSize; cut <= log.bytes.size(); ++cut) {
        SCOPED_TRACE(cut);
        Model expected;
        for (std::size_t i = 0; i < kChanges.size(); ++i) {
            if (log.ends[i] <= cut) apply(expected, kChanges[i]);
        }
        auto directory = directory_with({log.bytes.begin(), log.bytes.begin() + std::ptrdiff_t(cut)});

        auto store = open_simulated(directory);
        ASSERT_TRUE(store);
        EXPECT_EQ(contents(**store), expected);

        // The store must still work, including after another restart.
        ASSERT_TRUE((*store)->put("after", "crash"));
        expected["after"] = "crash";
        directory->lose_power(0, false);
        auto reopened = open_simulated(directory);
        ASSERT_TRUE(reopened);
        EXPECT_EQ(contents(**reopened), expected);
    }
}

// A client can store bytes that look like a log record. If a crash cuts off the record holding
// them, recovery must not mistake them for one of ours.
TEST(Crash, CutOffRecordContainingARecord) {
    auto inner = encode({"x", "y"}, kLogId).value();
    std::string value(reinterpret_cast<const char*>(inner.data()), inner.size());
    auto directory = std::make_shared<SimulatedDirectory>();
    auto store = open_simulated(directory).value();
    ASSERT_TRUE(store->put("a", "1"));
    std::size_t start = directory->disk("log-1").durable.size();
    ASSERT_TRUE(store->put("b", value + "tail"));
    auto log = directory->disk("log-1").durable;

    for (std::size_t cut = start; cut < log.size(); ++cut) {
        SCOPED_TRACE(cut);
        auto cut_directory = directory_with({log.begin(), log.begin() + std::ptrdiff_t(cut)});
        auto reopened = open_simulated(cut_directory);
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
        auto directory = directory_with(damaged);
        auto store = open_simulated(directory);
        ASSERT_FALSE(store);
        EXPECT_EQ(store.error().code, ErrorCode::corrupt);
        EXPECT_EQ(directory->disk("log-1").cached, damaged) << "a damaged log must be left as it was";
    }
}

// Known limit: damage to the last record looks the same as an unfinished write.
TEST(Damage, InTheLastRecordLooksLikeACrash) {
    auto log = sample_log();
    log.bytes.back() ^= std::byte{1};
    auto directory = directory_with(log.bytes);
    auto store = open_simulated(directory);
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
    auto directory = std::make_shared<SimulatedDirectory>();
    auto store = open_simulated(directory).value();
    ASSERT_TRUE(store->put("a", "old"));

    directory->disk("log-1").flush_fails = true;
    auto failed = store->put("a", "new");
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error().code, ErrorCode::io);
    EXPECT_EQ(store->get("a"), "old");

    // Invariant 6: changes stay refused even if the disk seems to recover.
    directory->disk("log-1").flush_fails = false;
    auto refused = store->put("b", "x");
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error().code, ErrorCode::read_only);

    directory->lose_power(0, false);
    EXPECT_EQ(contents(*open_simulated(directory).value()), (Model{{"a", "old"}}));
}

TEST(Failure, AppendStoppedAtEveryByte) {
    std::size_t size = encode({"a", "new"}, kLogId)->size();
    for (std::size_t kept = 0; kept <= size; ++kept) {
        SCOPED_TRACE(kept);
        auto directory = std::make_shared<SimulatedDirectory>();
        auto store = open_simulated(directory).value();
        ASSERT_TRUE(store->put("a", "old"));
        directory->disk("log-1").append_fails_after = kept;
        ASSERT_FALSE(store->put("a", "new"));
        directory->disk("log-1").append_fails_after.reset();
        ASSERT_FALSE(store->put("b", "x"));
        EXPECT_EQ(store->get("a"), "old");

        // Restart without a power failure: the change is fully there or not there at all.
        auto reopened = open_simulated(directory);
        ASSERT_TRUE(reopened);
        EXPECT_EQ((*reopened)->get("a"), kept == size ? "new" : "old");
    }
}

// Invariant 3 across restarts: an unflushed record found in the log becomes visible, so it
// must be made permanent first.
TEST(Crash, RecoveredChangeSurvivesALaterPowerFailure) {
    auto directory = std::make_shared<SimulatedDirectory>();
    auto store = open_simulated(directory).value();
    directory->disk("log-1").flush_fails = true;
    ASSERT_FALSE(store->put("a", "1"));
    EXPECT_FALSE(open_simulated(directory)) << "must not open if the flush fails";

    directory->disk("log-1").flush_fails = false;
    ASSERT_EQ(open_simulated(directory).value()->get("a"), "1");
    directory->lose_power(0, false);
    EXPECT_EQ(open_simulated(directory).value()->get("a"), "1");
}

// Random changes, failures and power losses, compared with a plain map.
TEST(Crash, RandomOperationsMatchAModel) {
    for (unsigned seed = 0; seed < 300; ++seed) {
        SCOPED_TRACE(seed);
        std::mt19937 random(seed);
        auto pick = [&](unsigned limit) { return random() % limit; };
        auto directory = std::make_shared<SimulatedDirectory>();
        auto store = open_simulated(directory).value();
        Model model;

        for (int step = 0; step < 200; ++step) {
            Change change{"k" + std::to_string(pick(20)), std::nullopt};
            if (pick(3) != 0) change.value = std::string(pick(30), char('a' + pick(26)));

            unsigned fault = pick(20);
            if (fault == 0) directory->disk("log-1").flush_fails = true;
            if (fault == 1) directory->disk("log-1").append_fails_after = pick(40);
            bool acknowledged = commit(*store, change).has_value();
            ASSERT_EQ(acknowledged, fault > 1);
            if (acknowledged) apply(model, change);
            ASSERT_EQ(contents(*store), model);

            if (!acknowledged || pick(20) == 0) {
                store.reset();
                directory->lose_power(pick(60), pick(2));
                auto reopened = open_simulated(directory);
                ASSERT_TRUE(reopened);
                store = std::move(*reopened);
                // The change in progress may have survived, but only as a whole.
                if (!acknowledged && contents(*store) != model) apply(model, change);
                ASSERT_EQ(contents(*store), model);
            }
        }
    }
}

// Loses power, or only kills the process, after every step of creating a store.
TEST(Create, CanStopAnywhere) {
    enum { kKillProcess, kLosePower, kLosePowerKeepNames };
    bool finished = false;
    for (int steps = 0; !finished; ++steps) {
        for (int how : {kKillProcess, kLosePower, kLosePowerKeepNames}) {
            for (std::size_t kept = 0; kept <= 40; ++kept) {
                SCOPED_TRACE(testing::Message() << steps << " steps, way " << how << ", " << kept);
                auto directory = std::make_shared<SimulatedDirectory>();
                directory->steps_left = steps;
                finished = open_simulated(directory).has_value();
                if (how == kKillProcess) {
                    directory->steps_left = std::numeric_limits<int>::max();
                } else {
                    directory->lose_power(kept, how == kLosePowerKeepNames);
                }

                auto store = open_simulated(directory);
                ASSERT_TRUE(store) << store.error().message;
                ASSERT_TRUE((*store)->put("a", "1"));
                directory->lose_power(0, false);
                auto reopened = open_simulated(directory);
                ASSERT_TRUE(reopened) << reopened.error().message;
                ASSERT_EQ(contents(**reopened), (Model{{"a", "1"}}));
            }
        }
    }
}

TEST(Create, EachLogGetsItsOwnId) {
    auto first = std::make_shared<SimulatedDirectory>();
    auto second = std::make_shared<SimulatedDirectory>();
    ASSERT_TRUE(open_simulated(first));
    ASSERT_TRUE(open_simulated(second));
    EXPECT_NE(recover(first->disk("log-1").durable)->log_id,
              recover(second->disk("log-1").durable)->log_id);
}

std::vector<std::byte> log_bytes(const std::vector<Change>& changes, std::uint32_t id) {
    auto bytes = encode_log_header(id);
    for (const Change& change : changes) {
        auto record = encode(change, id).value();
        bytes.insert(bytes.end(), record.begin(), record.end());
    }
    return bytes;
}

std::vector<std::byte> sorted_file_bytes(const Entries& entries) {
    SimulatedDisk disk;
    SimulatedFile file(disk);
    EXPECT_TRUE(write_sorted_file(file, entries));
    return disk.durable;
}

// Two sorted files and three logs, where newer files replace and delete older entries.
std::shared_ptr<SimulatedDirectory> several_files() {
    auto directory = std::make_shared<SimulatedDirectory>();
    directory->add("3.sst", sorted_file_bytes({{"a", "3"}, {"b", "3"}, {"c", "3"}, {"d", "3"}}));
    directory->add("5.sst", sorted_file_bytes({{"b", "5"}, {"c", std::nullopt}, {"e", "5"}}));
    directory->add("log-7", log_bytes({{"d", std::nullopt}, {"f", "7"}, {"g", "7"}}, 70));
    directory->add("log-8", log_bytes({{"c", "8"}, {"f", "8"}}, 80));
    directory->add("log-9", log_bytes({{"g", std::nullopt}, {"h", "9"}}, 90));
    EXPECT_TRUE(write_manifest(*directory, {7, {3, 5}}));
    return directory;
}
const Model kSeveralFiles = {{"a", "3"}, {"b", "5"}, {"c", "8"}, {"e", "5"}, {"f", "8"}, {"h", "9"}};

void expect_refused(std::shared_ptr<SimulatedDirectory> directory, const std::string& message) {
    auto before = directory->list().value();
    auto store = open_simulated(directory);
    ASSERT_FALSE(store) << "should fail with: " << message;
    EXPECT_EQ(store.error().code, ErrorCode::corrupt);
    EXPECT_NE(store.error().message.find(message), std::string::npos) << store.error().message;
    EXPECT_EQ(directory->list().value(), before) << "a damaged store must be left as it was";
}

TEST(Files, NewerFilesWin) {
    auto directory = several_files();
    auto store = open_simulated(directory).value();
    EXPECT_EQ(contents(*store), kSeveralFiles);
    for (std::string name : {"a", "b", "c", "d", "e", "f", "g", "h", "i"}) {
        auto expected = kSeveralFiles.find(name);
        std::optional<std::string> value;
        if (expected != kSeveralFiles.end()) value = expected->second;
        EXPECT_EQ(store->get(name).value(), value) << name;
    }

    // Changes go to the newest log, and can hide what is in a sorted file.
    ASSERT_TRUE(store->remove("a"));
    ASSERT_TRUE(store->put("d", "new"));
    directory->lose_power(0, false);
    store = open_simulated(directory).value();
    EXPECT_EQ(store->get("a").value(), std::nullopt);
    EXPECT_EQ(store->get("d").value(), "new");
}

TEST(Files, RandomFilesMatchAMap) {
    for (unsigned seed = 0; seed < 200; ++seed) {
        SCOPED_TRACE(seed);
        std::mt19937 random(seed);
        auto pick = [&](unsigned limit) { return random() % limit; };
        auto random_change = [&] {
            Change change{std::string(1, char('a' + pick(3))) + std::to_string(pick(20)), {}};
            if (pick(3) != 0) change.value = std::string(pick(400), char('a' + pick(26)));
            return change;
        };
        auto directory = std::make_shared<SimulatedDirectory>();
        Manifest manifest{pick(5) + 1, {}};
        Model model;
        for (unsigned i = pick(4); i > 0; --i) {
            Entries entries;
            for (unsigned j = pick(40); j > 0; --j) {
                Change change = random_change();
                entries.insert_or_assign(change.name, change.value);
            }
            for (const auto& [name, value] : entries) apply(model, {name, value});
            // Not in number order: only the manifest says which file is newer.
            std::uint64_t number = 10 * i + pick(10);
            manifest.sorted_files.push_back(number);
            directory->add(std::to_string(number) + ".sst", sorted_file_bytes(entries));
        }
        unsigned logs = pick(3) + 1;
        for (unsigned i = 0; i < logs; ++i) {
            std::vector<Change> changes;
            for (unsigned j = pick(20); j > 0; --j) changes.push_back(random_change());
            for (const Change& change : changes) apply(model, change);
            directory->add("log-" + std::to_string(manifest.first_log + i), log_bytes(changes, i));
        }
        ASSERT_TRUE(write_manifest(*directory, manifest));

        auto store = open_simulated(directory);
        ASSERT_TRUE(store) << store.error().message;
        ASSERT_EQ(contents(**store), model);
        for (int i = 0; i < 100; ++i) {
            std::string name = random_change().name;
            auto expected = model.find(name);
            std::optional<std::string> value;
            if (expected != model.end()) value = expected->second;
            ASSERT_EQ((*store)->get(name).value(), value) << name;
        }
        Model with_prefix;
        for (const auto& [name, value] : model) {
            if (name.starts_with("b1")) with_prefix[name] = value;
        }
        auto listed = (*store)->list("b1").value();
        ASSERT_EQ(Model(listed.begin(), listed.end()), with_prefix);
    }
}

TEST(Files, MissingFilesAreDetected) {
    for (std::string name : {"3.sst", "5.sst", "log-7", "log-8"}) {
        auto directory = several_files();
        ASSERT_TRUE(directory->remove(name));
        expect_refused(directory, name + " is missing");
    }
    auto directory = several_files();
    ASSERT_TRUE(directory->remove("MANIFEST"));
    expect_refused(directory, "the manifest is missing");

    directory = directory_with(log_bytes(kChanges, 1));
    ASSERT_TRUE(directory->remove("log-1"));
    expect_refused(directory, "log-1 is missing");
}

// Known limit: the manifest does not name the logs after the first one.
TEST(Files, MissingNewestLogIsNotDetected) {
    auto directory = several_files();
    ASSERT_TRUE(directory->remove("log-9"));
    auto store = open_simulated(directory);
    ASSERT_TRUE(store);
    EXPECT_EQ((*store)->get("h").value(), std::nullopt);
}

TEST(Files, DamagedFilesAreDetected) {
    for (std::string name : {"3.sst", "5.sst", "log-7", "log-8", "MANIFEST"}) {
        SCOPED_TRACE(name);
        std::size_t size = several_files()->disk(name).cached.size();
        std::string message = name == "MANIFEST" ? "damaged manifest" : name;
        for (std::size_t at = 0; at < size; ++at) {
            auto directory = several_files();
            directory->disk(name).cached[at] ^= std::byte{4};
            expect_refused(directory, message);
        }
        // Cut at the end of a record, a log looks complete. That is a known limit too.
        if (name.starts_with("log")) continue;
        for (std::size_t at = 0; at < size; ++at) {
            auto directory = several_files();
            directory->disk(name).cached.resize(at);
            expect_refused(directory, message);
        }
    }
}

// Invariant 4 of step 2: only the newest log may end in an unfinished record.
TEST(Files, OnlyTheNewestLogMayBeUnfinished) {
    auto older = several_files();
    older->disk("log-8").cached.pop_back();
    expect_refused(older, "log-8: damaged end");

    auto sizes = several_files();
    std::size_t size = sizes->disk("log-9").cached.size();
    for (std::size_t cut = 0; cut <= size; ++cut) {
        SCOPED_TRACE(cut);
        auto directory = several_files();
        directory->add("log-9", {sizes->disk("log-9").cached.begin(),
                                 sizes->disk("log-9").cached.begin() + std::ptrdiff_t(cut)});
        auto store = open_simulated(directory);
        ASSERT_TRUE(store) << store.error().message;
        EXPECT_EQ((*store)->get("f").value(), "8");
        EXPECT_EQ((*store)->get("h").value().has_value(), cut == size);
        ASSERT_TRUE((*store)->put("after", "crash"));
        directory->lose_power(0, false);
        EXPECT_EQ(open_simulated(directory).value()->get("after").value(), "crash");
    }

    // The first log's header was permanent before the manifest named it.
    for (std::size_t kept = 0; kept < kLogHeaderSize; ++kept) {
        auto header = encode_log_header(1);
        header.resize(kept);
        expect_refused(directory_with(header), "log-1: damaged log header");
    }
}

TEST(Files, WithoutAManifestOnlyAnUnusedLogIsAccepted) {
    auto with = [](const std::string& name, std::vector<std::byte> bytes) {
        auto directory = std::make_shared<SimulatedDirectory>();
        directory->add(name, std::move(bytes));
        return directory;
    };
    expect_refused(with("log-1", log_bytes({{"a", "1"}}, 1)), "log-1 has data");
    expect_refused(with("log-2", encode_log_header(1)), "the manifest is missing");
    expect_refused(with("1.sst", sorted_file_bytes({})), "the manifest is missing");
    EXPECT_TRUE(open_simulated(with("log-1", encode_log_header(1))));
}

std::shared_ptr<SimulatedDirectory> with_leftovers() {
    auto directory = several_files();
    directory->add("log-6", log_bytes({{"a", "old"}, {"z", "old"}}, 60));
    directory->add("8.sst", {std::byte{1}});
    directory->add("MANIFEST.tmp", {std::byte{1}});
    directory->add("notes-1.txt", {});
    directory->add("log-07", {});
    auto newest = log_bytes({{"g", std::nullopt}, {"h", "9"}, {"y", "unfinished"}}, 90);
    newest.pop_back();
    directory->add("log-9", newest);
    return directory;
}

TEST(Files, LeftoversAreRemovedAndOtherFilesKept) {
    auto directory = with_leftovers();
    EXPECT_EQ(contents(*open_simulated(directory).value()), kSeveralFiles);
    std::vector<std::string> expected = {"3.sst", "5.sst", "MANIFEST", "MANIFEST.tmp", "log-07",
                                         "log-7", "log-8", "log-9",    "notes-1.txt"};
    EXPECT_EQ(directory->list().value(), expected);
}

TEST(Files, OpeningCanStopAnywhere) {
    bool finished = false;
    for (int steps = 0; !finished; ++steps) {
        for (bool keep_names : {false, true}) {
            SCOPED_TRACE(testing::Message() << steps << " steps, names " << keep_names);
            auto directory = with_leftovers();
            directory->steps_left = steps;
            finished = open_simulated(directory).has_value();
            directory->lose_power(0, keep_names);
            auto store = open_simulated(directory);
            ASSERT_TRUE(store) << store.error().message;
            ASSERT_EQ(contents(**store), kSeveralFiles);
        }
    }
}

TEST(Files, ReadErrorsAreReported) {
    auto directory = several_files();
    auto store = open_simulated(directory).value();
    directory->disk("3.sst").cached[0] ^= std::byte{1};
    EXPECT_FALSE(store->get("a"));
    EXPECT_FALSE(store->list(""));
    EXPECT_EQ(store->get("b").value(), "5") << "found in a newer file";
}

TEST(Threads, ConcurrentChangesAllSurvive) {
    auto directory = std::make_shared<SimulatedDirectory>();
    auto store = open_simulated(directory).value();
    {
        std::vector<std::jthread> threads;
        for (int t = 0; t < 4; ++t) {
            threads.emplace_back([&store, t] {
                for (int i = 0; i < 200; ++i) {
                    std::string name = std::to_string(t) + "/" + std::to_string(i);
                    EXPECT_TRUE(store->put(name, name));
                    EXPECT_EQ(store->get(name), name);
                    EXPECT_TRUE(store->list(std::to_string(t)));
                }
            });
        }
    }
    directory->lose_power(0, false);
    EXPECT_EQ(contents(*open_simulated(directory).value()).size(), 800u);
}

// The tests below use real files.
class LinuxFileTest : public testing::Test {
protected:
    void SetUp() override {
        std::string pattern = testing::TempDir() + "ostore-XXXXXX";
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        directory_ = pattern;
        path_ = directory_ + "/log-1";
    }
    void TearDown() override { std::filesystem::remove_all(directory_); }

    std::string directory_;
    std::string path_;
};

TEST_F(LinuxFileTest, RecoversAndRemovesAnUnfinishedRecord) {
    ASSERT_TRUE(MetadataStore::open(open_directory(directory_).value()).value()->put("a", "1"));
    auto size = std::filesystem::file_size(path_);
    std::ofstream(path_, std::ios::app) << "unfinished";

    EXPECT_EQ(MetadataStore::open(open_directory(directory_).value()).value()->get("a"), "1");
    EXPECT_EQ(std::filesystem::file_size(path_), size);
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
            auto store = MetadataStore::open(open_directory(directory_).value()).value();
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

        auto store = MetadataStore::open(open_directory(directory_).value());
        ASSERT_TRUE(store);
        for (int i = 0; i < acknowledged; ++i) {
            ASSERT_EQ((*store)->get(std::to_string(i)), "value") << i;
        }
    }
    RecordProperty("acknowledged", acknowledged);
}

}  // namespace
}  // namespace ostore
