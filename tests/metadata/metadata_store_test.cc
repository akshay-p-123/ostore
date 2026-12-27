#include "metadata/metadata_store.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <numeric>
#include <random>
#include <semaphore>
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

auto open_simulated(std::shared_ptr<SimulatedDirectory> directory,
                    std::size_t log_limit = MetadataStore::kDefaultLogLimit) {
    return MetadataStore::open(std::move(directory), log_limit);
}

// A directory whose manifest names log-1 and nothing else.
std::shared_ptr<SimulatedDirectory> directory_with(std::vector<std::byte> log) {
    auto directory = std::make_shared<SimulatedDirectory>();
    directory->add("log-1", std::move(log));
    EXPECT_TRUE(write_manifest(*directory, {1, 1, {}}));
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
                directory->fail_after(steps);
                finished = open_simulated(directory).has_value();
                if (how == kKillProcess) {
                    directory->stop_failing();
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
    EXPECT_TRUE(write_manifest(*directory, {7, 9, {3, 5}}));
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
        Manifest manifest{pick(5) + 1, 0, {}};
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
        manifest.last_log = manifest.first_log + logs - 1;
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
    for (std::string name : {"3.sst", "5.sst", "log-7", "log-8", "log-9"}) {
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
        if (cut < kLogHeaderSize) {
            expect_refused(directory, "log-9: damaged log header");
            continue;
        }
        auto store = open_simulated(directory);
        ASSERT_TRUE(store) << store.error().message;
        EXPECT_EQ((*store)->get("f").value(), "8");
        EXPECT_EQ((*store)->get("h").value().has_value(), cut == size);
        ASSERT_TRUE((*store)->put("after", "crash"));
        directory->lose_power(0, false);
        EXPECT_EQ(open_simulated(directory).value()->get("after").value(), "crash");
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

TEST(Files, UnnamedNewerLogMustBeEmpty) {
    auto directory = several_files();
    directory->add("log-10", log_bytes({{"a", "1"}}, 100));
    expect_refused(directory, "log-10 has data");
}

std::shared_ptr<SimulatedDirectory> with_leftovers() {
    auto directory = several_files();
    directory->add("log-6", log_bytes({{"a", "old"}, {"z", "old"}}, 60));
    directory->add("log-10", encode_log_header(100));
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
            directory->fail_after(steps);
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

// Waits for the background thread to leave exactly these files.
void wait_for_files(SimulatedDirectory& directory, const std::vector<std::string>& expected) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (directory.list().value() != expected && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(directory.list().value(), expected);
}

TEST(Switch, MovesChangesToASortedFile) {
    auto directory = std::make_shared<SimulatedDirectory>();
    auto store = open_simulated(directory, 1).value();  // every change fills the log
    ASSERT_TRUE(store->put("a", "1"));
    wait_for_files(*directory, {"1.sst", "MANIFEST", "log-2"});
    ASSERT_TRUE(store->remove("a"));
    wait_for_files(*directory, {"1.sst", "2.sst", "MANIFEST", "log-3"});
    ASSERT_TRUE(store->put("b", "2"));
    wait_for_files(*directory, {"1.sst", "2.sst", "3.sst", "MANIFEST", "log-4"});
    EXPECT_EQ(contents(*store), (Model{{"b", "2"}}));

    store.reset();
    directory->lose_power(0, false);
    EXPECT_EQ(contents(*open_simulated(directory).value()), (Model{{"b", "2"}}));
}

TEST(Switch, ALogAlreadyFullAtStartIsSwitched) {
    auto directory = several_files();
    auto store = open_simulated(directory, 10).value();
    wait_for_files(*directory, {"3.sst", "5.sst", "6.sst", "MANIFEST", "log-10"});
    EXPECT_EQ(contents(*store), kSeveralFiles);
}

// Holds the background thread just before it creates one file.
class Gate {
public:
    Gate(SimulatedDirectory& directory, std::string file) {
        directory.before_create = [this, file](const std::string& name) {
            if (name != file || open_) return;
            reached_.release();
            opened_.acquire();
        };
    }
    void wait_until_reached() { reached_.acquire(); }
    // From now on, nothing is held.
    void open() {
        open_ = true;
        opened_.release();
    }

private:
    std::atomic<bool> open_ = false;
    std::binary_semaphore reached_{0};
    std::binary_semaphore opened_{0};
};

// The case that needs the new log in the manifest: a change is acknowledged in it while the
// sorted file is still being written, and then the machine stops.
TEST(Switch, ChangesContinueWhileTheSortedFileIsWritten) {
    auto directory = std::make_shared<SimulatedDirectory>();
    Gate gate(*directory, "1.sst");
    auto store = open_simulated(directory, 60).value();
    ASSERT_TRUE(store->put("a", std::string(60, 'a')));
    gate.wait_until_reached();
    ASSERT_TRUE(store->put("y", "1"));
    ASSERT_TRUE(store->remove("a"));
    EXPECT_EQ(contents(*store), (Model{{"y", "1"}}));
    EXPECT_EQ(store->get("a").value(), std::nullopt);

    directory->fail_after(0);
    gate.open();
    store.reset();
    directory->lose_power(0, false);
    EXPECT_EQ(contents(*open_simulated(directory).value()), (Model{{"y", "1"}}));
}

// Neither an unfinished switch nor a full second memtable lets a change through.
TEST(Switch, ChangesWaitWhenTheLogIsFull) {
    for (std::string file : {"log-2", "MANIFEST.tmp", "1.sst"}) {
        SCOPED_TRACE(file);
        auto directory = std::make_shared<SimulatedDirectory>();
        { auto created = open_simulated(directory).value(); }
        Gate gate(*directory, file);
        auto store = open_simulated(directory, 1).value();
        ASSERT_TRUE(store->put("a", "1"));
        gate.wait_until_reached();
        if (file == "1.sst") {
            ASSERT_TRUE(store->put("b", "2"));  // fills the new log
        }
        auto waiting = std::async(std::launch::async, [&] { return store->put("c", "3"); });
        EXPECT_EQ(waiting.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
        EXPECT_EQ(store->get("a").value(), "1") << "reads must not wait";
        gate.open();
        EXPECT_TRUE(waiting.get());
        EXPECT_EQ(store->get("c").value(), "3");
    }
}

TEST(Switch, AFailedSwitchStopsChangesButNotReads) {
    auto directory = std::make_shared<SimulatedDirectory>();
    Gate gate(*directory, "1.sst");
    auto store = open_simulated(directory, 1).value();
    ASSERT_TRUE(store->put("a", "1"));
    gate.wait_until_reached();
    ASSERT_TRUE(store->put("b", "2"));
    auto waiting = std::async(std::launch::async, [&] { return store->put("c", "3"); });
    directory->fail_after(0);
    gate.open();
    auto refused = waiting.get();
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error().code, ErrorCode::read_only);
    EXPECT_EQ(contents(*store), (Model{{"a", "1"}, {"b", "2"}}));
}

// Stops at every step of a run with many switches: by killing the process, or by losing power
// with several choices of what unflushed data survives.
TEST(Switch, CanStopAnywhere) {
    struct Stop {
        bool lose_power;
        std::size_t kept;
        bool keep_names;
    };
    int longest = 0;
    for (Stop stop : {Stop{false, 0, false}, Stop{true, 0, false}, Stop{true, 0, true},
                      Stop{true, 9, false}, Stop{true, 9, true}, Stop{true, 9999, true}}) {
        bool finished = false;
        for (int steps = 0; !finished; ++steps) {
            SCOPED_TRACE(testing::Message() << steps << " steps, power " << stop.lose_power << ", "
                                            << stop.kept << " bytes, names " << stop.keep_names);
            longest = std::max(longest, steps);
            auto directory = std::make_shared<SimulatedDirectory>();
            auto store = open_simulated(directory, 80).value();
            directory->fail_after(steps);
            Model model;
            Model with_failed;
            finished = true;
            for (int i = 0; i < 24 && finished; ++i) {
                Change change{"k" + std::to_string(i * 7 % 10), std::nullopt};
                if (i % 4 != 3) change.value = std::string(10, char('a' + i));
                with_failed = model;
                apply(with_failed, change);
                finished = commit(*store, change).has_value();
                if (finished) model = with_failed;
                ASSERT_EQ(contents(*store), model);
            }
            store.reset();
            if (stop.lose_power) {
                directory->lose_power(stop.kept, stop.keep_names);
            } else {
                directory->stop_failing();
            }

            for (int restart = 0; restart < 2; ++restart) {
                auto reopened = open_simulated(directory, 80);
                ASSERT_TRUE(reopened) << reopened.error().message;
                auto now = contents(**reopened);
                // The change in progress may have survived, but only as a whole.
                if (!finished && now == with_failed) model = with_failed;
                ASSERT_EQ(now, model);
                ASSERT_TRUE((*reopened)->put("after", std::to_string(restart)));
                model["after"] = with_failed["after"] = std::to_string(restart);
                reopened->reset();
                directory->lose_power(0, false);
            }
        }
    }
    EXPECT_GT(longest, 100);
}

TEST(Merge, PicksNeighborsOfSimilarSize) {
    using Sizes = std::vector<std::uint64_t>;
    EXPECT_EQ(pick_merge(Sizes{}), std::nullopt);
    EXPECT_EQ(pick_merge(Sizes{100, 100, 100}), std::nullopt);
    EXPECT_EQ(pick_merge(Sizes{100, 100, 100, 100}), (MergeRange{0, 4}));
    EXPECT_EQ(pick_merge(Sizes{1000, 100, 100, 100, 100}), (MergeRange{1, 4}));
    EXPECT_EQ(pick_merge(Sizes{1000, 100, 100, 100, 100, 1}), (MergeRange{1, 4}));
    EXPECT_EQ(pick_merge(Sizes{125, 100}), std::nullopt);
    EXPECT_EQ(pick_merge(Sizes{500, 250, 125, 100}), (MergeRange{0, 4}));
    EXPECT_EQ(pick_merge(Sizes{500, 250, 126, 100}), std::nullopt);
}

// The example the design was chosen with: 16 files of the same size.
TEST(Merge, RewritesLittleAndLeavesFewFiles) {
    std::vector<std::uint64_t> sizes;
    std::uint64_t rewritten = 0;
    std::size_t most_files = 0;
    for (int i = 0; i < 16; ++i) {
        sizes.push_back(100);
        most_files = std::max(most_files, sizes.size());
        while (auto range = pick_merge(sizes)) {
            auto first = sizes.begin() + std::ptrdiff_t(range->first);
            auto last = first + std::ptrdiff_t(range->count);
            *first = std::accumulate(first, last, std::uint64_t{0});
            rewritten += *first;
            sizes.erase(first + 1, last);
        }
    }
    EXPECT_EQ(sizes, (std::vector<std::uint64_t>{1600}));
    EXPECT_EQ(rewritten, 3200u);
    EXPECT_EQ(most_files, 6u);
}

// Four files that will be merged, between a bigger older one and a smaller newer one. The merged
// file gets the highest number, 7, but its place in the list says how old it is.
std::shared_ptr<SimulatedDirectory> files_to_merge() {
    auto directory = std::make_shared<SimulatedDirectory>();
    std::string filler(1000, 'x');
    directory->add("1.sst", sorted_file_bytes({{"photo", "v1"}, {"z", std::string(9000, 'x')}}));
    directory->add("2.sst", sorted_file_bytes({{"cat", "v2"}, {"photo", "v2"}, {"f2", filler}}));
    directory->add("3.sst", sorted_file_bytes({{"photo", std::nullopt}, {"f3", filler}}));
    directory->add("4.sst", sorted_file_bytes({{"dog", "v4"}, {"f4", filler}}));
    directory->add("5.sst", sorted_file_bytes({{"cat", "v5"}, {"f5", filler}}));
    directory->add("6.sst", sorted_file_bytes({{"dog", "v6"}}));
    directory->add("log-1", encode_log_header(kLogId));
    EXPECT_TRUE(write_manifest(*directory, {1, 1, {1, 2, 3, 4, 5, 6}}));
    return directory;
}

Model files_to_merge_contents() {
    std::string filler(1000, 'x');
    return {{"cat", "v5"},  {"dog", "v6"},  {"z", std::string(9000, 'x')},
            {"f2", filler}, {"f3", filler}, {"f4", filler}, {"f5", filler}};
}

const std::vector<std::string> kAfterMerge = {"1.sst", "6.sst", "7.sst", "MANIFEST", "log-1"};

TEST(Merge, TakesThePlaceOfTheFilesItReplaces) {
    auto directory = files_to_merge();
    auto store = open_simulated(directory).value();
    wait_for_files(*directory, kAfterMerge);
    EXPECT_EQ(contents(*store), files_to_merge_contents());
    EXPECT_EQ(store->get("photo").value(), std::nullopt);
    EXPECT_EQ(store->get("dog").value(), "v6");
    store.reset();
    EXPECT_EQ(read_manifest(*directory).value(), (Manifest{1, 1, {1, 7, 6}}));
    directory->lose_power(0, false);
    EXPECT_EQ(contents(*open_simulated(directory).value()), files_to_merge_contents());
}

// The fourth switch must start the merge, because no later change will. With the oldest file in
// the merge, no deleted names may be left.
TEST(Merge, FollowsASwitchAndDropsDeletedNames) {
    auto directory = std::make_shared<SimulatedDirectory>();
    Gate gate(*directory, "4.sst");
    auto store = open_simulated(directory, 1).value();  // every change fills the log
    ASSERT_TRUE(store->put("a", "1"));
    ASSERT_TRUE(store->remove("b"));
    ASSERT_TRUE(store->put("c", "3"));
    ASSERT_TRUE(store->remove("a"));
    gate.wait_until_reached();
    // Lets the merging thread go back to sleep, so that only the end of the switch can wake it.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    gate.open();
    wait_for_files(*directory, {"5.sst", "MANIFEST", "log-5"});
    EXPECT_EQ(contents(*store), (Model{{"c", "3"}}));
    auto merged = SortedFile::open(directory->open("5.sst").value()).value();
    EXPECT_EQ(merged.list("").value(), (std::vector<Change>{{"c", "3"}}));
}

// Stops at every step of a merge, including the deletion of the old files.
TEST(Merge, CanStopAnywhere) {
    for (bool lose_power : {false, true}) {
        for (bool keep_names : {false, true}) {
            for (std::size_t kept : {0, 9, 99999}) {
                int steps = 0;
                for (bool finished = false; !finished; ++steps) {
                    SCOPED_TRACE(testing::Message() << steps << " steps, power " << lose_power
                                                    << ", " << kept << " bytes, names "
                                                    << keep_names);
                    auto directory = files_to_merge();
                    directory->fail_after(steps);
                    if (auto store = open_simulated(directory)) {
                        while (!directory->has_failed() &&
                               directory->list().value() != kAfterMerge) {
                            std::this_thread::yield();
                        }
                        ASSERT_EQ(contents(**store), files_to_merge_contents());
                    }
                    finished = !directory->has_failed();
                    if (lose_power) {
                        directory->lose_power(kept, keep_names);
                    } else {
                        directory->stop_failing();
                    }
                    for (int restart = 0; restart < 2; ++restart) {
                        auto store = open_simulated(directory);
                        ASSERT_TRUE(store) << store.error().message;
                        ASSERT_EQ(contents(**store), files_to_merge_contents());
                        store->reset();
                        directory->lose_power(0, false);
                    }
                }
                EXPECT_GT(steps, 10);
            }
        }
    }
}

// The reason for the second thread: a slow merge holds up neither changes nor log switches.
TEST(Merge, ChangesAndSwitchesContinueMeanwhile) {
    auto directory = files_to_merge();
    Gate gate(*directory, "7.sst");
    auto store = open_simulated(directory, 1).value();  // every change fills the log
    gate.wait_until_reached();
    ASSERT_TRUE(store->put("cat", "new"));
    ASSERT_TRUE(store->remove("dog"));
    wait_for_files(*directory, {"1.sst", "2.sst", "3.sst", "4.sst", "5.sst", "6.sst", "8.sst",
                                "9.sst", "MANIFEST", "log-3"});
    auto expected = files_to_merge_contents();
    expected["cat"] = "new";
    expected.erase("dog");
    EXPECT_EQ(contents(*store), expected);

    gate.open();
    wait_for_files(*directory,
                   {"1.sst", "6.sst", "7.sst", "8.sst", "9.sst", "MANIFEST", "log-3"});
    EXPECT_EQ(contents(*store), expected);
    store.reset();
    EXPECT_EQ(read_manifest(*directory).value(), (Manifest{3, 3, {1, 7, 6, 8, 9}}));
    EXPECT_EQ(contents(*open_simulated(directory).value()), expected);
}

// Only the merge fails here: something already has the name it wants to use.
TEST(Merge, AFailedMergeStopsChangesButNotReads) {
    auto directory = files_to_merge();
    std::atomic<bool> taken = false;
    directory->before_create = [&](const std::string& name) {
        if (name == "7.sst" && !taken.exchange(true)) (void)directory->create(name);
    };
    auto store = open_simulated(directory).value();
    auto expected = files_to_merge_contents();
    Result<void> done;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (done && std::chrono::steady_clock::now() < deadline) {
        done = store->put("new", "1");
        if (done) expected["new"] = "1";
    }
    ASSERT_FALSE(done);
    EXPECT_EQ(done.error().code, ErrorCode::read_only);
    EXPECT_EQ(contents(*store), expected);

    // A restart deletes the unfinished file and merges again.
    store.reset();
    store = open_simulated(directory).value();
    EXPECT_TRUE(store->put("new", "1"));
    expected["new"] = "1";
    wait_for_files(*directory, kAfterMerge);
    EXPECT_EQ(contents(*store), expected);
}

// Random files, merged until there is nothing left to merge, compared with a plain map.
TEST(Merge, RandomFilesMatchAMap) {
    int merges = 0;
    for (unsigned seed = 0; seed < 200; ++seed) {
        SCOPED_TRACE(seed);
        std::mt19937 random(seed);
        auto pick = [&](unsigned limit) { return random() % limit; };
        auto directory = std::make_shared<SimulatedDirectory>();
        directory->add("log-1", encode_log_header(kLogId));
        Manifest manifest{1, 1, {}};
        Model model;
        for (std::uint64_t number = 1 + pick(12); number > 0; --number) {
            Entries entries;
            std::size_t longest = 1u << pick(10);
            for (unsigned i = 1 + pick(8); i > 0; --i) {
                std::optional<std::string> value;
                if (pick(3) != 0) value = std::string(pick(unsigned(longest)), char('a' + pick(26)));
                entries["k" + std::to_string(pick(12))] = value;
            }
            for (const auto& [name, value] : entries) apply(model, {name, value});
            manifest.sorted_files.push_back(number);  // the numbers say nothing about age
            directory->add(std::to_string(number) + ".sst", sorted_file_bytes(entries));
        }
        ASSERT_TRUE(write_manifest(*directory, manifest));

        // Restarting after each merge would hide mistakes in the list in memory, so keep it open.
        auto store = open_simulated(directory).value();
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (true) {
            ASSERT_LT(std::chrono::steady_clock::now(), deadline);
            auto now = read_manifest(*directory).value()->sorted_files;
            std::vector<std::uint64_t> sizes;
            for (std::uint64_t number : now) {
                auto file = directory->open(std::to_string(number) + ".sst");
                if (file) sizes.push_back((*file)->size().value());
            }
            if (sizes.size() == now.size() && !pick_merge(sizes)) {
                merges += now != manifest.sorted_files;
                break;
            }
            std::this_thread::yield();
        }
        ASSERT_EQ(contents(*store), model);
        for (int i = 0; i < 12; ++i) {
            std::string name = "k" + std::to_string(i);
            auto found = model.find(name);
            ASSERT_EQ(store->get(name).value(),
                      found == model.end() ? std::nullopt : std::optional(found->second));
        }
        store.reset();
        ASSERT_EQ(contents(*open_simulated(directory).value()), model);
    }
    EXPECT_GT(merges, 50);
}

// Several threads change, read and list while the log is switched many times.
void check_threads(std::shared_ptr<Directory> directory) {
    auto store = MetadataStore::open(directory, 3000).value();
    {
        std::vector<std::jthread> threads;
        for (int t = 0; t < 4; ++t) {
            threads.emplace_back([&store, t] {
                std::string prefix = std::to_string(t) + "/";
                Model model;
                std::mt19937 random(unsigned(t) + 1);
                for (int i = 0; i < 250; ++i) {
                    Change change{prefix + std::to_string(random() % 30), std::nullopt};
                    if (random() % 4 != 0) change.value = std::to_string(i);
                    ASSERT_TRUE(commit(*store, change));
                    apply(model, change);
                    ASSERT_EQ(store->get(change.name).value(), change.value);
                    auto listed = store->list(prefix).value();
                    ASSERT_EQ(Model(listed.begin(), listed.end()), model);
                }
            });
        }
    }
    auto before = contents(*store);
    store.reset();
    auto files = read_manifest(*directory).value()->sorted_files;
    EXPECT_GT(std::ranges::max(files), 5u) << "there should have been several switches and merges";
    EXPECT_EQ(contents(*MetadataStore::open(directory).value()), before);
}

TEST(Threads, SwitchingWithASimulatedDisk) { check_threads(std::make_shared<SimulatedDirectory>()); }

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

TEST_F(LinuxFileTest, SwitchingWithThreads) { check_threads(open_directory(directory_).value()); }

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
            auto store = MetadataStore::open(open_directory(directory_).value(), 1000).value();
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

        auto store = MetadataStore::open(open_directory(directory_).value(), 1000);
        ASSERT_TRUE(store);
        for (int i = 0; i < acknowledged; ++i) {
            ASSERT_EQ((*store)->get(std::to_string(i)), "value") << i;
        }
    }
    RecordProperty("acknowledged", acknowledged);
}

}  // namespace
}  // namespace ostore
