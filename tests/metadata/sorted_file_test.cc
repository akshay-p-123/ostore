#include "metadata/sorted_file.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <list>
#include <random>
#include <string>
#include <unistd.h>

#include "simulated_file.h"

namespace ostore {
namespace {

SimulatedDisk written(const Entries& entries) {
    SimulatedDisk disk;
    SimulatedFile file(disk);
    EXPECT_TRUE(write_sorted_file(file, entries));
    disk.lose_power();  // success must mean the contents are permanent
    return disk;
}

auto open_simulated(SimulatedDisk& disk) {
    return SortedFile::open(std::make_unique<SimulatedFile>(disk));
}

std::vector<Change> matching(const Entries& entries, std::string_view prefix) {
    std::vector<Change> found;
    for (const auto& [name, value] : entries) {
        if (name.starts_with(prefix)) found.push_back({name, value});
    }
    return found;
}

// Several blocks, with deleted names and one entry larger than a block.
Entries sample() {
    Entries entries;
    for (int i = 0; i < 40; ++i) {
        entries["k" + std::to_string(i)] = std::string(200, 'v');
    }
    entries["k7"] = std::nullopt;
    entries["k8"] = "";
    entries["k9"] = std::string(5000, 'x');
    return entries;
}

TEST(SortedFile, EmptyFileHasNoEntries) {
    auto disk = written({});
    auto file = open_simulated(disk);
    ASSERT_TRUE(file);
    EXPECT_EQ(file->get("a").value(), std::nullopt);
    EXPECT_TRUE(file->list("").value().empty());
}

TEST(SortedFile, TellsDeletedFromUnknown) {
    auto entries = sample();
    auto disk = written(entries);
    auto file = open_simulated(disk);
    ASSERT_TRUE(file);
    EXPECT_EQ(file->get("k7").value(), (Change{"k7", std::nullopt}));
    EXPECT_EQ(file->get("k8").value(), (Change{"k8", ""}));
    EXPECT_EQ(file->get("k77").value(), std::nullopt);
    EXPECT_EQ(file->get("a").value(), std::nullopt);
    EXPECT_EQ(file->get("z").value(), std::nullopt);
}

TEST(SortedFile, RandomContentsMatchAMap) {
    for (unsigned seed = 0; seed < 40; ++seed) {
        SCOPED_TRACE(seed);
        std::mt19937 random(seed);
        auto pick = [&](unsigned limit) { return random() % limit; };
        // Two letters, including a byte above 127, so prefixes often span blocks.
        auto random_name = [&] {
            std::string name;
            for (unsigned i = pick(9); i > 0; --i) name += pick(2) ? 'a' : '\xff';
            return name;
        };
        Entries entries;
        for (unsigned i = pick(400); i > 0; --i) {
            auto& value = entries[random_name()];
            if (pick(4) != 0) value = std::string(pick(300), 'v');
        }
        auto disk = written(entries);
        auto file = open_simulated(disk);
        ASSERT_TRUE(file) << file.error().message;

        for (int i = 0; i < 200; ++i) {
            std::string name = random_name();
            auto entry = entries.find(name);
            std::optional<Change> expected;
            if (entry != entries.end()) expected = Change{name, entry->second};
            ASSERT_EQ(file->get(name).value(), expected);
            ASSERT_EQ(file->list(name).value(), matching(entries, name));
        }
        ASSERT_EQ(file->list("").value(), matching(entries, ""));
    }
}

TEST(SortedFile, DamageAnywhereIsDetected) {
    auto good = written(sample());
    for (std::size_t at = 0; at < good.cached.size(); ++at) {
        auto disk = good;
        disk.cached[at] ^= std::byte(1 << (at % 8));
        auto file = open_simulated(disk);
        ASSERT_FALSE(file) << at;
        ASSERT_EQ(file.error().code, ErrorCode::corrupt) << at;
    }
}

TEST(SortedFile, CutAnywhereIsDetected) {
    auto good = written(sample());
    for (std::size_t size = 0; size < good.cached.size(); ++size) {
        auto disk = good;
        disk.cached.resize(size);
        auto file = open_simulated(disk);
        ASSERT_FALSE(file) << size;
        ASSERT_EQ(file.error().code, ErrorCode::corrupt) << size;
    }
}

// Every checksum is still right here, so only the order gives it away.
TEST(SortedFile, SwappedBlocksAreDetected) {
    Entries entries;
    for (int i = 100; i < 200; ++i) entries["k" + std::to_string(i)] = std::string(200, 'v');
    auto disk = written(entries);
    std::size_t entry_size = 9 + 4 + 200;
    auto block_size = std::ptrdiff_t((kBlockTarget / entry_size + 1) * entry_size + 4);
    auto start = disk.cached.begin();
    std::swap_ranges(start, start + block_size, start + block_size);
    auto file = open_simulated(disk);
    ASSERT_FALSE(file);
    EXPECT_EQ(file.error().message, "sorted file: names out of order");
}

TEST(SortedFile, DamageAfterOpeningIsAnErrorNotAWrongAnswer) {
    auto disk = written(sample());
    auto file = open_simulated(disk);
    ASSERT_TRUE(file);
    disk.cached[0] ^= std::byte{1};
    EXPECT_FALSE(file->get("k0"));
    EXPECT_FALSE(file->list(""));
    EXPECT_TRUE(file->get("k9"));  // in another block
}

TEST(SortedFile, WriteAndFlushFailuresAreReported) {
    SimulatedDisk disk;
    SimulatedFile file(disk);
    disk.append_fails_after = 10;
    EXPECT_FALSE(write_sorted_file(file, sample()));
    EXPECT_FALSE(write_sorted_file(file, {}));

    SimulatedDisk other;
    SimulatedFile other_file(other);
    other.flush_fails = true;
    EXPECT_FALSE(write_sorted_file(other_file, sample()));
}

// Fails one append and accepts all the others.
class FailsOnce : public SimulatedFile {
public:
    FailsOnce(SimulatedDisk& disk, int failing) : SimulatedFile(disk), left_(failing) {}
    Result<void> append(std::span<const std::byte> bytes) override {
        if (left_-- == 0) return std::unexpected(Error{ErrorCode::io, "simulated failure"});
        return SimulatedFile::append(bytes);
    }
    bool failed() const { return left_ < 0; }

private:
    int left_;
};

TEST(SortedFile, OneFailedAppendIsReported) {
    int failing = 0;
    for (;; ++failing) {
        SimulatedDisk disk;
        FailsOnce file(disk, failing);
        bool written = write_sorted_file(file, sample()).has_value();
        ASSERT_EQ(written, !file.failed()) << failing;
        if (written) break;
    }
    EXPECT_GT(failing, 3);  // several blocks, the index and the footer
}

TEST(SortedFile, WorksOnARealFile) {
    std::string directory = testing::TempDir() + "ostore-XXXXXX";
    ASSERT_NE(::mkdtemp(directory.data()), nullptr);
    auto entries = sample();
    {
        auto file = open_directory(directory).value()->create("1.sst").value();
        ASSERT_TRUE(write_sorted_file(*file, entries));
    }
    {
        auto file = SortedFile::open(open_directory(directory).value()->open("1.sst").value());
        ASSERT_TRUE(file);
        EXPECT_EQ(file->get("k9").value(), (Change{"k9", entries["k9"]}));
        EXPECT_EQ(file->list("k1").value(), matching(entries, "k1"));
    }
    std::filesystem::remove_all(directory);
}

// Sorted files to merge, oldest first, and the disks they are on.
struct Inputs {
    std::list<SimulatedDisk> disks;  // a list, because the files point to its elements
    std::vector<std::shared_ptr<const SortedFile>> files;

    explicit Inputs(const std::vector<Entries>& contents) {
        for (const Entries& entries : contents) {
            auto file = open_simulated(disks.emplace_back(written(entries)));
            EXPECT_TRUE(file);
            files.push_back(std::make_shared<const SortedFile>(std::move(*file)));
        }
    }
};

// Everything in the merged file, as it is after a power failure.
std::vector<Change> merged(const std::vector<Entries>& contents, bool includes_oldest) {
    Inputs inputs(contents);
    SimulatedDisk disk;
    SimulatedFile output(disk);
    EXPECT_TRUE(merge_sorted_files(inputs.files, includes_oldest, output));
    disk.lose_power();
    auto file = open_simulated(disk);
    EXPECT_TRUE(file);
    return file->list("").value();
}

TEST(MergeSortedFiles, KeepsOnlyTheNewestEntry) {
    std::vector<Entries> files = {
        {{"cat", "v1"}, {"photo", "v1"}},
        {{"cat", "v2"}, {"photo", "v2"}},
        {{"photo", std::nullopt}, {"zoo", "v3"}},
    };
    EXPECT_EQ(merged(files, false),
              (std::vector<Change>{{"cat", "v2"}, {"photo", std::nullopt}, {"zoo", "v3"}}));
}

TEST(MergeSortedFiles, DropsDeletedNamesOnlyWithTheOldestFile) {
    std::vector<Entries> files = {
        {{"a", "v1"}, {"b", std::nullopt}},
        {{"a", std::nullopt}, {"b", "v2"}, {"c", std::nullopt}},
    };
    EXPECT_EQ(merged(files, false), (std::vector<Change>{{"a", std::nullopt}, {"b", "v2"},
                                                         {"c", std::nullopt}}));
    EXPECT_EQ(merged(files, true), (std::vector<Change>{{"b", "v2"}}));
}

TEST(MergeSortedFiles, CanLeaveAnEmptyFile) {
    EXPECT_TRUE(merged({{{"a", "v1"}}, {{"a", std::nullopt}}}, true).empty());
    EXPECT_TRUE(merged({{}, {}}, false).empty());
}

TEST(MergeSortedFiles, RandomFilesMatchAMap) {
    for (unsigned seed = 0; seed < 100; ++seed) {
        SCOPED_TRACE(seed);
        std::mt19937 random(seed);
        auto pick = [&](unsigned limit) { return random() % limit; };
        std::vector<Entries> files(1 + pick(6));
        Entries expected;
        for (Entries& entries : files) {
            for (unsigned i = pick(200); i > 0; --i) {
                std::string name;
                for (unsigned length = pick(8); length > 0; --length) {
                    name += pick(2) ? 'a' : '\xff';
                }
                auto& value = entries[name];
                value.reset();
                if (pick(4) != 0) value = std::string(pick(300), static_cast<char>('a' + pick(26)));
            }
            for (const auto& [name, value] : entries) expected[name] = value;
        }
        ASSERT_EQ(merged(files, false), matching(expected, ""));
        std::erase_if(expected, [](const auto& entry) { return !entry.second; });
        ASSERT_EQ(merged(files, true), matching(expected, ""));
    }
}

// Otherwise the merged file would silently lack the entries that could not be read.
TEST(MergeSortedFiles, DamagedInputIsReported) {
    Inputs inputs({sample(), sample()});
    SimulatedDisk& damaged = inputs.disks.back();
    std::size_t blocks_end = damaged.cached.size() - 200;  // roughly: before the index
    for (std::size_t at = 0; at < blocks_end; at += 500) {
        damaged.cached[at] ^= std::byte{1};
        SimulatedDisk disk;
        SimulatedFile output(disk);
        auto done = merge_sorted_files(inputs.files, true, output);
        ASSERT_FALSE(done) << at;
        EXPECT_EQ(done.error().code, ErrorCode::corrupt);
        damaged.cached[at] ^= std::byte{1};
    }
}

TEST(MergeSortedFiles, OneFailedAppendIsReported) {
    Inputs inputs({sample(), sample()});
    int failing = 0;
    for (;; ++failing) {
        SimulatedDisk disk;
        FailsOnce output(disk, failing);
        bool written = merge_sorted_files(inputs.files, false, output).has_value();
        ASSERT_EQ(written, !output.failed()) << failing;
        if (written) break;
    }
    EXPECT_GT(failing, 3);

    SimulatedDisk disk;
    SimulatedFile output(disk);
    disk.flush_fails = true;
    EXPECT_FALSE(merge_sorted_files(inputs.files, false, output));
}

}  // namespace
}  // namespace ostore
