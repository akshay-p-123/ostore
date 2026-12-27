#include "metadata/manifest.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <string>
#include <unistd.h>

#include "simulated_directory.h"

namespace ostore {
namespace {

const Manifest kOld{7, 8, {3, 5}};
const Manifest kNew{9, 9, {3, 5, 8}};

TEST(Manifest, ReadsBackAsWritten) {
    SimulatedDirectory directory;
    EXPECT_EQ(read_manifest(directory).value(), std::nullopt);
    for (const Manifest& manifest : {Manifest{1, 1, {}}, kOld, Manifest{5, std::uint64_t{1} << 40, {2}}}) {
        ASSERT_TRUE(write_manifest(directory, manifest));
        EXPECT_EQ(read_manifest(directory).value(), manifest);
    }
}

// Loses power after every step, with every combination of what unflushed data survives.
void check_power_loss(std::optional<Manifest> old) {
    bool finished = false;
    for (int steps = 0; !finished; ++steps) {
        for (std::size_t kept = 0; kept <= 60; ++kept) {
            for (bool keep_names : {false, true}) {
                SCOPED_TRACE(testing::Message() << steps << " steps, " << kept << " bytes, names "
                                                << keep_names);
                SimulatedDirectory directory;
                if (old) {
                    ASSERT_TRUE(write_manifest(directory, *old));
                }
                directory.fail_after(steps);
                finished = write_manifest(directory, kNew).has_value();
                directory.lose_power(kept, keep_names);

                auto after = read_manifest(directory);
                ASSERT_TRUE(after) << after.error().message;
                if (finished) {
                    ASSERT_EQ(*after, kNew);
                } else {
                    ASSERT_TRUE(*after == old || *after == kNew);
                }

                // Leftovers must not get in the way of the next one.
                ASSERT_TRUE(write_manifest(directory, Manifest{20, 20, {}}));
                directory.lose_power(0, false);
                ASSERT_EQ(read_manifest(directory).value(), (Manifest{20, 20, {}}));
            }
        }
    }
}

TEST(Manifest, PowerLossLeavesTheOldOrTheNew) { check_power_loss(kOld); }
TEST(Manifest, PowerLossWhileCreatingTheFirst) { check_power_loss(std::nullopt); }

TEST(Manifest, DamageAndCutsAreDetected) {
    SimulatedDirectory directory;
    ASSERT_TRUE(write_manifest(directory, kNew));
    auto& bytes = directory.disk("MANIFEST").cached;
    const auto good = bytes;
    for (std::size_t bit = 0; bit < good.size() * 8; ++bit) {
        bytes = good;
        bytes[bit / 8] ^= std::byte(1 << (bit % 8));
        auto read = read_manifest(directory);
        ASSERT_FALSE(read) << bit;
        ASSERT_EQ(read.error().code, ErrorCode::corrupt) << bit;
    }
    for (std::size_t size = 0; size < good.size(); ++size) {
        bytes = good;
        bytes.resize(size);
        ASSERT_FALSE(read_manifest(directory)) << size;
    }
}

TEST(LinuxDirectory, FollowsItsContract) {
    std::string path = testing::TempDir() + "ostore-XXXXXX";
    ASSERT_NE(::mkdtemp(path.data()), nullptr);
    {
        auto directory = open_directory(path).value();
        EXPECT_FALSE(open_directory(path)) << "only one process may use it";
        EXPECT_FALSE(open_directory(path + "/missing"));

        EXPECT_FALSE(directory->open("a")) << "open must not create files";
        ASSERT_TRUE(directory->create("a").value()->append(std::vector{std::byte{1}}));
        EXPECT_FALSE(directory->create("a"));
        ASSERT_TRUE(directory->create("b"));
        ASSERT_TRUE(directory->replace("a", "b"));
        EXPECT_EQ(directory->open("b").value()->size().value(), 1u);
        EXPECT_EQ(directory->list().value(), std::vector<std::string>{"b"});
        ASSERT_TRUE(directory->remove("b"));
        EXPECT_FALSE(directory->remove("b"));

        ASSERT_TRUE(write_manifest(*directory, kOld));
        ASSERT_TRUE(write_manifest(*directory, kNew));
    }
    EXPECT_EQ(read_manifest(*open_directory(path).value()).value(), kNew);
    std::filesystem::remove_all(path);
}

}  // namespace
}  // namespace ostore
