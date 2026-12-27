#pragma once

#include <limits>
#include <map>
#include <memory>
#include <string>

#include "simulated_file.h"

// A directory that can lose power after any step. As with file contents, a change to the names
// is only permanent after a flush. Outlives the store using it.
class SimulatedDirectory : public ostore::Directory {
public:
    // Steps that change something and still succeed. The next one takes effect in memory, but
    // reports an error, as do all later ones.
    int steps_left = std::numeric_limits<int>::max();

    // Restarts after a power failure. Each file keeps up to `kept` unflushed bytes, and
    // unflushed changes to the names are kept or lost.
    void lose_power(std::size_t kept, bool keep_names) {
        if (keep_names) durable_ = cached_;
        cached_ = durable_;
        for (auto& [name, disk] : cached_) disk->lose_power(kept);
        steps_left = std::numeric_limits<int>::max();
    }

    // Puts a file in place, already permanent.
    void add(const std::string& name, std::vector<std::byte> bytes) {
        auto disk = std::make_shared<SimulatedDisk>();
        disk->cached = bytes;
        disk->durable = std::move(bytes);
        cached_[name] = disk;
        durable_[name] = disk;
    }

    SimulatedDisk& disk(const std::string& name) { return *cached_.at(name); }

    ostore::Result<std::vector<std::string>> list() override {
        std::vector<std::string> names;
        for (const auto& [name, disk] : cached_) names.push_back(name);
        return names;
    }

    ostore::Result<std::unique_ptr<ostore::File>> open(const std::string& name) override {
        if (!cached_.contains(name)) return failure();
        return std::make_unique<OpenFile>(*this, cached_.at(name));
    }

    ostore::Result<std::unique_ptr<ostore::File>> create(const std::string& name) override {
        if (cached_.contains(name)) return failure();
        cached_[name] = std::make_shared<SimulatedDisk>();
        if (!step()) return failure();
        if (auto done = flush(); !done) return std::unexpected(done.error());
        return open(name);
    }

    ostore::Result<void> replace(const std::string& from, const std::string& to) override {
        if (!cached_.contains(from)) return failure();
        cached_[to] = cached_.at(from);
        cached_.erase(from);
        if (!step()) return failure();
        return flush();
    }

    ostore::Result<void> flush() override {
        if (!step()) return failure();
        durable_ = cached_;
        return {};
    }

    ostore::Result<void> remove(const std::string& name) override {
        if (cached_.erase(name) == 0) return failure();
        if (!step()) return failure();
        return {};
    }

private:
    class OpenFile : public SimulatedFile {
    public:
        OpenFile(SimulatedDirectory& directory, std::shared_ptr<SimulatedDisk> disk)
            : SimulatedFile(*disk), directory_(directory), disk_(std::move(disk)) {}

        ostore::Result<void> append(std::span<const std::byte> bytes) override {
            auto done = SimulatedFile::append(bytes);
            if (!directory_.step()) return failure();
            return done;
        }
        ostore::Result<void> flush() override {
            if (!directory_.step()) return failure();
            return SimulatedFile::flush();
        }
        ostore::Result<void> truncate(std::uint64_t size) override {
            auto done = SimulatedFile::truncate(size);
            if (!directory_.step()) return failure();
            return done;
        }

    private:
        SimulatedDirectory& directory_;
        std::shared_ptr<SimulatedDisk> disk_;
    };

    static std::unexpected<ostore::Error> failure() { return SimulatedFile::failure(); }

    bool step() {
        if (steps_left == 0) return false;
        --steps_left;
        return true;
    }

    std::map<std::string, std::shared_ptr<SimulatedDisk>> cached_;
    std::map<std::string, std::shared_ptr<SimulatedDisk>> durable_;
};
