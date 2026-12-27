#pragma once

#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <string>

#include "simulated_file.h"

// A directory that can lose power after any step. As with file contents, a change to the names
// is only permanent after a flush. Outlives the store using it. The store may use it from
// several threads; tests may only call add() and disk() while no store is running.
class SimulatedDirectory : public ostore::Directory {
public:
    // Called with the name before a file is created. Can block, to hold a background thread.
    std::function<void(const std::string&)> before_create;

    // The next `steps` steps that change something succeed. The one after that takes effect in
    // memory but reports an error, as do all later ones.
    void fail_after(int steps) {
        std::lock_guard lock(mutex_);
        steps_left_ = steps;
    }
    bool has_failed() {
        std::lock_guard lock(mutex_);
        return steps_left_ == 0;
    }
    void stop_failing() { fail_after(std::numeric_limits<int>::max()); }

    // Restarts after a power failure. Each file keeps up to `kept` unflushed bytes, and
    // unflushed changes to the names are kept or lost.
    void lose_power(std::size_t kept, bool keep_names) {
        std::lock_guard lock(mutex_);
        if (keep_names) durable_ = cached_;
        cached_ = durable_;
        for (auto& [name, disk] : cached_) disk->lose_power(kept);
        steps_left_ = std::numeric_limits<int>::max();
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
        std::lock_guard lock(mutex_);
        std::vector<std::string> names;
        for (const auto& [name, disk] : cached_) names.push_back(name);
        return names;
    }

    ostore::Result<std::unique_ptr<ostore::File>> open(const std::string& name) override {
        std::lock_guard lock(mutex_);
        if (!cached_.contains(name)) return failure();
        return std::make_unique<OpenFile>(*this, cached_.at(name));
    }

    ostore::Result<std::unique_ptr<ostore::File>> create(const std::string& name) override {
        if (before_create) before_create(name);
        std::lock_guard lock(mutex_);
        if (cached_.contains(name)) return failure();
        cached_[name] = std::make_shared<SimulatedDisk>();
        if (!step()) return failure();
        if (auto done = flush(); !done) return std::unexpected(done.error());
        return open(name);
    }

    ostore::Result<void> replace(const std::string& from, const std::string& to) override {
        std::lock_guard lock(mutex_);
        if (!cached_.contains(from)) return failure();
        cached_[to] = cached_.at(from);
        cached_.erase(from);
        if (!step()) return failure();
        return flush();
    }

    ostore::Result<void> flush() override {
        std::lock_guard lock(mutex_);
        if (!step()) return failure();
        durable_ = cached_;
        return {};
    }

    ostore::Result<void> remove(const std::string& name) override {
        std::lock_guard lock(mutex_);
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
            std::lock_guard lock(directory_.mutex_);
            auto done = SimulatedFile::append(bytes);
            if (!directory_.step()) return failure();
            return done;
        }
        ostore::Result<void> flush() override {
            std::lock_guard lock(directory_.mutex_);
            if (!directory_.step()) return failure();
            return SimulatedFile::flush();
        }
        ostore::Result<void> truncate(std::uint64_t size) override {
            std::lock_guard lock(directory_.mutex_);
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
        if (steps_left_ == 0) return false;
        --steps_left_;
        return true;
    }

    std::recursive_mutex mutex_;  // recursive because create() uses open() and flush()
    int steps_left_ = std::numeric_limits<int>::max();
    std::map<std::string, std::shared_ptr<SimulatedDisk>> cached_;
    std::map<std::string, std::shared_ptr<SimulatedDisk>> durable_;
};
