// Puts the same load on our metadata store and on RocksDB. The plan is docs/experiments/003.
//
//   metadata_bench ENGINE DIRECTORY OUTPUT names=N seconds=S clients=N [rate=PUTS_PER_SECOND]
//
// ENGINE is ours, rocksdb-matched, rocksdb-default, or disk (only appends and flushes).
// DIRECTORY must not exist yet. Without a rate, each client sends its next PUT as soon as the last
// one is done. With a rate, PUTs are due at fixed times and as many GETs run beside them. Latency
// then counts from the time a request was due, so that a stall is not hidden by requests that were
// sent late.
//
// Prints one "name value" pair per line. OUTPUT gets PUTs and the slowest PUT for each second.

#include <rocksdb/convenience.h>
#include <rocksdb/db.h>
#include <rocksdb/statistics.h>
#include <rocksdb/version.h>
#include <sys/prctl.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "metadata/file.h"
#include "metadata/metadata_store.h"

namespace {

using Clock = std::chrono::steady_clock;
using Nanoseconds = std::int64_t;

Nanoseconds since(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
}

[[noreturn]] void stop(const std::string& message) {
    std::cerr << "metadata_bench: " << message << std::endl;
    std::_Exit(1);
}

template <typename T>
T must(ostore::Result<T> result) {
    if (!result) stop(result.error().message);
    if constexpr (!std::is_void_v<T>) return std::move(*result);
}

void must(const rocksdb::Status& status) {
    if (!status.ok()) stop(status.ToString());
}

template <typename T>
void print(const std::string& name, const T& value) {
    std::cout << name << ' ' << value << '\n';
}

// ---- Names and values. Both follow from a number, so every answer can be checked.

std::uint64_t mix(std::uint64_t x) {  // the SplitMix64 step: different inputs, different outputs
    x += 0x9e3779b97f4a7c15;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9;
    x = (x ^ (x >> 27)) * 0x94d049bb133111eb;
    return x ^ (x >> 31);
}

// Spread over the whole range of names, like random object names.
std::string name_of(std::uint64_t number) {
    char text[32];
    std::snprintf(text, sizeof text, "object-%016llx",
                  static_cast<unsigned long long>(mix(number)));
    return text;
}

constexpr std::size_t kValueSize = 200;

// Random bytes, so compression gains nothing. The first byte tells the two writes of a PUT apart.
std::string value_of(std::uint64_t number, bool ready) {
    std::string value;
    for (std::uint64_t i = 0; value.size() < kValueSize; ++i) {
        std::uint64_t word = mix(number * 64 + i);
        value.append(reinterpret_cast<const char*>(&word), sizeof word);
    }
    value[0] = ready ? 'R' : 'N';
    return value;
}

// ---- Engines

class Engine {
public:
    virtual ~Engine() = default;
    virtual void put(const std::string& name, const std::string& value) = 0;
    virtual std::optional<std::string> get(const std::string& name) = 0;
    // Called after loading, which does not flush each write: makes everything permanent and
    // waits for background work.
    virtual void finish_loading() = 0;
    virtual void start_counting() = 0;
    virtual void print_counts(std::uint64_t writes) = 0;
};

// What our store does with its files.
struct Counts {
    std::atomic<bool> flush_log = false;  // off while loading
    std::atomic<std::uint64_t> log_flushes = 0;
    std::atomic<Nanoseconds> log_flush_time = 0;
    std::atomic<std::uint64_t> switches = 0;
    std::atomic<std::uint64_t> merges = 0;
    std::atomic<Nanoseconds> merge_time = 0;
    std::atomic<std::uint64_t> merged_bytes = 0;
    std::atomic<std::uint64_t> sorted_bytes = 0;  // all sorted files, also merged ones
    std::atomic<int> being_written = 0;           // sorted files
};

enum class Kind { log, merged, switched, other };

class CountingFile : public ostore::File {
public:
    CountingFile(std::unique_ptr<ostore::File> file, Kind kind, std::shared_ptr<Counts> counts)
        : file_(std::move(file)), kind_(kind), counts_(std::move(counts)) {
        if (sorted()) ++counts_->being_written;
    }
    ~CountingFile() override {
        if (sorted() && !flushed_) --counts_->being_written;
    }
    ostore::Result<std::vector<std::byte>> read_all() override { return file_->read_all(); }
    ostore::Result<std::uint64_t> size() override { return file_->size(); }
    ostore::Result<std::vector<std::byte>> read(std::uint64_t offset, std::size_t size) override {
        return file_->read(offset, size);
    }
    ostore::Result<void> append(std::span<const std::byte> bytes) override {
        if (sorted()) counts_->sorted_bytes += bytes.size();
        if (kind_ == Kind::merged) counts_->merged_bytes += bytes.size();
        return file_->append(bytes);
    }
    ostore::Result<void> flush() override {
        if (kind_ == Kind::log && !counts_->flush_log) return {};
        auto start = Clock::now();
        auto done = file_->flush();
        if (kind_ == Kind::log) {
            ++counts_->log_flushes;
            counts_->log_flush_time += since(start);
        }
        if (sorted() && !flushed_) {
            flushed_ = true;
            --counts_->being_written;
            ++(kind_ == Kind::merged ? counts_->merges : counts_->switches);
            if (kind_ == Kind::merged) counts_->merge_time += since(created_);
        }
        return done;
    }
    ostore::Result<void> truncate(std::uint64_t size) override { return file_->truncate(size); }

private:
    bool sorted() const { return kind_ == Kind::merged || kind_ == Kind::switched; }

    std::unique_ptr<ostore::File> file_;
    Kind kind_;
    std::shared_ptr<Counts> counts_;
    Clock::time_point created_ = Clock::now();
    bool flushed_ = false;
};

class CountingDirectory : public ostore::Directory {
public:
    CountingDirectory(std::unique_ptr<ostore::Directory> directory, std::shared_ptr<Counts> counts)
        : directory_(std::move(directory)), counts_(std::move(counts)) {}
    ostore::Result<std::vector<std::string>> list() override { return directory_->list(); }
    ostore::Result<std::unique_ptr<ostore::File>> open(const std::string& name) override {
        return wrap(directory_->open(name), name.starts_with("log-") ? Kind::log : Kind::other);
    }
    ostore::Result<std::unique_ptr<ostore::File>> create(const std::string& name) override {
        // The thread that switches logs creates a log before its sorted file. The thread that
        // merges never creates a log.
        thread_local bool switches_logs = false;
        Kind kind = Kind::other;
        if (name.starts_with("log-")) {
            kind = Kind::log;
            switches_logs = true;
        } else if (name.ends_with(".sst")) {
            kind = switches_logs ? Kind::switched : Kind::merged;
        }
        return wrap(directory_->create(name), kind);
    }
    ostore::Result<void> replace(const std::string& from, const std::string& to) override {
        return directory_->replace(from, to);
    }
    ostore::Result<void> flush() override { return directory_->flush(); }
    ostore::Result<void> remove(const std::string& name) override {
        return directory_->remove(name);
    }

private:
    ostore::Result<std::unique_ptr<ostore::File>> wrap(
        ostore::Result<std::unique_ptr<ostore::File>> file, Kind kind) {
        if (!file) return file;
        return std::make_unique<CountingFile>(std::move(*file), kind, counts_);
    }

    std::unique_ptr<ostore::Directory> directory_;
    std::shared_ptr<Counts> counts_;
};

class Ours : public Engine {
public:
    explicit Ours(const std::string& path)
        : store_(must(ostore::MetadataStore::open(std::make_shared<CountingDirectory>(
              must(ostore::open_directory(path)), counts_)))) {}

    void put(const std::string& name, const std::string& value) override {
        must(store_->put(name, value));
    }
    std::optional<std::string> get(const std::string& name) override {
        return must(store_->get(name));
    }
    void finish_loading() override {
        // Idle once no sorted file has been written for two seconds.
        for (int idle = 0; idle < 20; ++idle) {
            auto before = counts_->sorted_bytes.load();
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            if (counts_->being_written > 0 || counts_->sorted_bytes != before) idle = -1;
        }
        ::sync();
    }
    void start_counting() override {
        counts_->flush_log = true;
        counts_->log_flushes = 0;
        counts_->log_flush_time = 0;
        counts_->switches = 0;
        counts_->merges = 0;
        counts_->merge_time = 0;
        counts_->merged_bytes = 0;
        counts_->sorted_bytes = 0;
    }
    void print_counts(std::uint64_t writes) override {
        const double flushes = double(std::max<std::uint64_t>(1, counts_->log_flushes));
        print("log_flushes", counts_->log_flushes.load());
        print("writes_per_flush", double(writes) / flushes);
        print("log_flush_mean_us", double(counts_->log_flush_time) / 1e3 / flushes);
        print("log_switches", counts_->switches.load());
        print("merges", counts_->merges.load());
        print("merge_seconds", double(counts_->merge_time) / 1e9);
        print("merged_bytes", counts_->merged_bytes.load());
        print("sorted_bytes", counts_->sorted_bytes.load());
    }

private:
    std::shared_ptr<Counts> counts_ = std::make_shared<Counts>();
    std::unique_ptr<ostore::MetadataStore> store_;
};

class RocksDb : public Engine {
public:
    RocksDb(const std::string& path, bool matched) {
        rocksdb::Options options;
        options.create_if_missing = true;
        options.statistics = rocksdb::CreateDBStatistics();
        if (matched) {
            options.write_buffer_size = ostore::MetadataStore::kDefaultLogLimit;
            options.compaction_style = rocksdb::kCompactionStyleUniversal;
            options.compression = rocksdb::kNoCompression;
            options.use_fsync = true;
        }
        rocksdb::DB* db = nullptr;
        must(rocksdb::DB::Open(options, path, &db));
        db_.reset(db);
        statistics_ = options.statistics;
    }
    ~RocksDb() override { must(db_->Close()); }

    void put(const std::string& name, const std::string& value) override {
        rocksdb::WriteOptions options;
        options.sync = !loading_;
        must(db_->Put(options, name, value));
    }
    std::optional<std::string> get(const std::string& name) override {
        std::string value;
        auto status = db_->Get(rocksdb::ReadOptions(), name, &value);
        if (status.IsNotFound()) return std::nullopt;
        must(status);
        return value;
    }
    void finish_loading() override {
        must(db_->SyncWAL());
        must(db_->WaitForCompact(rocksdb::WaitForCompactOptions()));
        ::sync();
    }
    void start_counting() override {
        loading_ = false;
        must(statistics_->Reset());
    }
    void print_counts(std::uint64_t writes) override {
        auto count = [&](std::uint32_t ticker) { return statistics_->getTickerCount(ticker); };
        const auto flushes = count(rocksdb::WAL_FILE_SYNCED);
        rocksdb::HistogramData flush_time;
        statistics_->histogramData(rocksdb::WAL_FILE_SYNC_MICROS, &flush_time);
        print("log_flushes", flushes);
        print("writes_per_flush", double(writes) / double(std::max<std::uint64_t>(1, flushes)));
        print("log_flush_mean_us", flush_time.average);
        print("merged_bytes", count(rocksdb::COMPACT_WRITE_BYTES));
        print("sorted_bytes",
              count(rocksdb::COMPACT_WRITE_BYTES) + count(rocksdb::FLUSH_WRITE_BYTES));
        print("stall_seconds", double(count(rocksdb::STALL_MICROS)) / 1e6);
    }

private:
    std::unique_ptr<rocksdb::DB> db_;
    std::shared_ptr<rocksdb::Statistics> statistics_;
    std::atomic<bool> loading_ = true;
};

std::unique_ptr<Engine> open_engine(const std::string& engine, const std::string& path) {
    if (engine == "ours") return std::make_unique<Ours>(path);
    if (engine == "rocksdb-matched") return std::make_unique<RocksDb>(path, true);
    if (engine == "rocksdb-default") return std::make_unique<RocksDb>(path, false);
    stop("unknown engine " + engine);
}

// ---- Measuring

struct Request {
    Nanoseconds done;  // since the start
    Nanoseconds latency;
};

void print_latency(const std::string& name, std::vector<Request>& requests) {
    print(name + "_count", requests.size());
    if (requests.empty()) return;
    std::ranges::sort(requests, {}, &Request::latency);
    auto at = [&](double share) {
        auto index = static_cast<std::size_t>(share * double(requests.size()));
        return double(requests[std::min(index, requests.size() - 1)].latency) / 1e3;
    };
    print(name + "_p50_us", at(0.50));
    print(name + "_p99_us", at(0.99));
    print(name + "_p999_us", at(0.999));
    print(name + "_max_us", at(1.0));
}

void write_seconds(const std::string& path, const std::vector<Request>& requests) {
    std::map<Nanoseconds, std::pair<std::uint64_t, Nanoseconds>> seconds;
    for (const Request& request : requests) {
        auto& [count, slowest] = seconds[request.done / 1'000'000'000];
        ++count;
        slowest = std::max(slowest, request.latency);
    }
    std::ofstream file(path);
    file << "second,count,slowest_us\n";
    for (const auto& [second, values] : seconds) {
        file << second << ',' << values.first << ',' << values.second / 1000 << '\n';
    }
    if (!file.flush()) stop("cannot write " + path);
}

// Bytes this process caused to be written to the disk.
std::uint64_t disk_bytes() {
    std::ifstream io("/proc/self/io");
    std::string name;
    std::uint64_t value = 0;
    while (io >> name >> value) {
        if (name == "write_bytes:") return value;
    }
    stop("cannot read /proc/self/io");
}

// Calls work(k) from several threads for k = 0, 1, 2 and so on, without gaps. Returns when each
// call was done and how long it took.
//
// Without a rate, it stops after `seconds`. With one, call k is due at k / rate, and every call due
// within `seconds` is made, however late. But after twice `seconds` it gives up.
std::vector<Request> repeat(int threads, double seconds, double rate, Clock::time_point start,
                            const std::function<void(std::uint64_t)>& work) {
    const double limit = seconds * (rate > 0 ? 2e9 : 1e9);
    std::atomic<std::uint64_t> next = 0;
    std::vector<std::vector<Request>> requests(static_cast<std::size_t>(threads));
    {
        std::vector<std::jthread> pool;
        for (auto& mine : requests) {
            pool.emplace_back([&] {
                // Check the time before taking a number, because each number taken must be used.
                while (double(since(start)) < limit) {
                    const std::uint64_t k = next++;
                    auto from = Clock::now();
                    if (rate > 0) {
                        const double due = double(k) / rate;
                        if (due >= seconds) return;
                        from = start + std::chrono::nanoseconds(Nanoseconds(due * 1e9));
                        std::this_thread::sleep_until(from);
                    }
                    work(k);
                    mine.push_back({since(start), since(from)});
                }
            });
        }
    }
    std::vector<Request> all;
    for (const auto& mine : requests) all.insert(all.end(), mine.begin(), mine.end());
    return all;
}

void measure_disk(const std::string& path, const std::string& output, double seconds) {
    auto directory = must(ostore::open_directory(path));
    auto file = must(directory->create("disk"));
    const std::vector<std::byte> bytes(kValueSize, std::byte{1});
    auto requests = repeat(1, seconds, 0, Clock::now(), [&](std::uint64_t) {
        must(file->append(bytes));
        must(file->flush());
    });
    print("flushes_per_second", double(requests.size()) / seconds);
    write_seconds(output, requests);
    print_latency("flush", requests);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 4) stop("usage: metadata_bench ENGINE DIRECTORY OUTPUT names= seconds= clients= rate=");
    const std::string engine_name = argv[1], path = argv[2], output = argv[3];
    std::map<std::string, double> settings = {
        {"names", 1e6}, {"seconds", 60}, {"clients", 1}, {"rate", 0}};
    for (int i = 4; i < argc; ++i) {
        const std::string setting = argv[i];
        const auto equals = setting.find('=');
        const auto found = settings.find(setting.substr(0, equals));
        if (equals == std::string::npos || found == settings.end()) {
            stop("unknown setting " + setting);
        }
        found->second = std::stod(setting.substr(equals + 1));
    }
    const auto names = static_cast<std::uint64_t>(settings["names"]);
    const double seconds = settings["seconds"], rate = settings["rate"];
    const int clients = static_cast<int>(settings["clients"]);

    if (!std::filesystem::create_directory(path)) stop(path + " exists already");
    ::prctl(PR_SET_TIMERSLACK, 1);  // wake up on time. New threads inherit it.
    print("engine", engine_name);
    print("rocksdb_version", rocksdb::GetRocksVersionAsString());
    for (const auto& [name, value] : settings) print(name, value);

    if (engine_name == "disk") {
        measure_disk(path, output, seconds);
        return 0;
    }

    auto engine = open_engine(engine_name, path);
    const auto loading = Clock::now();
    for (std::uint64_t i = 0; i < names; ++i) engine->put(name_of(i), value_of(i, true));
    engine->finish_loading();
    print("load_seconds", double(since(loading)) / 1e9);

    engine->start_counting();
    const auto disk_before = disk_bytes();
    std::atomic<std::uint64_t> wrong = 0;
    const auto start = Clock::now() + std::chrono::milliseconds(rate > 0 ? 100 : 0);

    std::vector<Request> gets;
    std::jthread reader;
    if (rate > 0) {
        reader = std::jthread([&] {
            gets = repeat(clients, seconds, rate, start, [&](std::uint64_t k) {
                const std::uint64_t i = mix(k) % names;
                if (engine->get(name_of(i)) != value_of(i, true)) ++wrong;
            });
        });
    }
    // Every PUT uses a new name. Its first write is the "not ready" note.
    auto puts = repeat(clients, seconds, rate, start, [&](std::uint64_t k) {
        const std::uint64_t i = names + k;
        const std::string name = name_of(i);
        engine->put(name, value_of(i, false));
        engine->put(name, value_of(i, true));
    });
    if (reader.joinable()) reader.join();

    Nanoseconds last = 0;
    for (const Request& put : puts) last = std::max(last, put.done);
    print("puts_per_second", double(puts.size()) / (double(last) / 1e9));
    if (rate > 0) {
        const auto due = static_cast<std::uint64_t>(rate * seconds);
        print("puts_not_sent", due - puts.size());
        print("gets_not_sent", due - gets.size());
        print("finished_after_seconds", double(last) / 1e9);
    }
    write_seconds(output, puts);
    print_latency("put", puts);
    print_latency("get", gets);
    print("disk_bytes", disk_bytes() - disk_before);
    engine->print_counts(2 * puts.size());
    print("wrong_gets", wrong.load());

    // Not a power failure: this finds writes the engine lost, not ones the disk would lose.
    engine.reset();
    engine = open_engine(engine_name, path);
    std::uint64_t lost = 0;
    for (std::uint64_t i = 0; i < names + puts.size(); ++i) {
        if (engine->get(name_of(i)) != value_of(i, true)) ++lost;
    }
    print("lost_after_reopening", lost);
    return wrong + lost == 0 ? 0 : 1;
}
