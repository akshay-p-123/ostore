// Measures what a PUT worker of the HTTP server spends its time on, without HTTP or a network.
//
//   put_bench put DIRECTORY OUTPUT [rate= seconds= warmup= threads= size= timing=]
//   put_bench disk DIRECTORY OUTPUT [seconds= threads= size=]
//
// "put" does the work of a PUT worker: SHA-256, MD5 and ObjectStore::put. PUTs are due at fixed
// times, and latency counts from then, so that a stall is not hidden by PUTs that started late.
// "disk" only writes and flushes, with one file per thread, as fast as it can.
//
// DIRECTORY must not exist yet. Prints one "name value" pair per line. OUTPUT gets one line per
// PUT, or per write and flush. timing=0 leaves out the clocks inside a PUT, to see what they cost.

#include <fcntl.h>
#include <openssl/evp.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "data/file.h"
#include "http/digest.h"
#include "store/object_store.h"

namespace {

using Clock = std::chrono::steady_clock;
using Nanoseconds = std::int64_t;
using Bytes = std::vector<std::byte>;
namespace data = ostore::data;
using ostore::store::ObjectStore;

[[noreturn]] void stop(const std::string& message) {
    std::cerr << "put_bench: " << message << std::endl;
    std::_Exit(1);
}

template <typename T>
T must(data::Result<T> result) {
    if (!result) stop(result.error().message);
    if constexpr (!std::is_void_v<T>) return std::move(*result);
}

void print(const std::string& name, const auto& value) {
    std::cout << name << ' ' << value << '\n';
}

Nanoseconds since(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
}

// ---- Time of the calling thread

Nanoseconds cpu_time() {
    timespec time{};
    if (::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &time) != 0) stop("clock_gettime failed");
    return time.tv_sec * 1'000'000'000 + time.tv_nsec;
}

struct Usage {
    Nanoseconds user, system;  // Linux estimates this split, so only use sums over many PUTs
    Nanoseconds ready;         // could have run, but no CPU was free
};

Usage usage() {
    thread_local const int file = ::open("/proc/thread-self/schedstat", O_RDONLY | O_CLOEXEC);
    char text[128] = {};
    if (file < 0 || ::pread(file, text, sizeof text - 1, 0) <= 0) stop("cannot read schedstat");
    long long on_cpu = 0, ready = 0;
    if (std::sscanf(text, "%lld %lld", &on_cpu, &ready) != 2) stop("cannot understand schedstat");
    rusage used{};
    if (::getrusage(RUSAGE_THREAD, &used) != 0) stop("getrusage failed");
    const auto nanoseconds = [](const timeval& time) {
        return Nanoseconds{time.tv_sec} * 1'000'000'000 + Nanoseconds{time.tv_usec} * 1'000;
    };
    return {nanoseconds(used.ru_utime), nanoseconds(used.ru_stime), ready};
}

struct Step {
    Nanoseconds elapsed = 0, cpu = 0;
};

struct Put {
    Nanoseconds due = 0, began = 0, ended = 0;  // since the start
    Step sha256 = {}, md5 = {}, store = {}, write = {}, flush = {};  // store has the last two in it
    Usage used = {};
};

// The PUT that this thread is working on, if its steps are timed.
thread_local Put* current = nullptr;

auto timed(Step Put::* step, const auto& work) {
    if (current == nullptr) return work();
    const auto start = Clock::now();
    const auto cpu = cpu_time();
    auto result = work();
    (current->*step).cpu += cpu_time() - cpu;
    (current->*step).elapsed += since(start);
    return result;
}

std::atomic<std::uint64_t> flushes = 0;

// Times the writes and flushes of the store's data files.
class TimedFile : public data::File {
public:
    explicit TimedFile(std::unique_ptr<data::File> file) : file_(std::move(file)) {}
    data::Result<void> write_at(std::uint64_t offset, std::span<const std::byte> bytes) override {
        return timed(&Put::write, [&] { return file_->write_at(offset, bytes); });
    }
    data::Result<Bytes> read(std::uint64_t offset, std::size_t size) override {
        return file_->read(offset, size);
    }
    data::Result<std::uint64_t> size() override { return file_->size(); }
    data::Result<void> flush() override {
        ++flushes;
        return timed(&Put::flush, [&] { return file_->flush(); });
    }

private:
    std::unique_ptr<data::File> file_;
};

// ---- Load

Bytes random_bytes(std::size_t size) {
    std::mt19937_64 random(1);
    Bytes bytes(size);
    for (std::size_t i = 0; i < size; i += sizeof(std::uint64_t)) {
        const std::uint64_t word = random();
        std::memcpy(bytes.data() + i, &word, std::min(sizeof word, size - i));
    }
    return bytes;
}

// Makes the bytes of each object different.
void stamp(Bytes& bytes, std::uint64_t number) {
    std::memcpy(bytes.data(), &number, sizeof number);
}

std::string name_of(std::uint64_t number) { return "bench/" + std::to_string(number); }

double percentile(std::vector<Nanoseconds> values, double share) {
    if (values.empty()) return 0;
    const auto index =
        std::min(values.size() - 1, static_cast<std::size_t>(share * double(values.size())));
    std::ranges::nth_element(values, values.begin() + static_cast<std::ptrdiff_t>(index));
    return double(values[index]) / 1e6;
}

void print_times(const std::string& name, const std::vector<Nanoseconds>& values) {
    print(name + "_p50_ms", percentile(values, 0.5));
    print(name + "_p99_ms", percentile(values, 0.99));
    print(name + "_max_ms", percentile(values, 1));
}

struct Settings {
    double rate, seconds, warmup;
    std::size_t threads, size;
    bool timing;
};

void measure_puts(const std::string& directory, const std::string& output,
                  const Settings& settings) {
    ObjectStore::System system;
    system.create_file = [](const std::string& in, const std::string& name)
        -> data::Result<std::unique_ptr<data::File>> {
        auto file = data::create_file(in, name);
        if (!file) return file;
        return std::make_unique<TimedFile>(std::move(*file));
    };
    auto store = must(ObjectStore::open(directory, system));
    const auto random = random_bytes(settings.size);
    const double total = settings.warmup + settings.seconds;

    std::vector<std::vector<Put>> done(settings.threads);
    std::atomic<std::uint64_t> next = 0, busy = 0, most_busy = 0;
    std::atomic<std::uint64_t> flushes_in_warmup = 0;
    const auto start = Clock::now() + std::chrono::milliseconds(200);
    {
        std::vector<std::jthread> pool;
        for (auto& mine : done) {
            pool.emplace_back([&] {
                auto bytes = random;
                // Gives up after twice the time, if the rate is too high for this machine.
                while (double(since(start)) < total * 2e9) {
                    const auto number = next++;
                    const double due = double(number) / settings.rate;
                    if (due >= total) return;
                    Put put;
                    put.due = static_cast<Nanoseconds>(due * 1e9);
                    stamp(bytes, number);
                    std::this_thread::sleep_until(start + std::chrono::nanoseconds(put.due));
                    const bool counted = due >= settings.warmup;
                    if (!counted) flushes_in_warmup = flushes.load();

                    const auto now_busy = ++busy;
                    if (counted) {
                        auto most = most_busy.load();
                        while (now_busy > most &&
                               !most_busy.compare_exchange_weak(most, now_busy)) {
                        }
                    }
                    const auto before = settings.timing ? usage() : Usage{};
                    if (settings.timing) current = &put;
                    put.began = since(start);
                    const auto sha256 = timed(&Put::sha256, [&] {
                        return ostore::http::digest(EVP_sha256(), bytes.data(), bytes.size());
                    });
                    if (sha256.size() != 32) stop("wrong SHA-256");
                    const auto etag = timed(&Put::md5, [&] {
                        return ostore::http::hex(
                            ostore::http::digest(EVP_md5(), bytes.data(), bytes.size()));
                    });
                    must(timed(&Put::store,
                               [&] { return store->put(name_of(number), bytes, etag); }));
                    put.ended = since(start);
                    current = nullptr;
                    if (settings.timing) {
                        const auto after = usage();
                        put.used = {after.user - before.user, after.system - before.system,
                                    after.ready - before.ready};
                    }
                    --busy;
                    if (counted) mine.push_back(put);
                }
            });
        }
    }

    std::vector<Put> puts;
    for (const auto& mine : done) puts.insert(puts.end(), mine.begin(), mine.end());
    if (puts.empty()) stop("no PUT was measured");
    std::ranges::sort(puts, {}, &Put::due);
    std::ofstream file(output);
    file << "due,began,ended,sha256,sha256_cpu,md5,md5_cpu,store,store_cpu,write,write_cpu,flush,"
            "flush_cpu,user,system,ready\n";
    Put sum;
    Nanoseconds held = 0, last = 0;
    std::vector<Nanoseconds> latency, late, work;
    constexpr std::array kSteps = {&Put::sha256, &Put::md5, &Put::store, &Put::write, &Put::flush};
    for (const auto& put : puts) {
        file << put.due << ',' << put.began << ',' << put.ended;
        for (const auto step : kSteps) {
            file << ',' << (put.*step).elapsed << ',' << (put.*step).cpu;
            (sum.*step).elapsed += (put.*step).elapsed;
            (sum.*step).cpu += (put.*step).cpu;
        }
        file << ',' << put.used.user << ',' << put.used.system << ',' << put.used.ready << '\n';
        sum.used.user += put.used.user;
        sum.used.system += put.used.system;
        sum.used.ready += put.used.ready;
        held += put.ended - put.began;
        last = std::max(last, put.ended);
        latency.push_back(put.ended - put.due);
        late.push_back(put.began - put.due);
        work.push_back(put.ended - put.began);
    }
    if (!file.flush()) stop("cannot write " + output);

    const double elapsed = double(last) / 1e9 - settings.warmup;
    const auto expected = static_cast<std::uint64_t>(settings.rate * settings.seconds);
    print("puts", puts.size());
    print("puts_expected", expected);
    print("puts_per_second", double(puts.size()) / elapsed);
    print("mib_per_second", double(puts.size() * settings.size) / elapsed / 1048576);
    print_times("latency", latency);
    print_times("started_late", late);
    print_times("work", work);
    print("busy_workers_mean", double(held) / 1e9 / elapsed);
    print("busy_workers_max", most_busy.load());
    const auto counted_flushes = std::max<std::uint64_t>(1, flushes - flushes_in_warmup);
    print("puts_per_flush", double(puts.size()) / double(counted_flushes));
    if (settings.timing) {
        const auto share = [&](Nanoseconds time) { return 100 * double(time) / double(held); };
        const auto& used = sum.used;
        print("share_program_cpu", share(used.user));
        print("share_kernel_cpu", share(used.system));
        print("share_ready", share(used.ready));
        print("share_waiting", share(held - used.user - used.system - used.ready));
        const Step rest = {sum.store.elapsed - sum.write.elapsed - sum.flush.elapsed,
                           sum.store.cpu - sum.write.cpu - sum.flush.cpu};
        const std::map<std::string, Step> steps = {{"sha256", sum.sha256},
                                                   {"md5", sum.md5},
                                                   {"write", sum.write},
                                                   {"flush", sum.flush},
                                                   {"rest_of_put", rest}};
        for (const auto& [name, step] : steps) {
            print("step_" + name + "_elapsed", share(step.elapsed));
            print("step_" + name + "_cpu", share(step.cpu));
        }
    }

    if (puts.size() < expected) stop("not all PUTs were made: the rate is too high");

    // Read some back, spread over the run and after opening the store again.
    store.reset();
    store = must(ObjectStore::open(directory, {}));
    // Each thread also took one number after the last PUT.
    const auto count = next.load() - settings.threads;
    std::uint64_t checked = 0, wrong = 0;
    auto bytes = random;
    for (std::uint64_t i = 0; i < 1000; ++i) {
        const auto number = i * count / 1000;
        stamp(bytes, number);
        const auto object = must(store->get(name_of(number)));
        ++checked;
        if (!object || object->bytes != bytes) ++wrong;
    }
    print("objects_checked", checked);
    print("objects_wrong", wrong);
    if (wrong > 0) stop("objects were lost or damaged");
}

void measure_disk(const std::string& directory, const std::string& output,
                  const Settings& settings) {
    const auto bytes = random_bytes(settings.size);
    struct Write {
        Nanoseconds ended, write, flush;
    };
    std::vector<std::vector<Write>> done(settings.threads);
    const auto start = Clock::now();
    {
        std::vector<std::jthread> pool;
        for (std::size_t i = 0; i < done.size(); ++i) {
            pool.emplace_back([&, i] {
                auto file = must(data::create_file(directory, std::to_string(i)));
                std::uint64_t offset = 0;
                while (double(since(start)) < settings.seconds * 1e9) {
                    const auto began = since(start);
                    must(file->write_at(offset, bytes));
                    const auto written = since(start);
                    must(file->flush());
                    const auto ended = since(start);
                    done[i].push_back({ended, written - began, ended - written});
                    offset += bytes.size();
                }
            });
        }
    }
    const double elapsed = double(since(start)) / 1e9;
    std::ofstream file(output);
    file << "ended,write,flush\n";
    std::vector<Nanoseconds> writes, flush_times;
    for (const auto& mine : done) {
        for (const auto& [ended, write, flush] : mine) {
            file << ended << ',' << write << ',' << flush << '\n';
            writes.push_back(write);
            flush_times.push_back(flush);
        }
    }
    if (!file.flush()) stop("cannot write " + output);
    print("mib_per_second", double(writes.size() * settings.size) / elapsed / 1048576);
    print_times("write", writes);
    print_times("flush", flush_times);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 4) stop("usage: put_bench put|disk DIRECTORY OUTPUT [name=value ...]");
    const std::string kind = argv[1], directory = argv[2], output = argv[3];
    std::map<std::string, double> values = {{"rate", 1280},  {"seconds", 60},  {"warmup", 10},
                                            {"threads", 64}, {"size", 838861}, {"timing", 1}};
    for (int i = 4; i < argc; ++i) {
        const std::string setting = argv[i];
        const auto equals = setting.find('=');
        const auto found = values.find(setting.substr(0, equals));
        if (equals == std::string::npos || found == values.end()) {
            stop("unknown setting " + setting);
        }
        found->second = std::stod(setting.substr(equals + 1));
    }
    const Settings settings{values["rate"],
                            values["seconds"],
                            values["warmup"],
                            static_cast<std::size_t>(values["threads"]),
                            static_cast<std::size_t>(values["size"]),
                            values["timing"] != 0};
    if (settings.size < 8 || settings.threads < 1 || settings.rate <= 0) {
        stop("a setting is too small");
    }
    if (!std::filesystem::create_directory(directory)) stop(directory + " exists already");
    ::prctl(PR_SET_TIMERSLACK, 1);  // wake up on time. New threads inherit it.
    for (const auto& [name, value] : values) print(name, value);
    if (kind == "put") {
        measure_puts(directory, output, settings);
    } else if (kind == "disk") {
        measure_disk(directory, output, settings);
    } else {
        stop("unknown kind " + kind);
    }
}
