// The server, with flushes of data files that can be stalled. For measuring what clients do when
// the disk pauses.
//   stall_server DIRECTORY PORT BODY_MEMORY_MIB STALL_MS WAIT_MS
// WAIT_MS is how long a PUT may wait for body memory. SIGUSR1 starts a stall of STALL_MS. SIGTERM and SIGINT stop the server.

#include <pthread.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <print>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "data/file.h"
#include "http/server.h"
#include "store/object_store.h"

namespace {

using namespace ostore;
using Clock = std::chrono::steady_clock;

std::atomic<Clock::time_point> stall_end{Clock::time_point{}};

// Passes everything on to the real file, but a flush that starts during a stall waits for its end.
class StallingFile : public data::File {
public:
    explicit StallingFile(std::unique_ptr<data::File> file) : file_(std::move(file)) {}
    data::Result<void> write_at(std::uint64_t offset, std::span<const std::byte> bytes) override {
        return file_->write_at(offset, bytes);
    }
    data::Result<std::vector<std::byte>> read(std::uint64_t offset, std::size_t size) override {
        return file_->read(offset, size);
    }
    data::Result<std::uint64_t> size() override { return file_->size(); }
    data::Result<void> flush() override {
        std::this_thread::sleep_until(stall_end.load());
        return file_->flush();
    }

private:
    std::unique_ptr<data::File> file_;
};

// Seconds since 1970, to compare with the times of tcpdump.
double now() {
    return std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch())
        .count();
}

}  // namespace

int main(int argc, char** argv) {
    const char* const id = std::getenv("OSTORE_ACCESS_KEY_ID");
    const char* const secret = std::getenv("OSTORE_SECRET_ACCESS_KEY");
    if (argc != 6 || id == nullptr || secret == nullptr) {
        std::println(stderr, "usage: stall_server DIRECTORY PORT BODY_MEMORY_MIB STALL_MS WAIT_MS, "
                             "with OSTORE_ACCESS_KEY_ID and OSTORE_SECRET_ACCESS_KEY set");
        return 2;
    }
    const std::chrono::milliseconds stall(std::stoll(argv[4]));

    // Blocked before any thread starts, because threads inherit this.
    sigset_t signals;
    sigemptyset(&signals);
    for (const int signal : {SIGUSR1, SIGTERM, SIGINT}) sigaddset(&signals, signal);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    store::ObjectStore::System system;
    system.create_file = [](const std::string& directory, const std::string& name)
        -> data::Result<std::unique_ptr<data::File>> {
        auto file = data::create_file(directory, name);
        if (!file) return file;
        return std::make_unique<StallingFile>(std::move(*file));
    };
    const auto store = store::ObjectStore::open(argv[1], system);
    if (!store) {
        std::println(stderr, "cannot open the store: {}", store.error().message);
        return 1;
    }
    http::Server::Options options;
    options.address = "0.0.0.0";
    options.port = static_cast<std::uint16_t>(std::stoul(argv[2]));
    options.body_memory = std::stoull(argv[3]) << 20;
    options.memory_wait = std::chrono::milliseconds(std::stoll(argv[5]));
    options.access_key_id = id;
    options.secret_access_key = secret;
    const auto server = http::Server::start(**store, options);
    if (!server) {
        std::println(stderr, "cannot start the server: {}", server.error().message);
        return 1;
    }
    std::println("listening on {}", (*server)->port());
    std::fflush(stdout);

    int signal = 0;
    while (sigwait(&signals, &signal) == 0 && signal == SIGUSR1) {
        stall_end = Clock::now() + stall;
        std::println("{:.3f} stall of {} ms", now(), stall.count());
        std::fflush(stdout);
    }
    return 0;
}
