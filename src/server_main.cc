// Serves the objects in a directory over HTTP until it gets SIGTERM or SIGINT.

#include <pthread.h>

#include <charconv>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <optional>
#include <print>
#include <string>
#include <string_view>

#include "http/server.h"
#include "store/object_store.h"

namespace {

using ostore::http::Server;
using ostore::store::ObjectStore;

constexpr int kFailed = 1;
constexpr int kWrongSettings = 2;

constexpr std::string_view kUsage =
    "usage: ostore_server DIRECTORY [--address IP] [--port N] [--body-memory-mib N]\n"
    "The key that clients sign with is read from OSTORE_ACCESS_KEY_ID and\n"
    "OSTORE_SECRET_ACCESS_KEY. DIRECTORY must exist.";

// Returns nothing unless all of `text` is a number from `least` to `most`.
std::optional<std::uint64_t> number(std::string_view text, std::uint64_t least,
                                    std::uint64_t most) {
    std::uint64_t value = 0;
    const char* const end = text.data() + text.size();
    const auto [stopped, error] = std::from_chars(text.data(), end, value);
    if (error != std::errc{} || stopped != end || value < least || value > most) return {};
    return value;
}

// Reads a part of the key. It is not an argument, because other users can see those.
bool read_key(const char* variable, std::string& part) {
    const char* const value = std::getenv(variable);
    if (value == nullptr || *value == '\0') {
        std::println(stderr, "{} is not set", variable);
        return false;
    }
    part = value;
    return true;
}

// Prints what is wrong if it returns false.
bool read_settings(int argc, char** argv, std::string& directory, Server::Options& options) {
    if (argc < 2 || std::string_view(argv[1]).starts_with("-")) {
        std::println(stderr, "{}", kUsage);
        return false;
    }
    directory = argv[1];
    for (int i = 2; i < argc; i += 2) {
        const std::string_view name = argv[i];
        const std::string_view value = i + 1 < argc ? argv[i + 1] : "";
        bool valid = false;
        if (name == "--address") {
            options.address = value;
            valid = !value.empty();
        } else if (name == "--port") {
            const auto port = number(value, 0, std::numeric_limits<std::uint16_t>::max());
            if (port) options.port = static_cast<std::uint16_t>(*port);
            valid = port.has_value();
        } else if (name == "--body-memory-mib") {
            const auto mib = number(value, 1, std::numeric_limits<std::uint64_t>::max() >> 20);
            if (mib) options.body_memory = *mib << 20;
            valid = mib.has_value();
        }
        if (!valid) {
            std::println(stderr, "unknown option or wrong value: {} {}\n{}", name, value, kUsage);
            return false;
        }
    }
    return read_key("OSTORE_ACCESS_KEY_ID", options.access_key_id) &&
           read_key("OSTORE_SECRET_ACCESS_KEY", options.secret_access_key);
}

}  // namespace

int main(int argc, char** argv) {
    std::string directory;
    Server::Options options;
    if (!read_settings(argc, argv, directory, options)) return kWrongSettings;

    // Blocked before any thread starts, because threads inherit this. The signals then wait for
    // sigwait below instead of ending the program.
    sigset_t stop_signals;
    sigemptyset(&stop_signals);
    sigaddset(&stop_signals, SIGTERM);
    sigaddset(&stop_signals, SIGINT);
    pthread_sigmask(SIG_BLOCK, &stop_signals, nullptr);

    const auto store = ObjectStore::open(directory);
    if (!store) {
        std::println(stderr, "cannot open the store: {}", store.error().message);
        return kFailed;
    }
    if (const auto& problems = (*store)->problems(); !problems.empty()) {
        std::println(stderr, "found {} damaged or unfinished parts in the data files",
                     problems.size());
    }
    const auto server = Server::start(**store, options);
    if (!server) {
        std::println(stderr, "cannot start the server: {}", server.error().message);
        return kFailed;
    }
    std::println("listening on {}:{}", options.address, (*server)->port());
    std::fflush(stdout);

    int signal = 0;
    sigwait(&stop_signals, &signal);
    // The server is destroyed first and finishes its requests, then the store closes its files.
    return 0;
}
