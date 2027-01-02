#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include "data/error.h"
#include "store/object_store.h"

namespace ostore::http {

// Serves the objects of a store over HTTP: PUT and GET of /<name>. Every request must be
// signed with the server's key. Nothing is encrypted, so others on the network can read the objects.
class Server {
public:
    struct Options {
        std::string address = "127.0.0.1";
        std::uint16_t port = 0;    // 0 means any free port
        // The only key that requests may be signed with. There is no default.
        std::string access_key_id;
        std::string secret_access_key;
        // Threads that wait for the store. PUTs and GETs have their own, so that a slow disk cannot
        // make either use up the threads of the other.
        std::size_t put_workers = 64;
        std::size_t get_workers = 64;
        // The most that request bodies may use together. A request counts with the size it
        // announces, from before its body is read until the store is done with it.
        std::uint64_t body_memory = std::uint64_t{1} << 30;
        // How long a PUT may wait for some of that memory before it is refused. This should be less
        // than its client waits for an answer.
        std::chrono::milliseconds memory_wait = std::chrono::milliseconds(500);
        // A client that sends or takes no bytes for this long is disconnected.
        std::chrono::milliseconds idle_limit = std::chrono::seconds(20);
    };

    // The store must outlive the server.
    [[nodiscard]] static data::Result<std::unique_ptr<Server>> start(store::ObjectStore& store,
                                                                     const Options& options);
    // Takes no new requests. Requests that the store is working on are finished and answered.
    ~Server();

    [[nodiscard]] std::uint16_t port() const;

private:
    class Impl;
    explicit Server(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

}  // namespace ostore::http
