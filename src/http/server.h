#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include "data/error.h"
#include "store/object_store.h"

namespace ostore::http {

// Serves the objects of a store over HTTP: PUT and GET of /<name>. It does not check who sends a
// request, so only programs on the same machine may reach it.
class Server {
public:
    struct Options {
        std::string address = "127.0.0.1";
        std::uint16_t port = 0;    // 0 means any free port
        std::size_t workers = 64;  // threads that wait for the store
        // The most that request bodies may use together. A request counts with the size it
        // announces, from before its body is read until the store is done with it.
        std::uint64_t body_memory = std::uint64_t{1} << 30;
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
