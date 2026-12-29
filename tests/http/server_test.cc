#include "http/server.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <boost/beast/http.hpp>
#include <chrono>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <optional>
#include <string>
#include <thread>

#include "../data/simulated_file.h"
#include "store/object_store.h"

namespace {

namespace beast_http = boost::beast::http;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
using ostore::data::File;
using ostore::data::Result;
using ostore::http::Server;
using ostore::store::ObjectStore;

bool until(const std::function<bool()>& condition) {
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!condition()) {
        if (std::chrono::steady_clock::now() > deadline) return false;
        std::this_thread::sleep_for(5ms);
    }
    return true;
}

std::string put_head(const std::string& path, std::size_t size) {
    return "PUT " + path + " HTTP/1.1\r\nHost: test\r\nContent-Length: " + std::to_string(size) +
           "\r\n\r\n";
}
std::string put_request(const std::string& path, const std::string& body) {
    return put_head(path, body.size()) + body;
}
std::string get_request(const std::string& path) {
    return "GET " + path + " HTTP/1.1\r\nHost: test\r\n\r\n";
}

struct Response {
    unsigned status;
    std::string body;
};

// One connection, using plain sockets so that a test decides exactly which bytes are sent when.
class Client {
public:
    explicit Client(std::uint16_t port) : socket_(::socket(AF_INET, SOCK_STREAM, 0)) {
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(port);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        const int on = 1;
        ::setsockopt(socket_, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
        connected_ = ::connect(socket_, reinterpret_cast<sockaddr*>(&address), sizeof address) == 0;
    }
    ~Client() { close(); }
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    bool connected() const { return connected_; }

    bool send(std::string_view bytes) {
        while (!bytes.empty()) {
            const auto sent = ::send(socket_, bytes.data(), bytes.size(), MSG_NOSIGNAL);
            if (sent <= 0) return false;
            bytes.remove_prefix(static_cast<std::size_t>(sent));
        }
        return true;
    }
    // Nothing if the server closed the connection, or took too long.
    std::optional<Response> receive(std::chrono::milliseconds limit = 10s) {
        beast_http::response_parser<beast_http::string_body> parser;
        parser.body_limit(boost::none);
        parser.eager(true);
        while (!parser.is_done()) {
            if (!received_.empty()) {
                boost::system::error_code error;
                const auto used = parser.put(boost::asio::buffer(received_), error);
                received_.erase(0, used);
                if (error && error != beast_http::error::need_more) return std::nullopt;
                if (parser.is_done() || used > 0) continue;
            }
            if (read_more(limit) <= 0) return std::nullopt;
        }
        return Response{parser.get().result_int(), parser.get().body()};
    }
    // Whether the server closes the connection without sending anything else.
    bool is_closed_by_server() {
        const auto got = read_more(10s);
        return got == 0 || (got < 0 && errno == ECONNRESET);
    }
    std::optional<Response> request(const std::string& bytes) {
        send(bytes);
        return receive();
    }
    void close() {
        if (socket_ >= 0) ::close(socket_);
        socket_ = -1;
    }
    // Makes the server's next write to this connection fail.
    void reset() {
        const linger now{1, 0};
        ::setsockopt(socket_, SOL_SOCKET, SO_LINGER, &now, sizeof now);
        close();
    }

private:
    ssize_t read_more(std::chrono::milliseconds limit) {
        const timeval time{limit.count() / 1000, (limit.count() % 1000) * 1000};
        ::setsockopt(socket_, SOL_SOCKET, SO_RCVTIMEO, &time, sizeof time);
        char bytes[65536];
        const auto got = ::recv(socket_, bytes, sizeof bytes, 0);
        if (got > 0) received_.append(bytes, static_cast<std::size_t>(got));
        return got;
    }

    int socket_;
    bool connected_ = false;
    std::string received_;
};

class ServerTest : public testing::Test {
protected:
    void SetUp() override {
        std::string pattern = testing::TempDir() + "/http-XXXXXX";
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        directory = pattern;
        ObjectStore::System system;
        system.used_share = [](const std::string&) -> Result<double> { return 0.0; };
        system.create_file = [this](const std::string& in,
                                    const std::string& name) -> Result<std::unique_ptr<File>> {
            // The store finds its files by listing the directory.
            if (auto made = ostore::data::create_file(in, name); !made) return made;
            return std::make_unique<SimulatedFile>(disk);
        };
        auto opened = ObjectStore::open(directory, system);
        ASSERT_TRUE(opened) << opened.error().message;
        store = std::move(*opened);
    }
    void TearDown() override {
        disk.allow_flushes(SimulatedDisk::kNever);
        server.reset();
        store.reset();
        if (!directory.empty()) fs::remove_all(directory);
    }

    void start() {
        auto started = Server::start(*store, options);
        ASSERT_TRUE(started) << started.error().message;
        server = std::move(*started);
        ASSERT_TRUE(Client(server->port()).connected());
    }
    // Sends one request on its own connection. Returns the status, or 0 without a response.
    unsigned status_of(const std::string& request) {
        const auto response = Client(server->port()).request(request);
        return response ? response->status : 0;
    }
    void pause_flushes() { disk.allow_flushes(disk.flushes_started()); }
    void release_flushes() { disk.allow_flushes(SimulatedDisk::kNever); }
    // Sends a PUT, and returns once the store is waiting for the disk.
    void put_until_flush(Client& client, const std::string& path, const std::string& body) {
        const auto before = disk.flushes_started();
        ASSERT_TRUE(client.send(put_request(path, body)));
        ASSERT_TRUE(until([&] { return disk.flushes_started() > before; }));
    }

    fs::path directory;
    SimulatedDisk disk;  // the store makes one data file in these tests
    std::unique_ptr<ObjectStore> store;
    Server::Options options;
    std::unique_ptr<Server> server;
};

TEST_F(ServerTest, GetReturnsWhatWasPut) {
    ASSERT_NO_FATAL_FAILURE(start());
    std::string large(5'000'000, 'x');
    for (std::size_t i = 0; i < large.size(); ++i) large[i] = static_cast<char>(i * 31 % 251);
    for (const auto& body : {std::string("hello"), std::string(), large}) {
        EXPECT_EQ(status_of(put_request("/bucket/x", body)), 200U);
        const auto got = Client(server->port()).request(get_request("/bucket/x"));
        ASSERT_TRUE(got);
        EXPECT_EQ(got->status, 200U);
        EXPECT_TRUE(got->body == body);
    }
    EXPECT_EQ(status_of(get_request("/bucket/unknown")), 404U);
}

TEST_F(ServerTest, EscapedCharactersInANameAreDecoded) {
    ASSERT_NO_FATAL_FAILURE(start());
    EXPECT_EQ(status_of(put_request("/bucket/a%20b%2Fc", "hello")), 200U);
    EXPECT_TRUE(store->get("bucket/a b/c").value().has_value());
    EXPECT_EQ(status_of(get_request("/bucket/%61%20b/c")), 200U);
    EXPECT_EQ(status_of(get_request("/bucket/a%2")), 400U);
    EXPECT_EQ(status_of(get_request("/bucket/a%zz")), 400U);
    EXPECT_EQ(status_of(get_request("/")), 400U);
}

// Storing these as plain objects would return success for something the client did not ask for.
TEST_F(ServerTest, RequestsThatAreNotSupportedYetAreRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    EXPECT_EQ(status_of(put_request("/bucket/x?partNumber=1&uploadId=2", "hello")), 501U);
    EXPECT_EQ(status_of("PUT /bucket/x HTTP/1.1\r\nHost: test\r\nContent-Encoding: aws-chunked\r\n"
                        "Content-Length: 5\r\n\r\nhello"),
              501U);
    EXPECT_EQ(status_of("DELETE /bucket/x HTTP/1.1\r\nHost: test\r\n\r\n"), 501U);
    EXPECT_EQ(status_of("PUT /bucket/x HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n"
                        "5\r\nhello\r\n0\r\n\r\n"),
              411U);
    EXPECT_EQ(status_of("nonsense\r\n\r\n"), 400U);
    EXPECT_EQ(status_of(get_request("/bucket/x")), 404U);
}

TEST_F(ServerTest, RequestsCanArriveOneByteAtATime) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    for (const char byte : put_request("/bucket/x", "hello")) ASSERT_TRUE(client.send({&byte, 1}));
    auto response = client.receive();
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 200U);
    for (const char byte : get_request("/bucket/x")) ASSERT_TRUE(client.send({&byte, 1}));
    response = client.receive();
    ASSERT_TRUE(response);
    EXPECT_EQ(response->body, "hello");
}

TEST_F(ServerTest, OneConnectionCanSendManyRequests) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    // All at once, without waiting for responses.
    std::string requests;
    for (const std::string name : {"a", "b", "c"}) {
        requests += put_request("/bucket/" + name, "object " + name);
    }
    requests += get_request("/bucket/unknown");
    for (const std::string name : {"c", "a", "b"}) requests += get_request("/bucket/" + name);
    ASSERT_TRUE(client.send(requests));
    for (const unsigned status : {200U, 200U, 200U, 404U}) {
        const auto response = client.receive();
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, status);
    }
    for (const std::string body : {"object c", "object a", "object b"}) {
        const auto response = client.receive();
        ASSERT_TRUE(response);
        EXPECT_EQ(response->body, body);
    }
}

TEST_F(ServerTest, GetIsAnsweredWhileAPutWaitsForTheDisk) {
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello")), 200U);
    pause_flushes();
    Client writer(server->port());
    ASSERT_NO_FATAL_FAILURE(put_until_flush(writer, "/bucket/y", "slow"));
    EXPECT_EQ(status_of(get_request("/bucket/x")), 200U);
    release_flushes();
    const auto response = writer.receive();
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 200U);
}

TEST_F(ServerTest, SuccessIsSentOnlyAfterTheObjectIsSaved) {
    ASSERT_NO_FATAL_FAILURE(start());
    pause_flushes();
    Client client(server->port());
    ASSERT_NO_FATAL_FAILURE(put_until_flush(client, "/bucket/x", "hello"));
    EXPECT_FALSE(client.receive(300ms));
    release_flushes();
    const auto response = client.receive();
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 200U);

    disk.fail_flush(disk.flushes_started() + 1);
    EXPECT_EQ(status_of(put_request("/bucket/y", "hello")), 500U);
}

TEST_F(ServerTest, PutThatDoesNotFitInMemoryIsRefusedUntilItDoes) {
    options.body_memory = 10'000;
    ASSERT_NO_FATAL_FAILURE(start());
    const std::string body(8'000, 'x');
    Client first(server->port());
    // Only announced: none of the body is sent yet.
    ASSERT_TRUE(first.send(put_head("/bucket/first", body.size())));
    ASSERT_TRUE(until([&] { return status_of(put_request("/bucket/probe", body)) == 503; }));
    EXPECT_EQ(status_of(put_request("/bucket/second", body)), 503U);
    EXPECT_EQ(status_of(get_request("/bucket/second")), 404U);
    EXPECT_EQ(status_of(put_request("/bucket/small", "fits")), 200U);

    const auto response = first.request(body);
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 200U);
    EXPECT_EQ(status_of(put_request("/bucket/second", body)), 200U);
    // This can never fit, so trying again would not help.
    EXPECT_EQ(status_of(put_request("/bucket/large", std::string(10'001, 'x'))), 400U);
}

// More than the network holds, so the client is still sending when the server refuses.
TEST_F(ServerTest, RefusedClientGetsTheReasonEvenWithALargeBody) {
    options.body_memory = 10'000;
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    // Many clients give up without reading the response if they cannot send their request.
    EXPECT_TRUE(client.send(put_request("/bucket/x", std::string(20'000'000, 'x'))));
    const auto response = client.receive();
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 400U);
}

TEST_F(ServerTest, SilentClientIsDisconnectedAndItsMemoryIsFreed) {
    options.body_memory = 10'000;
    options.idle_limit = 1s;
    ASSERT_NO_FATAL_FAILURE(start());
    const std::string body(8'000, 'x');
    Client silent(server->port());
    ASSERT_TRUE(silent.send(put_head("/bucket/silent", body.size()) + "some"));
    Client silent_in_headers(server->port());
    ASSERT_TRUE(silent_in_headers.send("PUT /buck"));
    EXPECT_TRUE(silent.is_closed_by_server());
    EXPECT_TRUE(silent_in_headers.is_closed_by_server());
    EXPECT_EQ(status_of(put_request("/bucket/x", body)), 200U);
}

TEST_F(ServerTest, SlowClientThatKeepsSendingIsNotDisconnected) {
    options.idle_limit = 1s;
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    // The headers and the body each take longer than the limit.
    const auto head = put_head("/bucket/x", 15);
    const auto step = head.size() / 15 + 1;
    for (std::size_t at = 0; at < head.size(); at += step) {
        ASSERT_TRUE(client.send(std::string_view(head).substr(at, step)));
        std::this_thread::sleep_for(100ms);
    }
    for (int i = 0; i < 15; ++i) {
        ASSERT_TRUE(client.send("x"));
        std::this_thread::sleep_for(100ms);
    }
    const auto response = client.receive();
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 200U);
}

TEST_F(ServerTest, ClientThatLeavesDuringItsBodyStoresNothing) {
    options.body_memory = 10'000;
    ASSERT_NO_FATAL_FAILURE(start());
    const std::string body(8'000, 'x');
    Client client(server->port());
    ASSERT_TRUE(client.send(put_head("/bucket/x", body.size()) + body.substr(0, 4'000)));
    ASSERT_TRUE(until([&] { return status_of(put_request("/bucket/probe", body)) == 503; }));
    client.close();
    // Its memory is free again, so the server has noticed.
    ASSERT_TRUE(until([&] { return status_of(put_request("/bucket/probe", body)) == 200; }));
    EXPECT_EQ(status_of(get_request("/bucket/x")), 404U);
}

TEST_F(ServerTest, ClientMayLeaveWhileItsObjectIsSaved) {
    ASSERT_NO_FATAL_FAILURE(start());
    pause_flushes();
    Client client(server->port());
    ASSERT_NO_FATAL_FAILURE(put_until_flush(client, "/bucket/x", "hello"));
    client.reset();
    std::this_thread::sleep_for(50ms);
    release_flushes();
    EXPECT_TRUE(until([&] { return status_of(get_request("/bucket/x")) == 200; }));
    EXPECT_EQ(status_of(put_request("/bucket/y", "hello")), 200U);
}

TEST_F(ServerTest, StoppingFinishesPutsThatAreRunning) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client idle(server->port());
    ASSERT_TRUE(idle.request(get_request("/bucket/x")));
    pause_flushes();
    Client client(server->port());
    ASSERT_NO_FATAL_FAILURE(put_until_flush(client, "/bucket/x", "hello"));
    auto stopped = std::async(std::launch::async, [&] { server.reset(); });
    // Connections without a running request do not hold it up.
    EXPECT_TRUE(idle.is_closed_by_server());
    EXPECT_EQ(stopped.wait_for(200ms), std::future_status::timeout);
    release_flushes();
    const auto response = client.receive();
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 200U);
    EXPECT_EQ(stopped.wait_for(10s), std::future_status::ready);
    EXPECT_TRUE(store->get("bucket/x").value().has_value());
}

}  // namespace
