#include "http/server.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <iconv.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <boost/beast/http.hpp>
#include <boost/property_tree/ptree.hpp>
#include <boost/property_tree/xml_parser.hpp>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <functional>
#include <future>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "../data/simulated_file.h"
#include "chunked_upload.h"
#include "signed_request.h"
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

// The head of a signed PUT whose body comes later, so its hash is not signed.
std::string put_head(const std::string& path, std::size_t size) {
    return sign({.method = "PUT",
                 .target = path,
                 .headers = {{"x-amz-content-sha256", kUnsignedPayload}},
                 .announced_size = size})
        .head();
}
std::string put_request(const std::string& path, const std::string& body) {
    return sign({.method = "PUT", .target = path, .body = body}).bytes();
}
std::string get_request(const std::string& path) {
    return sign({.method = "GET", .target = path}).bytes();
}
// A client can send its headers with "Expect: 100-continue", and its body once the server says 100.
Request expecting(Request request) {
    request.more_lines = "Expect: 100-continue\r\n";  // not signed, like the AWS SDK for Java
    return request;
}

struct Response {
    unsigned status;
    std::string body;
    beast_http::fields headers = {};
    std::string header(const std::string& name) const { return std::string(headers[name]); }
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
    // The response to a HEAD request has no body, whatever its headers say.
    std::optional<Response> receive(std::chrono::milliseconds limit = 10s, bool to_head = false) {
        beast_http::response_parser<beast_http::string_body> parser;
        parser.skip(to_head);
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
        return Response{parser.get().result_int(), parser.get().body(), parser.get().base()};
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
        options.access_key_id = kKeyId;
        options.secret_access_key = kSecret;
    }
    void TearDown() override {
        disk.allow_flushes(SimulatedDisk::kNever);
        disk.release_reads();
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
    bool is_stored(const std::string& name) { return store->get(name).value().has_value(); }
    // Runs curl, which signs requests with its own code. Returns the status.
    std::string curl(const std::string& arguments, const std::string& target) {
        const auto out = (directory / "curl-status").string();
        const auto command = "curl -sS --max-time 10 -o '" + (directory / "curl-body").string() +
                             "' -w '%{http_code}' --aws-sigv4 aws:amz:us-east-1:s3 --user '" +
                             kKeyId + ":" + kSecret + "' " + arguments + " 'http://127.0.0.1:" +
                             std::to_string(server->port()) + target + "' > '" + out + "'";
        if (std::system(command.c_str()) != 0) return "curl failed";
        return contents(out);
    }
    static std::string contents(const fs::path& path) {
        std::ifstream file(path, std::ios::binary);
        return {std::istreambuf_iterator<char>(file), {}};
    }
    void pause_flushes() { disk.allow_flushes(disk.flushes_started()); }
    void release_flushes() { disk.allow_flushes(SimulatedDisk::kNever); }
    // Sends a PUT, and returns once the store is waiting for the disk.
    void put_until_flush(Client& client, const std::string& path, const std::string& body) {
        const auto before = disk.flushes_started();
        ASSERT_TRUE(client.send(put_request(path, body)));
        ASSERT_TRUE(until([&] { return disk.flushes_started() > before; }));
    }

    // Sends a GET, and returns once the store is waiting for the disk.
    void get_until_read(Client& client, const std::string& path) {
        ASSERT_TRUE(client.send(get_request(path)));
        ASSERT_TRUE(until([&] { return disk.reads_waiting() > 0; }));
    }
    void expect_response(Client& client, const std::string& body) {
        const auto response = client.receive();
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, 200U);
        EXPECT_EQ(response->body, body);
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
    EXPECT_EQ(status_of(sign({.method = "PUT",
                              .target = "/bucket/x",
                              .headers = {{"content-encoding", "aws-chunked"}},
                              .body = "hello"})
                            .bytes()),
              501U);
    EXPECT_EQ(status_of(sign({.method = "DELETE", .target = "/bucket/x"}).bytes()), 501U);
    EXPECT_EQ(status_of(sign({.method = "PUT",
                              .target = "/bucket/x",
                              .headers = {{"transfer-encoding", "chunked"},
                                          {"x-amz-content-sha256", kUnsignedPayload}},
                              .body = "5\r\nhello\r\n0\r\n\r\n"})
                            .bytes()),
              411U);
    EXPECT_EQ(status_of("nonsense\r\n\r\n"), 400U);
    EXPECT_EQ(status_of(get_request("/bucket/x")), 404U);
}

// Headers that ask for a copy, or to save the object only under a condition. Storing the body anyway
// would replace an object that the client wants to keep.
TEST_F(ServerTest, CopiesAndConditionalPutsAreRefusedAndChangeNothing) {
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/x", "old")), 200U);
    const auto etag = store->get("bucket/x").value().value().etag;
    const std::vector<std::pair<std::string, std::string>> headers = {
        {"x-amz-copy-source", "/bucket/other"},
        {"if-none-match", "*"},
        {"if-match", "\"" + etag + "\""},
        {"if-match", "\"" + std::string(32, '0') + "\""},
    };
    for (const auto& header : headers) {
        SCOPED_TRACE(header.first + ": " + header.second);
        const std::string body = header.first == "x-amz-copy-source" ? "" : "new";
        for (const std::string target : {"/bucket/x", "/bucket/unknown"}) {
            const auto put =
                sign({.method = "PUT", .target = target, .headers = {header}, .body = body});
            EXPECT_EQ(status_of(put.bytes()), 501U);
            // Refused before the client is told to send its body.
            Client client(server->port());
            ASSERT_TRUE(client.send(expecting(put).head()));
            const auto response = client.receive(3s);
            ASSERT_TRUE(response);
            EXPECT_EQ(response->status, 501U);
        }
        const auto kept = Client(server->port()).request(get_request("/bucket/x"));
        ASSERT_TRUE(kept);
        EXPECT_EQ(kept->body, "old");
        EXPECT_EQ(status_of(get_request("/bucket/unknown")), 404U);
        // So that each header starts from the same state, even if the one before was not refused.
        ASSERT_TRUE(store->put("bucket/x", std::as_bytes(std::span(std::string_view("old"))), etag));
        ASSERT_TRUE(store->remove("bucket/unknown"));
    }
    EXPECT_EQ(status_of(put_request("/bucket/x", "new")), 200U);
    EXPECT_EQ(Client(server->port()).request(get_request("/bucket/x"))->body, "new");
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

TEST_F(ServerTest, GetIsAnsweredWhileEveryPutWorkerWaits) {
    options.put_workers = 1;
    options.get_workers = 1;
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello")), 200U);
    pause_flushes();
    Client running(server->port()), queued(server->port());
    ASSERT_NO_FATAL_FAILURE(put_until_flush(running, "/bucket/y", "first"));
    ASSERT_TRUE(queued.send(put_request("/bucket/z", "second")));
    std::this_thread::sleep_for(50ms);  // lets it reach the queue
    const auto got = Client(server->port()).request(get_request("/bucket/x"));
    EXPECT_TRUE(got && got->status == 200 && got->body == "hello");

    release_flushes();
    expect_response(running, "");
    expect_response(queued, "");
    EXPECT_TRUE(is_stored("bucket/y"));
    EXPECT_TRUE(is_stored("bucket/z"));
}

TEST_F(ServerTest, PutIsAnsweredWhileEveryGetWorkerWaits) {
    options.put_workers = 1;
    options.get_workers = 1;
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello")), 200U);
    ASSERT_EQ(status_of(put_request("/bucket/y", "world")), 200U);
    disk.pause_reads();
    Client running(server->port()), queued(server->port());
    ASSERT_NO_FATAL_FAILURE(get_until_read(running, "/bucket/x"));
    ASSERT_TRUE(queued.send(get_request("/bucket/y")));
    std::this_thread::sleep_for(50ms);  // lets it reach the queue
    EXPECT_EQ(status_of(put_request("/bucket/z", "new")), 200U);

    disk.release_reads();
    expect_response(running, "hello");
    expect_response(queued, "world");
    EXPECT_TRUE(is_stored("bucket/z"));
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

// In these tests, bodies may use 10,000 bytes, and one client has announced 8,000 of them.
class MemoryWaitTest : public ServerTest {
protected:
    void start_with_full_memory(std::chrono::milliseconds memory_wait) {
        options.body_memory = 10'000;
        options.memory_wait = memory_wait;
        ASSERT_NO_FATAL_FAILURE(start());
        holder = std::make_unique<Client>(server->port());
        ASSERT_NO_FATAL_FAILURE(send(*holder, put_head("/bucket/holder", large.size())));
    }
    // Returns once the server has most likely read it. The event loop has then gone round twice.
    void send(Client& client, const std::string& bytes) {
        ASSERT_TRUE(client.send(bytes));
        for (int i = 0; i < 2; ++i) ASSERT_EQ(status_of(get_request("/bucket/unknown")), 404U);
    }
    void finish_holder() {
        ASSERT_TRUE(holder->send(large));
        expect_response(*holder, "");
    }

    const std::string large = std::string(8'000, 'x');
    std::unique_ptr<Client> holder;
};

TEST_F(MemoryWaitTest, PutIsSavedOnceItsMemoryIsFree) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(10s));
    Client waiting(server->port());
    ASSERT_NO_FATAL_FAILURE(send(waiting, put_request("/bucket/x", large)));
    EXPECT_FALSE(waiting.receive(100ms));
    EXPECT_FALSE(is_stored("bucket/x"));
    finish_holder();
    expect_response(waiting, "");
    EXPECT_TRUE(is_stored("bucket/x"));
}

TEST_F(MemoryWaitTest, OnlyAsManyWaitingPutsStartAsFit) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(10s));
    Client first(server->port()), second(server->port());
    // Without its body, the first one keeps its memory once it has started.
    ASSERT_NO_FATAL_FAILURE(send(first, put_head("/bucket/first", large.size())));
    ASSERT_NO_FATAL_FAILURE(send(second, put_request("/bucket/second", large)));
    finish_holder();
    EXPECT_FALSE(second.receive(200ms));
    EXPECT_FALSE(is_stored("bucket/second"));
    ASSERT_TRUE(first.send(large));
    expect_response(first, "");
    expect_response(second, "");
}

TEST_F(MemoryWaitTest, PutIsRefusedAtTheTimeLimit) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(500ms));
    const auto began = std::chrono::steady_clock::now();
    EXPECT_EQ(status_of(put_request("/bucket/x", large)), 503U);
    const auto took = std::chrono::steady_clock::now() - began;
    EXPECT_GE(took, 500ms);
    EXPECT_LT(took, 3s);
    finish_holder();
    EXPECT_FALSE(is_stored("bucket/x"));
}

TEST_F(MemoryWaitTest, SmallPutDoesNotPassALargerOne) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(10s));
    Client first(server->port()), second(server->port());
    ASSERT_NO_FATAL_FAILURE(send(first, put_request("/bucket/large", large)));
    ASSERT_NO_FATAL_FAILURE(send(second, put_request("/bucket/small", "would fit")));
    EXPECT_FALSE(second.receive(100ms));
    EXPECT_FALSE(is_stored("bucket/small"));
    finish_holder();
    expect_response(first, "");
    expect_response(second, "");
}

TEST_F(MemoryWaitTest, RefusedPutMakesWayForThoseBehindIt) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(1s));
    Client first(server->port()), second(server->port());
    ASSERT_NO_FATAL_FAILURE(send(first, put_request("/bucket/large", large)));
    std::this_thread::sleep_for(500ms);
    ASSERT_NO_FATAL_FAILURE(send(second, put_request("/bucket/small", "fits")));
    EXPECT_FALSE(second.receive(100ms));
    const auto refused = first.receive();
    ASSERT_TRUE(refused);
    EXPECT_EQ(refused->status, 503U);
    // The holder still has its memory, so this starts only because the first one left.
    expect_response(second, "");
}

TEST_F(MemoryWaitTest, ClientThatLeavesWhileItWaitsKeepsNoMemory) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(10s));
    Client leaving(server->port()), next(server->port());
    ASSERT_NO_FATAL_FAILURE(send(leaving, put_head("/bucket/leaving", large.size())));
    leaving.close();
    ASSERT_NO_FATAL_FAILURE(send(next, put_request("/bucket/next", large)));
    EXPECT_FALSE(next.receive(100ms));
    finish_holder();
    expect_response(next, "");
    // Needs all of the memory.
    EXPECT_EQ(status_of(put_request("/bucket/all", std::string(10'000, 'x'))), 200U);
    EXPECT_FALSE(is_stored("bucket/leaving"));
}

TEST_F(MemoryWaitTest, GetsAreAnsweredWhilePutsWait) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(10s));
    ASSERT_EQ(status_of(put_request("/bucket/saved", "hello")), 200U);
    Client waiting(server->port());
    ASSERT_NO_FATAL_FAILURE(send(waiting, put_request("/bucket/x", large)));
    EXPECT_EQ(status_of(get_request("/bucket/saved")), 200U);
    EXPECT_FALSE(waiting.receive(100ms));
    finish_holder();
    expect_response(waiting, "");
}

TEST_F(MemoryWaitTest, PutThatCanNeverFitIsRefusedAtOnce) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(10s));
    const auto began = std::chrono::steady_clock::now();
    EXPECT_EQ(status_of(put_request("/bucket/x", std::string(10'001, 'x'))), 400U);
    EXPECT_LT(std::chrono::steady_clock::now() - began, 5s);
}

TEST_F(MemoryWaitTest, StoppingDoesNotWaitForPutsThatWait) {
    options.body_memory = 10'000;
    options.memory_wait = 60s;
    ASSERT_NO_FATAL_FAILURE(start());
    pause_flushes();
    Client running(server->port()), waiting(server->port()), small(server->port());
    ASSERT_NO_FATAL_FAILURE(put_until_flush(running, "/bucket/running", large));
    ASSERT_NO_FATAL_FAILURE(send(waiting, put_request("/bucket/waiting", large)));
    // Would fit as soon as the one before it leaves.
    ASSERT_NO_FATAL_FAILURE(send(small, put_request("/bucket/small", "fits")));
    auto stopped = std::async(std::launch::async, [&] { server.reset(); });
    EXPECT_EQ(stopped.wait_for(200ms), std::future_status::timeout);
    // Frees memory while the server stops, which must not start the waiting PUT.
    release_flushes();
    expect_response(running, "");
    EXPECT_EQ(stopped.wait_for(10s), std::future_status::ready);
    EXPECT_FALSE(waiting.receive());
    EXPECT_FALSE(small.receive());
    EXPECT_TRUE(is_stored("bucket/running"));
    EXPECT_FALSE(is_stored("bucket/waiting"));
    EXPECT_FALSE(is_stored("bucket/small"));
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

TEST_F(ServerTest, StoppingFinishesPutsAndGetsThatAreRunning) {
    options.put_workers = 2;
    options.get_workers = 2;
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello")), 200U);
    pause_flushes();
    disk.pause_reads();
    Client putter(server->port()), getter(server->port());
    ASSERT_NO_FATAL_FAILURE(put_until_flush(putter, "/bucket/y", "world"));
    ASSERT_NO_FATAL_FAILURE(get_until_read(getter, "/bucket/x"));
    auto stopped = std::async(std::launch::async, [&] { server.reset(); });
    EXPECT_EQ(stopped.wait_for(200ms), std::future_status::timeout);
    disk.release_reads();
    expect_response(getter, "hello");
    EXPECT_EQ(stopped.wait_for(200ms), std::future_status::timeout);
    release_flushes();
    expect_response(putter, "");
    EXPECT_EQ(stopped.wait_for(10s), std::future_status::ready);
    EXPECT_TRUE(is_stored("bucket/y"));
}

// The names cover spaces, "%", other characters that need escaping, and other languages.
const std::vector<std::string> kUnusualNames = {"a b", "100%", "a+b=c&d", "~a_b-c.d", "日本語/é"};

TEST_F(ServerTest, RequestsSignedByCurlAreAccepted) {
    ASSERT_NO_FATAL_FAILURE(start());
    const auto file = (directory / "curl-upload").string();
    std::ofstream(file) << "hello";
    // curl signs the hash of the body here, and UNSIGNED-PAYLOAD with -T.
    EXPECT_EQ(curl("-X PUT --data-binary '@" + file + "'", "/bucket/hashed"), "200");
    EXPECT_EQ(curl("-T '" + file + "'", "/bucket/unsigned"), "200");
    for (const std::string name : {"hashed", "unsigned"}) {
        EXPECT_EQ(curl("", "/bucket/" + name), "200");
        EXPECT_EQ(contents(directory / "curl-body"), "hello");
    }
    for (const auto& name : kUnusualNames) {
        EXPECT_EQ(curl("-T '" + file + "'", "/bucket/" + escape(name)), "200") << name;
        EXPECT_TRUE(is_stored("bucket/" + name)) << name;
    }
    // Queries are not supported yet, but this one is signed correctly.
    EXPECT_EQ(curl("", "/bucket/x?b=2&a=1"), "501");
}

TEST_F(ServerTest, RequestsWithoutASignatureAreRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    EXPECT_EQ(status_of("PUT /bucket/x HTTP/1.1\r\nHost: test\r\nContent-Length: 5\r\n\r\nhello"), 403U);
    EXPECT_FALSE(is_stored("bucket/x"));
    ASSERT_EQ(status_of(put_request("/bucket/y", "hello")), 200U);
    EXPECT_EQ(status_of("GET /bucket/y HTTP/1.1\r\nHost: test\r\n\r\n"), 403U);
}

TEST_F(ServerTest, UnknownKeyOrWrongSecretIsRefusedWithoutShowingTheSecret) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& signing : {Signing{.key_id = "other"}, Signing{.secret = "other"}}) {
        const auto put = sign({.method = "PUT", .target = "/bucket/x", .body = "hello"}, signing);
        const auto response = Client(server->port()).request(put.bytes());
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, 403U);
        EXPECT_FALSE(response->body.contains(kSecret));
        EXPECT_FALSE(is_stored("bucket/x"));
        EXPECT_EQ(status_of(sign({.method = "GET", .target = "/bucket/x"}, signing).bytes()), 403U);
    }
}

TEST_F(ServerTest, ChangingARequestAfterSigningIsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/y", "hello")), 200U);
    const Request plain{.method = "PUT",
                        .target = "/bucket/x",
                        .headers = {{"content-type", "text/plain"}, {"x-amz-meta-a", "1"}},
                        .body = "new"};
    ASSERT_EQ(status_of(sign(plain).bytes()), 200U);

    auto path = sign(plain);
    path.target = "/bucket/y";
    EXPECT_EQ(status_of(path.bytes()), 403U);
    auto amz_header = sign(plain);
    amz_header.headers["x-amz-meta-a"] = "2";
    EXPECT_EQ(status_of(amz_header.bytes()), 403U);
    auto second_value = sign(plain);
    second_value.more_lines = "x-amz-meta-a: 2\r\n";
    EXPECT_EQ(status_of(second_value.bytes()), 403U);
    auto other_header = sign(plain);
    other_header.headers["content-type"] = "text/html";
    EXPECT_EQ(status_of(other_header.bytes()), 403U);
    auto method = sign({.method = "GET", .target = "/bucket/y"});
    method.method = "PUT";
    EXPECT_EQ(status_of(method.bytes()), 403U);
    auto query = sign({.method = "GET", .target = "/bucket/y?a=1"});
    query.target = "/bucket/y?a=2";
    EXPECT_EQ(status_of(query.bytes()), 403U);
    query.target = "/bucket/y";
    EXPECT_EQ(status_of(query.bytes()), 403U);

    const auto stored = Client(server->port()).request(get_request("/bucket/y"));
    ASSERT_TRUE(stored);
    EXPECT_EQ(stored->body, "hello");
}

TEST_F(ServerTest, BodyThatDoesNotMatchItsSignedHashIsNotStored) {
    ASSERT_NO_FATAL_FAILURE(start());
    auto put = sign({.method = "PUT", .target = "/bucket/x", .body = "hello"});
    put.body = "jello";
    const auto status = status_of(put.bytes());
    EXPECT_TRUE(status >= 400 && status < 500) << status;
    EXPECT_FALSE(is_stored("bucket/x"));
}

TEST_F(ServerTest, RequestsSignedTooFarFromNowAreRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    const Request put{.method = "PUT", .target = "/bucket/x", .body = "hello"};
    // One minute away from the limit of 15, so that a slow test does not cross it.
    for (const auto error : {-16min, 16min}) {
        EXPECT_EQ(status_of(sign(put, {.clock_error = error}).bytes()), 403U) << error.count();
        EXPECT_FALSE(is_stored("bucket/x"));
    }
    for (const auto error : {-14min, 14min}) {
        EXPECT_EQ(status_of(sign(put, {.clock_error = error}).bytes()), 200U) << error.count();
    }
}

TEST_F(ServerTest, HeadersThatMustBeSignedAreRefusedWithoutIt) {
    ASSERT_NO_FATAL_FAILURE(start());
    const Request put{.method = "PUT",
                      .target = "/bucket/x",
                      .headers = {{"x-amz-meta-a", "1"}},
                      .body = "hello"};
    for (const std::string name : {"host", "x-amz-meta-a", "x-amz-content-sha256", "x-amz-date"}) {
        const auto status = status_of(sign(put, {.leave_out = {name}}).bytes());
        EXPECT_TRUE(status >= 400 && status < 500) << name << " " << status;
        EXPECT_FALSE(is_stored("bucket/x"));
    }
    EXPECT_EQ(status_of(sign(put).bytes()), 200U);
}

TEST_F(ServerTest, RefusedPutTakesNoMemory) {
    options.body_memory = 10'000;
    ASSERT_NO_FATAL_FAILURE(start());
    const std::string body(8'000, 'x');
    Client refused(server->port());
    // Only announced. A server that waits for the body first would not answer.
    const auto head = sign({.method = "PUT", .target = "/bucket/x", .announced_size = body.size()},
                           {.secret = "other"});
    ASSERT_TRUE(refused.send(head.head()));
    const auto response = refused.receive(2s);
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 403U);
    EXPECT_EQ(status_of(put_request("/bucket/y", body)), 200U);
}

TEST_F(ServerTest, UnusualNamesAndQueriesInAnyOrderAreAccepted) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& name : kUnusualNames) {
        EXPECT_EQ(status_of(put_request("/bucket/" + escape(name), "hello")), 200U) << name;
        EXPECT_TRUE(is_stored("bucket/" + name)) << name;
        EXPECT_EQ(status_of(get_request("/bucket/" + escape(name))), 200U) << name;
    }
    // Queries are not supported yet, but a wrong signature would give a 403.
    for (const std::string query : {"a=1&b=2", "b=2&a=1", "b&a=", "a=2&a=1", "a=x%20y%2Fz"}) {
        EXPECT_EQ(status_of(get_request("/bucket/x?" + query)), 501U) << query;
    }
}

TEST_F(ServerTest, ExtraSpacesInAHeaderValueDoNotChangeTheSignature) {
    ASSERT_NO_FATAL_FAILURE(start());
    auto put = sign({.method = "PUT",
                     .target = "/bucket/x",
                     .headers = {{"x-amz-meta-a", "one two"}},
                     .body = "hello"});
    put.headers["x-amz-meta-a"] = "  one   two ";
    EXPECT_EQ(status_of(put.bytes()), 200U);
    put.headers["x-amz-meta-a"] = "onetwo";
    EXPECT_EQ(status_of(put.bytes()), 403U);
}

TEST_F(ServerTest, MalformedAuthorizationIsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    auto get = sign({.method = "GET", .target = "/bucket/x"});
    const auto valid = get.headers["authorization"];
    ASSERT_EQ(status_of(get.bytes()), 404U);
    const auto with = [&](const std::string& value) {
        get.headers["authorization"] = value;
        return status_of(get.bytes());
    };
    for (std::size_t size = 1; size < valid.size(); ++size) {
        EXPECT_EQ(with(valid.substr(0, size)), 400U) << valid.substr(0, size);
    }
    const auto replaced = [&](const std::string& from, const std::string& to) {
        auto value = valid;
        return value.replace(value.find(from), from.size(), to);
    };
    const auto signature = valid.substr(valid.size() - 64);
    for (const auto& value :
         {std::string("Basic dGVzdDp0ZXN0"), replaced("AWS4-HMAC-SHA256", "AWS4-HMAC-SHA1"),
          replaced("/s3/", "/"), replaced("/s3/", "/ec2/"), replaced("aws4_request", "other"),
          replaced("Credential=", "Other="), replaced("SignedHeaders=host;", "SignedHeaders=;"),
          replaced(signature, std::string(64, 'z')), valid + "0", valid + ", Signature=" + signature}) {
        EXPECT_EQ(with(value), 400U) << value;
    }
    EXPECT_EQ(with(valid), 404U);
}

TEST_F(ServerTest, DoesNotStartWithoutAKey) {
    options.access_key_id = "";
    EXPECT_FALSE(Server::start(*store, options));
    options.access_key_id = kKeyId;
    options.secret_access_key = "";
    EXPECT_FALSE(Server::start(*store, options));
}

TEST_F(ServerTest, BodyMayBeLeftOutOfTheSignature) {
    ASSERT_NO_FATAL_FAILURE(start());
    EXPECT_EQ(status_of(sign({.method = "PUT",
                              .target = "/bucket/x",
                              .headers = {{"x-amz-content-sha256", kUnsignedPayload}},
                              .body = "hello"})
                            .bytes()),
              200U);
    const auto got = Client(server->port())
                         .request(sign({.method = "GET",
                                        .target = "/bucket/x",
                                        .headers = {{"x-amz-content-sha256", kUnsignedPayload}}})
                                      .bytes());
    ASSERT_TRUE(got);
    EXPECT_EQ(got->status, 200U);
    EXPECT_EQ(got->body, "hello");
}

TEST_F(ServerTest, BodyThatDoesNotMatchItsMd5IsNotStored) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& hash : {content_hash("hello"), kUnsignedPayload}) {
        for (const auto& signing : {Signing{}, Signing{.leave_out = {"content-md5"}}}) {
            Request put{.method = "PUT",
                        .target = "/bucket/wrong",
                        .headers = {{"content-md5", content_md5("other")},
                                    {"x-amz-content-sha256", hash}},
                        .body = "hello"};
            EXPECT_EQ(status_of(sign(put, signing).bytes()), 400U) << hash;
            EXPECT_FALSE(is_stored("bucket/wrong"));
            put.target = "/bucket/right";
            put.headers["content-md5"] = content_md5("hello");
            EXPECT_EQ(status_of(sign(put, signing).bytes()), 200U) << hash;
        }
    }
}

TEST_F(ServerTest, MalformedMd5IsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    const auto valid = content_md5("hello");
    for (const auto& md5 : {std::string(), std::string("not base64!"), base64(std::string(15, 'x')),
                            base64(std::string(17, 'x')), valid.substr(0, 22), valid + "AAAA"}) {
        const auto put = sign({.method = "PUT",
                               .target = "/bucket/x",
                               .headers = {{"content-md5", md5}},
                               .body = "hello"});
        EXPECT_EQ(status_of(put.bytes()), 400U) << md5;
        EXPECT_FALSE(is_stored("bucket/x"));
    }
}

TEST_F(ServerTest, MissingOrUnknownContentHashIsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    const auto valid = content_hash("hello");
    for (const auto& hash :
         {std::string("nonsense"), valid.substr(1), valid + "0", std::string(64, 'z'),
          std::string("STREAMING-AWS4-HMAC-SHA256-PAYLOAD")}) {
        for (const std::string method : {"PUT", "GET"}) {
            const auto request = sign({.method = method,
                                       .target = "/bucket/x",
                                       .headers = {{"x-amz-content-sha256", hash}},
                                       .body = method == "PUT" ? "hello" : ""});
            EXPECT_EQ(status_of(request.bytes()), 400U) << method << " " << hash;
        }
    }
    for (const std::string method : {"PUT", "GET"}) {
        auto request = sign({.method = method,
                             .target = "/bucket/x",
                             .body = method == "PUT" ? "hello" : ""},
                            {.leave_out = {"x-amz-content-sha256"}});
        request.headers.erase("x-amz-content-sha256");
        EXPECT_EQ(status_of(request.bytes()), 400U) << method;
    }
    EXPECT_FALSE(is_stored("bucket/x"));
}

const std::vector<std::string> kTrailerFormats = {kSignedChunksAndTrailer, kUnsignedChunksAndTrailer};
const std::vector<std::string> kAllFormats = {kSignedChunks, kSignedChunksAndTrailer,
                                              kUnsignedChunksAndTrailer};

TEST_F(ServerTest, ChunkedUploadStoresOnlyTheObject) {
    ASSERT_NO_FATAL_FAILURE(start());
    const std::string large(100'000, 'x');
    const std::string looks_like_a_chunk = "0\r\n\r\n5\r\nhello\r\n";
    for (const auto& format : kAllFormats) {
        for (const auto& data : std::vector<std::vector<std::string>>{
                 {}, {"hello"}, {"hello", " ", "world"}, {large, "end"}, {looks_like_a_chunk, "x"}}) {
            std::string object;
            for (const auto& part : data) object += part;
            const auto put = chunked_upload("/bucket/x", {.format = format, .data = data});
            EXPECT_EQ(status_of(put.bytes()), 200U) << format << " " << data.size();
            const auto got = Client(server->port()).request(get_request("/bucket/x"));
            ASSERT_TRUE(got);
            EXPECT_TRUE(got->body == object) << format << " " << data.size();
            store->remove("bucket/x").value();
        }
    }
}

TEST_F(ServerTest, ChunkedUploadCanArriveOneByteAtATime) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& format : kAllFormats) {
        const auto name = "/bucket/" + format;
        Client client(server->port());
        const auto put = chunked_upload(name, {.format = format, .data = {"hello", " world"}});
        for (const char byte : put.bytes()) ASSERT_TRUE(client.send({&byte, 1}));
        const auto response = client.receive();
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, 200U) << format;
        const auto got = client.request(get_request(name));
        ASSERT_TRUE(got);
        EXPECT_EQ(got->body, "hello world") << format;
    }
}

TEST_F(ServerTest, ChangedChunksAreNotStored) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& format : {kSignedChunks, kSignedChunksAndTrailer}) {
        // Equally large chunks, so that only the signatures can tell them apart.
        const auto valid =
            chunked_upload("/bucket/x", {.format = format, .data = {"aaaaa", "bbbbb", "ccccc"}});
        std::map<std::string, Upload> changed;
        for (std::size_t i = 0; i < 3; ++i) {
            auto data = valid;
            data.chunks[i][data.chunks[i].find("\r\n") + 2] = 'z';
            changed.emplace("data of " + std::to_string(i), data);
        }
        for (std::size_t i = 0; i < 4; ++i) {
            auto signature = valid;
            auto& digit = signature.chunks[i][signature.chunks[i].find("\r\n") - 1];
            digit = digit == '0' ? '1' : '0';
            changed.emplace("signature of " + std::to_string(i), signature);
        }
        auto swapped = valid;
        std::swap(swapped.chunks[0], swapped.chunks[1]);
        changed.emplace("swapped", swapped);
        for (std::size_t i = 0; i < 3; ++i) {
            auto removed = valid;
            removed.chunks.erase(removed.chunks.begin() + static_cast<std::ptrdiff_t>(i));
            changed.emplace("removed " + std::to_string(i), removed);
        }
        auto repeated = valid;
        repeated.chunks.insert(repeated.chunks.begin(), valid.chunks[0]);
        changed.emplace("repeated", repeated);
        for (const auto& [name, upload] : changed) {
            EXPECT_EQ(status_of(upload.bytes()), 403U) << format << " " << name;
            EXPECT_FALSE(is_stored("bucket/x")) << format << " " << name;
        }
        EXPECT_EQ(status_of(valid.bytes()), 200U) << format;
        store->remove("bucket/x").value();
    }
}

TEST_F(ServerTest, ChunkedUploadWithoutItsEndIsNotStored) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& format : kAllFormats) {
        const auto valid = chunked_upload("/bucket/x", {.format = format, .data = {"hello", "world"}});
        auto cut = valid;
        cut.chunks.pop_back();
        EXPECT_EQ(status_of(cut.bytes()), 400U) << format;
        cut.trailer = cut.trailer_signature = cut.end = "";
        EXPECT_EQ(status_of(cut.bytes()), 400U) << format;
        cut.chunks.clear();
        EXPECT_EQ(status_of(cut.bytes()), 400U) << format;
        auto no_end = valid;
        no_end.end = "";
        EXPECT_EQ(status_of(no_end.bytes()), 400U) << format;
        EXPECT_FALSE(is_stored("bucket/x")) << format;
    }
}

TEST_F(ServerTest, MalformedChunkSizeIsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& format : kAllFormats) {
        for (const std::string size : {"", "z", "-5", "+5", "0x5", " 5", "5 ", "fff", "7fffffffffffffff",
                                       "ffffffffffffffff", "10000000000000005"}) {
            auto put = chunked_upload("/bucket/x", {.format = format, .data = {"hello"}});
            put.chunks[0].replace(0, 1, size);
            EXPECT_EQ(status_of(put.bytes()), 400U) << format << " '" << size << "'";
            EXPECT_FALSE(is_stored("bucket/x")) << format << " '" << size << "'";
        }
    }
}

TEST_F(ServerTest, DecodedLengthMustBeRight) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& format : kAllFormats) {
        for (const auto& length :
             {std::optional<std::string>(), std::optional<std::string>(""),
              std::optional<std::string>("4"), std::optional<std::string>("6"),
              std::optional<std::string>("-5"), std::optional<std::string>("5x"),
              std::optional<std::string>("9223372036854775807"),
              std::optional<std::string>("18446744073709551621")}) {
            const auto put =
                chunked_upload("/bucket/x", {.format = format,
                                             .data = {"hello"},
                                             .headers = {{"x-amz-decoded-content-length", length}}});
            EXPECT_EQ(status_of(put.bytes()), 400U) << format << " " << length.value_or("missing");
            EXPECT_FALSE(is_stored("bucket/x")) << format << " " << length.value_or("missing");
        }
    }
}

TEST_F(ServerTest, BytesAfterAChunkedUploadAreRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& format : kAllFormats) {
        for (const std::string extra : {"x", "5\r\nhello\r\n"}) {
            auto put = chunked_upload("/bucket/x", {.format = format, .data = {"hello"}});
            put.end += extra;
            EXPECT_EQ(status_of(put.bytes()), 400U) << format << " " << extra;
            EXPECT_FALSE(is_stored("bucket/x")) << format << " " << extra;
        }
    }
}

TEST_F(ServerTest, UnsupportedChunkedFormatIsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const std::string format : {"STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD",
                                     "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER"}) {
        const auto put = chunked_upload(
            "/bucket/x", {.data = {"hello"}, .headers = {{"x-amz-content-sha256", format}}});
        EXPECT_EQ(status_of(put.bytes()), 501U) << format;
        EXPECT_FALSE(is_stored("bucket/x"));
    }
}

// The test's own CRCs, against the values that every implementation must give for this text:
// https://reveng.sourceforge.io/crc-catalogue/all.htm
TEST(ChecksumTest, CrcsGiveThePublishedValues) {
    EXPECT_EQ(crc("123456789", 32, 0xEDB88320), 0xCBF43926U);
    EXPECT_EQ(crc("123456789", 32, 0x82F63B78), 0xE3069283U);
    EXPECT_EQ(crc("123456789", 64, 0x9A6C9329AC4BC9B5), 0xAE8B14860A799888U);
}

TEST_F(ServerTest, TrailersWithEveryChecksumAreAccepted) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& format : kTrailerFormats) {
        for (const auto& kind : kChecksums) {
            for (const std::string line_end : {"\r\n", "\n\r\n"}) {
                const auto put = chunked_upload("/bucket/x", {.format = format,
                                                              .data = {"hello", " world"},
                                                              .checksum_kind = kind,
                                                              .trailer_end = line_end});
                EXPECT_EQ(status_of(put.bytes()), 200U) << format << " " << kind;
                const auto got = Client(server->port()).request(get_request("/bucket/x"));
                ASSERT_TRUE(got);
                EXPECT_EQ(got->body, "hello world") << format << " " << kind;
                store->remove("bucket/x").value();
            }
        }
    }
}

TEST_F(ServerTest, ObjectThatDoesNotMatchItsTrailerIsNotStored) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& kind : kChecksums) {
        for (const auto& format : kTrailerFormats) {
            const auto wrong = chunked_upload(
                "/bucket/x", {.format = format,
                              .data = {"hello"},
                              .checksum_kind = kind,
                              .trailer = "x-amz-checksum-" + kind + ":" + checksum(kind, "other")});
            EXPECT_EQ(status_of(wrong.bytes()), 400U) << format << " " << kind;
            EXPECT_FALSE(is_stored("bucket/x")) << format << " " << kind;
        }
        auto damaged = chunked_upload("/bucket/x", {.format = kUnsignedChunksAndTrailer,
                                                    .data = {"hello", "world"},
                                                    .checksum_kind = kind});
        damaged.chunks[1][damaged.chunks[1].find("\r\n") + 2] = 'z';
        EXPECT_EQ(status_of(damaged.bytes()), 400U) << kind;
        EXPECT_FALSE(is_stored("bucket/x")) << kind;
    }
}

TEST_F(ServerTest, MalformedTrailerIsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    const auto right = "x-amz-checksum-crc32:" + checksum("crc32", "hello");
    for (const auto& format : kTrailerFormats) {
        for (const auto& trailer :
             {std::string(), std::string("x-amz-checksum-crc32"), std::string("x-amz-checksum-crc32:"),
              std::string("x-amz-checksum-crc32:not base64!"), right + "AAAA",
              "x-amz-checksum-sha1:" + checksum("sha1", "hello"), "other:" + right}) {
            const auto put = chunked_upload(
                "/bucket/x", {.format = format, .data = {"hello"}, .trailer = trailer});
            EXPECT_EQ(status_of(put.bytes()), 400U) << format << " '" << trailer << "'";
            EXPECT_FALSE(is_stored("bucket/x")) << format << " '" << trailer << "'";
        }
        auto missing = chunked_upload("/bucket/x", {.format = format, .data = {"hello"}});
        missing.trailer = missing.trailer_signature = "";
        EXPECT_EQ(status_of(missing.bytes()), 400U) << format;
        const auto not_named = chunked_upload(
            "/bucket/x",
            {.format = format, .data = {"hello"}, .headers = {{"x-amz-trailer", std::nullopt}}});
        EXPECT_EQ(status_of(not_named.bytes()), 400U) << format;
        auto neither = not_named;
        neither.trailer = neither.trailer_signature = "";
        EXPECT_EQ(status_of(neither.bytes()), 400U) << format;
        EXPECT_FALSE(is_stored("bucket/x")) << format;
    }
    // Announced, but these formats have no trailer.
    const std::map<std::string, std::optional<std::string>> announced = {
        {"x-amz-trailer", "x-amz-checksum-crc32"}};
    EXPECT_EQ(status_of(chunked_upload("/bucket/x", {.data = {"hello"}, .headers = announced}).bytes()),
              400U);
    EXPECT_EQ(status_of(sign({.method = "PUT",
                              .target = "/bucket/x",
                              .headers = {{"x-amz-trailer", "x-amz-checksum-crc32"}},
                              .body = "hello"})
                            .bytes()),
              400U);
    EXPECT_FALSE(is_stored("bucket/x"));
    auto repeated =
        chunked_upload("/bucket/x", {.format = kUnsignedChunksAndTrailer, .data = {"hello"}});
    repeated.trailer += repeated.trailer;
    EXPECT_EQ(status_of(repeated.bytes()), 400U);
    EXPECT_FALSE(is_stored("bucket/x"));
}

TEST_F(ServerTest, TrailerSignatureIsChecked) {
    ASSERT_NO_FATAL_FAILURE(start());
    const auto valid =
        chunked_upload("/bucket/x", {.format = kSignedChunksAndTrailer, .data = {"hello"}});
    auto wrong = valid;
    auto& digit = wrong.trailer_signature[wrong.trailer_signature.size() - 3];
    digit = digit == '0' ? '1' : '0';
    EXPECT_EQ(status_of(wrong.bytes()), 403U);
    auto missing = valid;
    missing.trailer_signature = "";
    EXPECT_EQ(status_of(missing.bytes()), 400U);
    EXPECT_FALSE(is_stored("bucket/x"));
    EXPECT_EQ(status_of(valid.bytes()), 200U);
}

TEST_F(ServerTest, ChecksumInAHeaderIsChecked) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& kind : kChecksums) {
        const auto name = "x-amz-checksum-" + kind;
        const auto puts = [&](const std::string& value) {
            const Request plain{.method = "PUT",
                                .target = "/bucket/x",
                                .headers = {{name, value}},
                                .body = "hello"};
            auto unsigned_body = plain;
            unsigned_body.headers["x-amz-content-sha256"] = kUnsignedPayload;
            const auto chunked =
                chunked_upload("/bucket/x", {.data = {"hello"}, .headers = {{name, value}}});
            return std::vector{sign(plain).bytes(), sign(unsigned_body).bytes(), chunked.bytes()};
        };
        for (const auto& value : {checksum(kind, "other"), std::string("not base64!"), std::string()}) {
            for (const auto& put : puts(value)) {
                EXPECT_EQ(status_of(put), 400U) << kind << " '" << value << "'";
                EXPECT_FALSE(is_stored("bucket/x")) << kind << " '" << value << "'";
            }
        }
        for (const auto& put : puts(checksum(kind, "hello"))) {
            EXPECT_EQ(status_of(put), 200U) << kind;
            store->remove("bucket/x").value();
        }
    }
}

TEST_F(ServerTest, UnknownChecksumIsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    EXPECT_EQ(status_of(sign({.method = "PUT",
                              .target = "/bucket/x",
                              .headers = {{"x-amz-checksum-xxhash64", "AAAAAAAAAAA="}},
                              .body = "hello"})
                            .bytes()),
              501U);
    for (const auto& format : kTrailerFormats) {
        const auto put = chunked_upload("/bucket/x", {.format = format,
                                                      .data = {"hello"},
                                                      .trailer = "x-amz-checksum-xxhash64:AAAAAAAAAAA=",
                                                      .headers = {{"x-amz-trailer",
                                                                   "x-amz-checksum-xxhash64"}}});
        EXPECT_EQ(status_of(put.bytes()), 501U) << format;
    }
    EXPECT_FALSE(is_stored("bucket/x"));
    // A GET may ask for the checksum with this header, which has the same start.
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello")), 200U);
    EXPECT_EQ(status_of(sign({.method = "GET",
                              .target = "/bucket/x",
                              .headers = {{"x-amz-checksum-mode", "ENABLED"}}})
                            .bytes()),
              200U);
}

const std::map<std::string, std::optional<std::string>> kNoContentLength = {
    {"transfer-encoding", "chunked"}};

TEST_F(ServerTest, UploadWithoutContentLengthStoresOnlyTheObject) {
    ASSERT_NO_FATAL_FAILURE(start());
    // The second has the smallest chunks that S3 allows.
    const std::vector<std::vector<std::string>> objects = {
        {}, {"hello", " world"}, std::vector<std::string>(64, std::string(8192, 'x'))};
    for (const auto& format : kAllFormats) {
        for (const auto& data : objects) {
            std::string object;
            for (const auto& part : data) object += part;
            const auto put = chunked_upload(
                "/bucket/x", {.format = format, .data = data, .headers = kNoContentLength});
            for (const std::size_t size : {1U, 7U, 1000U, 1'000'000U}) {
                if (size == 1 && object.size() > 1000) continue;  // slow, and the same as below
                Client client(server->port());
                const auto response = client.request(put.request.head() + http_chunks(put.body(), size));
                ASSERT_TRUE(response);
                EXPECT_EQ(response->status, 200U) << format << " " << object.size() << " " << size;
                // On the same connection, so the server must have found the end of the body.
                const auto got = client.request(get_request("/bucket/x"));
                ASSERT_TRUE(got);
                EXPECT_TRUE(got->body == object) << format << " " << object.size() << " " << size;
                store->remove("bucket/x").value();
            }
        }
        Client client(server->port());
        const auto put = chunked_upload(
            "/bucket/x", {.format = format, .data = {"hello"}, .headers = kNoContentLength});
        for (const char byte : put.request.head() + http_chunks(put.body(), 10)) {
            ASSERT_TRUE(client.send({&byte, 1}));
        }
        const auto response = client.receive();
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, 200U) << format;
        store->remove("bucket/x").value();
    }
}

TEST_F(ServerTest, BodyWithoutAnySizeIsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& hash : {content_hash("hello"), kUnsignedPayload}) {
        for (const std::string encoding : {"chunked", "gzip, chunked"}) {
            const auto put = sign({.method = "PUT",
                                   .target = "/bucket/x",
                                   .headers = {{"transfer-encoding", encoding},
                                               {"x-amz-content-sha256", hash}}});
            EXPECT_EQ(status_of(put.head() + http_chunks("hello", 5)), 411U) << hash << encoding;
            EXPECT_FALSE(is_stored("bucket/x"));
        }
    }
    // The size is known, but the server cannot undo the other encoding.
    const auto zipped = chunked_upload(
        "/bucket/x", {.data = {"hello"}, .headers = {{"transfer-encoding", "gzip, chunked"}}});
    EXPECT_EQ(status_of(zipped.request.head() + http_chunks(zipped.body(), 100)), 411U);
    EXPECT_FALSE(is_stored("bucket/x"));
}

TEST_F(ServerTest, BodyThatOutgrowsItsRoomIsRefusedWhileItArrives) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& format : kAllFormats) {
        const auto put = chunked_upload(
            "/bucket/x", {.format = format, .data = {"hello"}, .headers = kNoContentLength});
        // The body never ends, so a server that waits for the end would not answer.
        for (const auto& rest : {http_chunk(std::string(100'000, 'x')),
                                 http_chunks(std::string(100'000, 'x'), 100).substr(0, 90'000)}) {
            Client client(server->port());
            ASSERT_TRUE(client.send(put.request.head()));
            client.send(rest);  // may fail, because the server may stop reading
            const auto response = client.receive(2s);
            ASSERT_TRUE(response) << format;
            EXPECT_EQ(response->status, 400U) << format;
        }
        EXPECT_FALSE(is_stored("bucket/x")) << format;
    }
}

TEST_F(ServerTest, UploadWithoutContentLengthReservesMemory) {
    options.body_memory = 10'000;
    ASSERT_NO_FATAL_FAILURE(start());
    const std::string body(8'000, 'x');
    const auto large = chunked_upload("/bucket/x", {.data = {body}, .headers = kNoContentLength});
    const auto large_bytes = large.request.head() + http_chunks(large.body(), 1000);
    {
        Client first(server->port());
        ASSERT_TRUE(first.send(large.request.head()));
        ASSERT_TRUE(until([&] { return status_of(put_request("/bucket/probe", body)) == 503; }));
        EXPECT_EQ(status_of(large_bytes), 503U);
        EXPECT_FALSE(is_stored("bucket/x"));
    }
    // The first client left in the middle of its upload.
    ASSERT_TRUE(until([&] { return status_of(put_request("/bucket/probe", body)) == 200; }));
    EXPECT_FALSE(is_stored("bucket/x"));
    for (int i = 0; i < 3; ++i) EXPECT_EQ(status_of(large_bytes), 200U) << i;

    const auto never_fits = [&](const std::string& size) {
        const auto put = chunked_upload(
            "/bucket/y", {.data = {"hello"},
                          .headers = {{"transfer-encoding", "chunked"},
                                      {"x-amz-decoded-content-length", size}}});
        return status_of(put.request.head() + http_chunks(put.body(), 100));
    };
    for (const std::string size : {"10000", "10001", "18446744073709551615", "18446744073709550000"}) {
        EXPECT_EQ(never_fits(size), 400U) << size;
    }
    // With room for the chunks added, this size overflows 64 bits and becomes a small number. Only
    // the head is sent, so a server that reserves the small number would wait for the body.
    Client overflow(server->port());
    ASSERT_TRUE(overflow.send(
        chunked_upload("/bucket/y", {.headers = {{"transfer-encoding", "chunked"},
                                                 {"x-amz-decoded-content-length", "18162948011037096975"}}})
            .request.head()));
    const auto refused = overflow.receive(2s);
    ASSERT_TRUE(refused);
    EXPECT_EQ(refused->status, 400U);
    EXPECT_FALSE(is_stored("bucket/y"));
}

TEST_F(ServerTest, TwoWaysToFindTheEndOfABodyAreRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    for (const auto& format : kAllFormats) {
        const auto put = chunked_upload(
            "/bucket/x", {.format = format, .data = {"hello"}, .headers = kNoContentLength});
        const auto body = http_chunks(put.body(), 100);
        for (const bool length_first : {true, false}) {
            const auto length = "content-length: " + std::to_string(body.size()) + "\r\n";
            auto head = put.request.head();
            head.insert(length_first ? head.find("\r\n") + 2 : head.size() - 2, length);
            EXPECT_EQ(status_of(head + body), 400U) << format << " " << length_first;
            EXPECT_FALSE(is_stored("bucket/x")) << format << " " << length_first;
        }
    }
}

TEST_F(ServerTest, MalformedHttpChunksAreRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    const auto put = chunked_upload("/bucket/x", {.data = {"hello"}, .headers = kNoContentLength});
    const auto body = put.body();
    const auto size = std::format("{:x}", body.size());
    for (const auto& wrong :
         {"zz\r\n" + body + "\r\n0\r\n\r\n", "-1\r\n" + body + "\r\n0\r\n\r\n",
          "10000000000000000" + size + "\r\n" + body + "\r\n0\r\n\r\n",
          size + "\r\n" + body + "xx0\r\n\r\n", "\r\n" + body + "\r\n0\r\n\r\n"}) {
        EXPECT_EQ(status_of(put.request.head() + wrong), 400U) << wrong.substr(0, 20);
        EXPECT_FALSE(is_stored("bucket/x")) << wrong.substr(0, 20);
    }
    {
        // Everything has arrived except HTTP's own last chunk.
        Client client(server->port());
        ASSERT_TRUE(client.send(put.request.head() + http_chunk(body)));
        EXPECT_FALSE(client.receive(200ms));
    }
    EXPECT_EQ(status_of(put_request("/bucket/y", "hello")), 200U);
    EXPECT_FALSE(is_stored("bucket/x"));
}

TEST_F(ServerTest, PutAndGetReturnTheMd5AsTheEtag) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    // The MD5 of each body, as md5sum prints it.
    const std::vector<std::pair<std::string, std::string>> bodies = {
        {"hello", "\"5d41402abc4b2a76b9719d911017c592\""},
        {"world", "\"7d793037a0760186574b0282f2f435e7\""},
        {"", "\"d41d8cd98f00b204e9800998ecf8427e\""}};
    for (const auto& [body, etag] : bodies) {
        const auto put = client.request(put_request("/bucket/x", body));
        ASSERT_TRUE(put);
        EXPECT_EQ(put->status, 200U);
        EXPECT_EQ(put->header("ETag"), etag);
        const auto got = client.request(get_request("/bucket/x"));
        ASSERT_TRUE(got);
        EXPECT_EQ(got->body, body);
        EXPECT_EQ(got->header("ETag"), etag);
    }
    const auto unknown = client.request(get_request("/bucket/unknown"));
    ASSERT_TRUE(unknown);
    EXPECT_EQ(unknown->status, 404U);
    EXPECT_EQ(unknown->headers.count("ETag"), 0U);
}

// Uses real files, because the simulated disk does not survive a restart.
TEST_F(ServerTest, EtagStaysTheSameAfterARestartAndACopy) {
    ObjectStore::System system;
    system.used_share = [](const std::string&) -> Result<double> { return 0.0; };
    system.file_size_limit = 65536;  // room for a few objects, so that files fill up
    const auto real = directory / "real";
    fs::create_directory(real);
    const auto restart = [&] {
        server.reset();
        store.reset();
        auto opened = ObjectStore::open(real, system);
        ASSERT_TRUE(opened) << opened.error().message;
        store = std::move(*opened);
        ASSERT_NO_FATAL_FAILURE(start());
    };
    const auto data_files = [&] {
        std::set<std::string> names;
        for (const auto& entry : fs::directory_iterator(real)) {
            if (entry.path().extension() == ".data") names.insert(entry.path().filename());
        }
        return names;
    };
    const auto expect_hello = [&] {
        const auto got = Client(server->port()).request(get_request("/bucket/x"));
        ASSERT_TRUE(got);
        EXPECT_EQ(got->body, "hello");
        EXPECT_EQ(got->header("ETag"), "\"5d41402abc4b2a76b9719d911017c592\"");
    };
    ASSERT_NO_FATAL_FAILURE(restart());
    const auto first = data_files();
    ASSERT_EQ(first.size(), 1U);
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello")), 200U);
    ASSERT_NO_FATAL_FAILURE(expect_hello());

    // Only the last of these stays alive, so the first file becomes mostly dead.
    for (int i = 0; i < 20; ++i) {
        ASSERT_EQ(status_of(put_request("/bucket/other", std::to_string(i))), 200U);
    }
    ASSERT_GT(data_files().size(), 1U);
    ASSERT_NO_FATAL_FAILURE(expect_hello());
    // The first file held "x", so it can only be gone if "x" was copied.
    ASSERT_TRUE(until([&] {
        return store->reclaim().has_value() && !data_files().contains(*first.begin());
    }));
    ASSERT_NO_FATAL_FAILURE(expect_hello());

    ASSERT_NO_FATAL_FAILURE(restart());
    ASSERT_NO_FATAL_FAILURE(expect_hello());
}

std::string get_range(const std::string& path, const std::string& range) {
    return sign({.method = "GET", .target = path, .headers = {{"range", range}}}).bytes();
}

TEST_F(ServerTest, RangeReturnsOnlyThoseBytes) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello world")), 200U);
    struct Case {
        std::string range, body, content_range;
    };
    const std::vector<Case> cases = {
        {"bytes=0-4", "hello", "bytes 0-4/11"},
        {"bytes=5-", " world", "bytes 5-10/11"},
        {"bytes=-5", "world", "bytes 6-10/11"},
        {"bytes=10-10", "d", "bytes 10-10/11"},
        {"bytes=0-", "hello world", "bytes 0-10/11"},
        // Ends after the object.
        {"bytes=6-11", "world", "bytes 6-10/11"},
        {"bytes=-12", "hello world", "bytes 0-10/11"},
        // 2^64 - 1, 2^64, and far more.
        {"bytes=6-18446744073709551615", "world", "bytes 6-10/11"},
        {"bytes=6-18446744073709551616", "world", "bytes 6-10/11"},
        {"bytes=-99999999999999999999999999", "hello world", "bytes 0-10/11"},
    };
    for (const auto& [range, body, content_range] : cases) {
        SCOPED_TRACE(range);
        const auto got = client.request(get_range("/bucket/x", range));
        ASSERT_TRUE(got);
        EXPECT_EQ(got->status, 206U);
        EXPECT_EQ(got->body, body);
        EXPECT_EQ(got->header("Content-Range"), content_range);
        EXPECT_EQ(got->header("ETag"), "\"5eb63bbbe01eeed093cb22bb8f5acdc3\"");
    }
}

TEST_F(ServerTest, RangeWithoutAnyByteOfTheObjectIsRefused) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello world")), 200U);
    ASSERT_EQ(status_of(put_request("/bucket/empty", "")), 200U);
    const std::vector<std::array<std::string, 3>> cases = {
        {"/bucket/x", "bytes=11-", "bytes */11"},
        {"/bucket/x", "bytes=11-20", "bytes */11"},
        {"/bucket/x", "bytes=18446744073709551616-", "bytes */11"},
        {"/bucket/x", "bytes=-0", "bytes */11"},
        {"/bucket/empty", "bytes=0-", "bytes */0"},
        {"/bucket/empty", "bytes=0-0", "bytes */0"},
        {"/bucket/empty", "bytes=-0", "bytes */0"},
    };
    for (const auto& [path, range, content_range] : cases) {
        SCOPED_TRACE(path + " " + range);
        const auto got = client.request(get_range(path, range));
        ASSERT_TRUE(got);
        EXPECT_EQ(got->status, 416U);
        EXPECT_EQ(got->header("Content-Range"), content_range);
    }
    EXPECT_EQ(status_of(get_range("/bucket/unknown", "bytes=0-4")), 404U);
}

// RFC 9110, section 14.1.2: the last bytes of an object that has fewer are the whole object. There is
// no Content-Range for zero bytes, so the answer is a 200, as from S3.
TEST_F(ServerTest, LastBytesOfAnEmptyObjectAreTheWholeObject) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    ASSERT_EQ(status_of(put_request("/bucket/empty", "")), 200U);
    for (const std::string range : {"bytes=-1", "bytes=-5", "bytes=-99999999999999999999999999"}) {
        SCOPED_TRACE(range);
        const auto got = client.request(get_range("/bucket/empty", range));
        ASSERT_TRUE(got);
        EXPECT_EQ(got->status, 200U);
        EXPECT_EQ(got->body, "");
        EXPECT_EQ(got->header("Content-Range"), "");
        EXPECT_EQ(got->header("ETag"), "\"d41d8cd98f00b204e9800998ecf8427e\"");
    }
}

TEST_F(ServerTest, RangeThatIsNotUnderstoodReturnsTheWholeObject) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello world")), 200U);
    for (const std::string range :
         {"bytes=4-0", "bytes=-", "bytes=", "bytes", "0-4", "bytes=a-4", "bytes=0-b", "bytes=0",
          "bytes=+0-4", "bytes=0--4", "bytes=0x0-4", "bytes=0-4-5", "lines=0-4", "bytes=0-1,3-4"}) {
        SCOPED_TRACE(range);
        const auto got = client.request(get_range("/bucket/x", range));
        ASSERT_TRUE(got);
        EXPECT_EQ(got->status, 200U);
        EXPECT_EQ(got->body, "hello world");
        EXPECT_EQ(got->headers.count("Content-Range"), 0U);
    }
    // Two headers are several ranges too.
    auto twice = sign({.method = "GET", .target = "/bucket/x"});
    twice.more_lines = "range: bytes=0-1\r\nrange: bytes=3-4\r\n";
    const auto got = client.request(twice.bytes());
    ASSERT_TRUE(got);
    EXPECT_EQ(got->status, 200U);
    EXPECT_EQ(got->body, "hello world");
}

TEST_F(ServerTest, DamagedBlockOfARangeIsNotSent) {
    ASSERT_NO_FATAL_FAILURE(start());
    const std::string body = std::string(4096, 'a') + std::string(4096, 'b');
    ASSERT_EQ(status_of(put_request("/bucket/x", body)), 200U);
    const auto saved = disk.durable();
    const auto object = std::ranges::search(saved, std::as_bytes(std::span(body)));
    ASSERT_FALSE(object.empty());
    disk.damage(static_cast<std::uint64_t>(object.begin() - saved.begin()) + 5000);  // in block 2
    Client client(server->port());
    const auto first = client.request(get_range("/bucket/x", "bytes=0-4095"));
    ASSERT_TRUE(first);
    EXPECT_EQ(first->status, 206U);
    EXPECT_EQ(first->body, body.substr(0, 4096));
    const auto second = client.request(get_range("/bucket/x", "bytes=4095-4096"));
    ASSERT_TRUE(second);
    EXPECT_EQ(second->status, 500U);
    EXPECT_FALSE(second->body.contains("ab"));  // the two bytes that were asked for
    EXPECT_EQ(second->headers.count("ETag"), 0U);
}

TEST_F(ServerTest, RangeIsIgnoredIfTheObjectIsNotTheOneTheClientHas) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello world")), 200U);
    const std::string tag = "\"5eb63bbbe01eeed093cb22bb8f5acdc3\"";
    const auto get = [&](const std::string& range, const std::string& if_range) {
        auto request = sign({.method = "GET", .target = "/bucket/x"});
        if (!range.empty()) request.more_lines = "Range: " + range + "\r\n";
        request.more_lines += "If-Range: " + if_range + "\r\n";
        return client.request(request.bytes());
    };
    const auto part = get("bytes=5-", tag);
    ASSERT_TRUE(part);
    EXPECT_EQ(part->status, 206U);
    EXPECT_EQ(part->body, " world");
    EXPECT_EQ(part->header("Content-Range"), "bytes 5-10/11");
    const auto outside = get("bytes=11-", tag);
    ASSERT_TRUE(outside);
    EXPECT_EQ(outside->status, 416U);

    const auto expect_whole = [&](const std::string& range, const std::string& if_range) {
        SCOPED_TRACE(range + " " + if_range);
        const auto got = get(range, if_range);
        ASSERT_TRUE(got);
        EXPECT_EQ(got->status, 200U);
        EXPECT_EQ(got->body, "hello world");
        EXPECT_EQ(got->header("ETag"), tag);
        EXPECT_EQ(got->headers.count("Content-Range"), 0U);
    };
    const std::vector<std::string> others = {
        "\"5d41402abc4b2a76b9719d911017c592\"",  // of other bytes
        "W/" + tag,
        tag.substr(1, tag.size() - 2),  // without its quotes
        tag.substr(1),
        tag.substr(0, tag.size() - 1),
        "Wed, 30 Dec 2026 10:00:00 GMT",
        tag + ", " + tag,
        tag + "\r\nIf-Range: " + tag,  // two headers
        "\"\"",
        "\"",
        "",
    };
    for (const auto& other : others) {
        expect_whole("bytes=5-", other);
        expect_whole("bytes=11-", other);  // no bytes of the object, but not a 416
    }
    // Without a range, there is nothing to ignore.
    expect_whole("", tag);
    expect_whole("", "\"other\"");
}

// Whether XML 1.0 allows the text: UTF-8 without control characters.
bool is_xml_text(std::string text) {
    const auto is_control = [](char c) {
        return static_cast<unsigned char>(c) < 0x20 && !std::string_view("\t\n\r").contains(c);
    };
    if (std::ranges::any_of(text, is_control)) return false;
    std::string converted(text.size() * 4 + 4, '\0');
    char* from = text.data();
    char* to = converted.data();
    std::size_t from_left = text.size();
    std::size_t to_left = converted.size();
    const auto converter = ::iconv_open("UTF-32LE", "UTF-8");
    const bool valid = ::iconv(converter, &from, &from_left, &to, &to_left) != std::size_t(-1);
    ::iconv_close(converter);
    return valid && from_left == 0;
}

struct S3Error {
    std::string code;
    std::string message;
    std::string resource;
    std::string request_id;
};

// Returns nothing if the body is not XML that every client can read.
std::optional<boost::property_tree::ptree> xml_in(const Response& response) {
    if (response.header("Content-Type") != "application/xml") return std::nullopt;
    if (!is_xml_text(response.body)) return std::nullopt;
    // The parser below accepts an "&" that starts no escape, but XML does not.
    const std::string_view body = response.body;
    for (auto at = body.find('&'); at != body.npos; at = body.find('&', at + 1)) {
        const auto rest = body.substr(at);
        const auto starts_with = [&](std::string_view escape) { return rest.starts_with(escape); };
        const auto escapes = {"&amp;", "&lt;", "&gt;", "&quot;", "&apos;", "&#"};
        if (std::ranges::none_of(escapes, starts_with)) return std::nullopt;
    }
    try {
        std::istringstream text(response.body);
        boost::property_tree::ptree xml;
        boost::property_tree::read_xml(text, xml);
        return xml;
    } catch (const boost::property_tree::ptree_error&) {
        return std::nullopt;
    }
}

// Returns nothing if the response is not an error as S3 describes it.
std::optional<S3Error> error_in(const Response& response) {
    const auto xml = xml_in(response);
    if (!xml) return std::nullopt;
    try {
        const auto value = [&](const char* name) { return xml->get<std::string>(name); };
        return S3Error{value("Error.Code"), value("Error.Message"), value("Error.Resource"),
                       value("Error.RequestId")};
    } catch (const boost::property_tree::ptree_error&) {
        return std::nullopt;
    }
}

// The codes and their statuses are in the S3 API Reference, under "Error".
TEST_F(ServerTest, ErrorsNameTheirCause) {
    options.body_memory = 10'000;
    options.memory_wait = 50ms;
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello world")), 200U);

    std::set<std::string> request_ids;
    const auto expect_error = [&](const std::string& request, unsigned status, const std::string& code) {
        SCOPED_TRACE(code + " for " + request.substr(0, request.find('\r')));
        const auto response = Client(server->port()).request(request);
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, status);
        EXPECT_FALSE(response->body.contains(kSecret));
        const auto error = error_in(*response);
        ASSERT_TRUE(error) << response->body;
        EXPECT_EQ(error->code, code);
        EXPECT_NE(error->message, "");
        EXPECT_EQ(error->resource, "/bucket/x");
        EXPECT_NE(error->request_id, "");
        EXPECT_TRUE(request_ids.insert(error->request_id).second) << "used twice";
    };
    const Request get{.method = "GET", .target = "/bucket/x"};
    const Request put{.method = "PUT", .target = "/bucket/x", .body = "hello"};
    const auto put_with = [&](const std::string& name, const std::string& value) {
        auto request = put;
        request.headers[name] = value;
        return sign(request).bytes();
    };

    expect_error("GET /bucket/x HTTP/1.1\r\nHost: test\r\n\r\n", 403, "AccessDenied");
    expect_error(sign(get, {.key_id = "other"}).bytes(), 403, "InvalidAccessKeyId");
    expect_error(sign(get, {.secret = "other"}).bytes(), 403, "SignatureDoesNotMatch");
    expect_error(sign(get, {.clock_error = -16min}).bytes(), 403, "RequestTimeTooSkewed");
    auto no_hash = sign(get);
    no_hash.headers.erase("x-amz-content-sha256");
    expect_error(no_hash.bytes(), 400, "MissingSecurityHeader");
    expect_error(put_with("x-amz-content-sha256", "nonsense"), 400, "InvalidArgument");
    expect_error(put_with("content-md5", "nonsense"), 400, "InvalidDigest");
    expect_error(put_with("content-md5", content_md5("other")), 400, "BadDigest");
    auto changed_body = sign(put);
    changed_body.body = "jello";
    expect_error(changed_body.bytes(), 400, "XAmzContentSHA256Mismatch");
    expect_error(sign({.method = "PUT",
                       .target = "/bucket/x",
                       .headers = {{"transfer-encoding", "chunked"},
                                   {"x-amz-content-sha256", kUnsignedPayload}},
                       .body = "5\r\nhello\r\n0\r\n\r\n"})
                     .bytes(),
                 411, "MissingContentLength");
    expect_error(put_request("/bucket/x", std::string(10'001, 'x')), 400, "EntityTooLarge");
    expect_error(sign({.method = "DELETE", .target = "/bucket/x"}).bytes(), 501, "NotImplemented");
    auto changed_chunk = chunked_upload("/bucket/x", {.data = {"aaaaa"}});
    changed_chunk.chunks[0][changed_chunk.chunks[0].find("\r\n") + 2] = 'z';
    expect_error(changed_chunk.bytes(), 403, "SignatureDoesNotMatch");
    {
        Client holder(server->port());
        ASSERT_TRUE(holder.send(put_head("/bucket/holder", 8'000)));
        ASSERT_TRUE(until([&] {
            return status_of(put_request("/bucket/probe", std::string(8'000, 'x'))) == 503;
        }));
        expect_error(put_request("/bucket/x", std::string(8'000, 'x')), 503, "SlowDown");
    }
    ASSERT_EQ(status_of(get_request("/bucket/x")), 200U);
    disk.fail_flush(disk.flushes_started() + 1);
    expect_error(put_request("/bucket/x", "hello"), 500, "InternalError");
}

TEST_F(ServerTest, ErrorsOfAGetNameTheObjectAndKeepTheirHeaders) {
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello world")), 200U);
    const auto missing = Client(server->port()).request(get_request("/bucket/unknown"));
    ASSERT_TRUE(missing);
    EXPECT_EQ(missing->status, 404U);
    const auto no_such_key = error_in(*missing);
    ASSERT_TRUE(no_such_key) << missing->body;
    EXPECT_EQ(no_such_key->code, "NoSuchKey");
    EXPECT_EQ(no_such_key->resource, "/bucket/unknown");

    const auto outside = Client(server->port()).request(
        sign({.method = "GET", .target = "/bucket/x", .headers = {{"range", "bytes=11-"}}}).bytes());
    ASSERT_TRUE(outside);
    EXPECT_EQ(outside->status, 416U);
    EXPECT_EQ(outside->header("Content-Range"), "bytes */11");
    const auto invalid_range = error_in(*outside);
    ASSERT_TRUE(invalid_range) << outside->body;
    EXPECT_EQ(invalid_range->code, "InvalidRange");
    EXPECT_EQ(invalid_range->resource, "/bucket/x");

    // Neither has a name that could be read, but the client still gets an error it can parse.
    for (const auto& [request, code] : std::map<std::string, std::string>{
             {get_request("/bucket/a%zz"), "InvalidURI"}, {"nonsense\r\n\r\n", ""}}) {
        const auto response = Client(server->port()).request(request);
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, 400U);
        const auto error = error_in(*response);
        ASSERT_TRUE(error) << request << response->body;
        if (!code.empty()) {
            EXPECT_EQ(error->code, code);
        }
    }
}

TEST_F(ServerTest, UnusualNamesGiveValidXmlInErrors) {
    ASSERT_NO_FATAL_FAILURE(start());
    std::vector<std::string> names = {"</Resource><Code>x", "a&b", "&lt;", "\"'", "]]>", "<!--",
                                      "\x01\x1F", "\xFF\xFE", "\xED\xA0\x80"};
    names.insert(names.end(), kUnusualNames.begin(), kUnusualNames.end());
    std::vector<std::pair<std::string, std::string>> targets;  // with the name that each one means
    for (const auto& name : names) targets.emplace_back("/bucket/" + escape(name), name);
    // A client may also send these without escaping them.
    for (const std::string name : {"a<b>&c", "&lt;", "\xFF\xFE", "\xE6\x97\xA5"}) {
        targets.emplace_back("/bucket/" + name, name);
    }
    for (const auto& [target, name] : targets) {
        const auto response = Client(server->port()).request(get_request(target));
        ASSERT_TRUE(response) << target;
        EXPECT_EQ(response->status, 404U) << target;
        const auto error = error_in(*response);
        ASSERT_TRUE(error) << target << " " << response->body;
        EXPECT_EQ(error->code, "NoSuchKey");
        EXPECT_TRUE(is_xml_text(error->resource)) << target;
        // It may be escaped like in a URL, because XML cannot hold every byte.
        EXPECT_EQ(unescape(error->resource), "/bucket/" + name) << response->body;
    }
}

// A client does not expect a body here, and would read it as the start of the next response.
TEST_F(ServerTest, ErrorForAHeadRequestHasNoBody) {
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/x", "hello")), 200U);
    Client client(server->port());
    ASSERT_TRUE(client.send(sign({.method = "HEAD", .target = "/bucket/x"}).bytes()));
    const auto response = client.receive(10s, true);
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 501U);
    ASSERT_TRUE(client.send(get_request("/bucket/x")));
    expect_response(client, "hello");
}

using NameList = std::vector<std::string>;

// The names are escaped as XML needs it, and not like in a URL.
std::string xml_escape(std::string_view text) {
    std::string escaped;
    for (const char c : text) {
        switch (c) {
            case '&': escaped += "&amp;"; break;
            case '<': escaped += "&lt;"; break;
            case '>': escaped += "&gt;"; break;
            case '\r': escaped += "&#13;"; break;  // a plain one is read as a line feed
            default: escaped += c;
        }
    }
    return escaped;
}
std::string entry(const std::string& name, const std::string& more = "") {
    return "<Object><Key>" + xml_escape(name) + "</Key>" + more + "</Object>";
}
std::string delete_xml(const NameList& names, const std::string& more = "") {
    std::string xml = "<Delete>";
    for (const auto& name : names) xml += entry(name);
    return xml + more + "</Delete>";
}
Request delete_request(const std::string& xml, const std::string& target = "/bucket?delete") {
    return sign({.method = "POST", .target = target, .body = xml});
}

struct DeleteResult {
    std::multiset<std::string> deleted;
    std::multimap<std::string, std::string> errors;  // name and code
    bool operator==(const DeleteResult&) const = default;
};
void PrintTo(const DeleteResult& result, std::ostream* out) {
    for (const auto& name : result.deleted) *out << "deleted " << name << "; ";
    for (const auto& [name, code] : result.errors) *out << code << " for " << name << "; ";
}

// Returns nothing if the response is not a result as S3 describes it.
std::optional<DeleteResult> result_in(const Response& response) {
    if (response.status != 200 || response.body.contains('\r')) return std::nullopt;
    const auto xml = xml_in(response);
    if (!xml) return std::nullopt;
    try {
        DeleteResult result;
        for (const auto& [tag, value] : xml->get_child("DeleteResult")) {
            if (tag == "Deleted") {
                result.deleted.insert(value.get<std::string>("Key"));
            } else if (tag == "Error") {
                if (value.get<std::string>("Message").empty()) return std::nullopt;
                result.errors.emplace(value.get<std::string>("Key"),
                                      value.get<std::string>("Code"));
            } else if (tag != "<xmlattr>") {
                return std::nullopt;
            }
        }
        return result;
    } catch (const boost::property_tree::ptree_error&) {
        return std::nullopt;
    }
}

class DeleteObjectsTest : public ServerTest {
protected:
    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(ServerTest::SetUp());
        ASSERT_NO_FATAL_FAILURE(start());
        ASSERT_NO_FATAL_FAILURE(save({"bucket/a", "bucket/b", "bucket/other"}));
    }
    void save(const NameList& names) {
        const std::string text = "hello";
        for (const auto& name : names) {
            ASSERT_TRUE(store->put(name, std::as_bytes(std::span(text)), "tag")) << name;
        }
    }
    void expect_result(const Request& request, const DeleteResult& expected) {
        const auto response = Client(server->port()).request(request.bytes());
        ASSERT_TRUE(response);
        const auto result = result_in(*response);
        ASSERT_TRUE(result) << response->status << " " << response->body;
        EXPECT_EQ(*result, expected);
    }
    // Also checks that nothing was deleted, and that the server still answers.
    void expect_refused(const std::string& request, unsigned status, const std::string& code) {
        const auto response = Client(server->port()).request(request);
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, status);
        const auto error = error_in(*response);
        ASSERT_TRUE(error) << response->body;
        EXPECT_EQ(error->code, code);
        EXPECT_TRUE(is_stored("bucket/a"));
        EXPECT_TRUE(is_stored("bucket/b"));
    }
};

TEST_F(DeleteObjectsTest, NamesInTheListAreDeletedAndOthersStay) {
    expect_result(delete_request(delete_xml({"a", "b"})), {.deleted = {"a", "b"}, .errors = {}});
    EXPECT_FALSE(is_stored("bucket/a"));
    EXPECT_FALSE(is_stored("bucket/b"));
    EXPECT_TRUE(is_stored("bucket/other"));
}

// Clients differ in how they write the target and the XML.
TEST_F(DeleteObjectsTest, OtherWaysToWriteTheSameRequestWork) {
    const NameList bodies = {
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
        "<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" + entry("a") + "</Delete>",
        "<Delete>\n  <Object>\n    <Key>a</Key>\n  </Object>\n</Delete>\n",
        "<Delete><!-- comment --><Object><Key><![CDATA[a]]></Key></Object></Delete>"};
    for (const std::string target : {"/bucket?delete", "/bucket/?delete", "/bucket?delete="}) {
        for (const auto& body : bodies) {
            SCOPED_TRACE(target + " " + body);
            ASSERT_NO_FATAL_FAILURE(save({"bucket/a"}));
            expect_result(delete_request(body, target), {.deleted = {"a"}, .errors = {}});
            EXPECT_FALSE(is_stored("bucket/a"));
        }
    }
}

TEST_F(DeleteObjectsTest, ListSignedByCurlIsDeleted) {
    const auto file = (directory / "curl-list").string();
    std::ofstream(file) << delete_xml({"a"});
    EXPECT_EQ(curl("-X POST --data-binary '@" + file + "'", "/bucket?delete="), "200");
    EXPECT_FALSE(is_stored("bucket/a"));
}

// A client whose response got lost sends the same request again.
TEST_F(DeleteObjectsTest, MissingNamesAreReportedAsDeleted) {
    const auto request = delete_request(delete_xml({"a", "missing", "a"}));
    for (int attempt = 0; attempt < 2; ++attempt) {
        expect_result(request, {.deleted = {"a", "missing"}, .errors = {}});
        EXPECT_FALSE(is_stored("bucket/a"));
    }
}

// As S3 does.
TEST_F(DeleteObjectsTest, RepeatedNameIsReportedOnce) {
    const auto too_long = std::string(ostore::data::RecordFile::kMaxNameSize, 'x');
    expect_result(delete_request(delete_xml({"a", too_long, "a", too_long})),
                  {.deleted = {"a"}, .errors = {{too_long, "KeyTooLongError"}}});
    EXPECT_FALSE(is_stored("bucket/a"));
    // An entry with a version asks for something else, so it has its own result.
    expect_result(delete_request("<Delete>" + entry("b", "<VersionId>1</VersionId>") + entry("b") +
                                 entry("b") + "</Delete>"),
                  {.deleted = {"b"}, .errors = {{"b", "NotImplemented"}}});
    EXPECT_FALSE(is_stored("bucket/b"));
    disk.fail_flush(disk.flushes_started() + 1);
    expect_result(delete_request(delete_xml({"other", "other"})),
                  {.deleted = {}, .errors = {{"other", "InternalError"}}});
}

TEST_F(DeleteObjectsTest, NothingIsReportedBeforeTheDeletesAreFlushed) {
    pause_flushes();
    const auto before = disk.flushes_started();
    Client client(server->port());
    ASSERT_TRUE(client.send(delete_request(delete_xml({"a", "b"})).bytes()));
    ASSERT_TRUE(until([&] { return disk.flushes_started() > before; }));
    EXPECT_FALSE(client.receive(300ms));
    release_flushes();
    const auto response = client.receive();
    ASSERT_TRUE(response);
    EXPECT_EQ(result_in(*response), (DeleteResult{.deleted = {"a", "b"}, .errors = {}}));
}

TEST_F(DeleteObjectsTest, FailedDeletesAreListedWithAnError) {
    disk.fail_flush(disk.flushes_started() + 1);
    expect_result(delete_request(delete_xml({"a", "b"})),
                  {.deleted = {}, .errors = {{"a", "InternalError"}, {"b", "InternalError"}}});
    EXPECT_TRUE(is_stored("bucket/a"));
    EXPECT_TRUE(is_stored("bucket/b"));
}

// Deleting it anyway could delete a version that the client wants to keep.
TEST_F(DeleteObjectsTest, EntryWithAVersionOrAConditionIsNotDeleted) {
    for (const std::string more :
         {"<VersionId>1</VersionId>", "<ETag>\"tag\"</ETag>", "<Size>5</Size>",
          "<LastModifiedTime>Wed, 30 Nov 2011 03:39:05 GMT</LastModifiedTime>"}) {
        SCOPED_TRACE(more);
        ASSERT_NO_FATAL_FAILURE(save({"bucket/b"}));
        expect_result(delete_request("<Delete>" + entry("a", more) + entry("b") + "</Delete>"),
                      {.deleted = {"b"}, .errors = {{"a", "NotImplemented"}}});
        EXPECT_TRUE(is_stored("bucket/a"));
        EXPECT_FALSE(is_stored("bucket/b"));
    }
}

TEST_F(DeleteObjectsTest, NameThatIsTooLongDoesNotStopTheOthers) {
    const std::string too_long(70'000, 'n');
    expect_result(delete_request(delete_xml({"a", too_long})),
                  {.deleted = {"a"}, .errors = {{too_long, "KeyTooLongError"}}});
    EXPECT_FALSE(is_stored("bucket/a"));
}

TEST_F(DeleteObjectsTest, QuietListsOnlyErrors) {
    const auto with_error = entry("a", "<VersionId>1</VersionId>") + entry("b");
    const std::string quiet = "<Quiet>true</Quiet>";
    for (const auto& body : {quiet + with_error, with_error + quiet}) {
        ASSERT_NO_FATAL_FAILURE(save({"bucket/b"}));
        expect_result(delete_request("<Delete>" + body + "</Delete>"),
                      {.deleted = {}, .errors = {{"a", "NotImplemented"}}});
        EXPECT_FALSE(is_stored("bucket/b"));
    }
    expect_result(delete_request(delete_xml({"a"}, quiet)), {});
    EXPECT_FALSE(is_stored("bucket/a"));
    expect_result(delete_request(delete_xml({"b"}, "<Quiet>false</Quiet>")),
                  {.deleted = {"b"}, .errors = {}});
}

TEST_F(DeleteObjectsTest, AThousandNamesAreAcceptedAndOneMoreIsNot) {
    NameList names = {"a"};
    while (names.size() < 1000) names.push_back("name-" + std::to_string(names.size()));
    names.push_back("b");
    expect_refused(delete_request(delete_xml(names)).bytes(), 400, "MalformedXML");
    names.erase(names.end() - 2);
    ASSERT_EQ(names.size(), 1000U);
    expect_result(delete_request(delete_xml(names)),
                  {.deleted = {names.begin(), names.end()}, .errors = {}});
    EXPECT_FALSE(is_stored("bucket/a"));
    EXPECT_FALSE(is_stored("bucket/b"));
}

// Each of these names "a" before the mistake, if it can.
TEST_F(DeleteObjectsTest, NothingIsDeletedIfTheXmlIsWrong) {
    const auto a = entry("a");
    std::string nested = "<Delete>" + a;
    for (int i = 0; i < 200'000; ++i) nested += "<a>";
    const NameList bodies = {
        "",
        "nonsense",
        "<Delete>" + a,                                            // cut off
        "<Delete>" + a + "<Object><Key>b</X></Object></Delete>",   // wrong end tag
        "<Delete>" + a + "<Object><Key>b&c</Key></Object></Delete>",
        "<Delete>" + a + "<Object><Key>\xFF\xFE</Key></Object></Delete>",
        "<Delete>" + a + "<Object><Key>&#1;</Key></Object></Delete>",
        delete_xml({"a"}) + delete_xml({"b"}),                     // two documents
        "<Delete></Delete>",
        "<Remove>" + a + "</Remove>",
        "<Delete>" + a + "<Object></Object></Delete>",             // no name
        "<Delete>" + a + "<Object><Key></Key></Object></Delete>",  // empty name
        "<Delete>" + a + "<Object><Key>b</Key><Key>c</Key></Object></Delete>",
        "<Delete>" + a + "<Object><Key>b<Key>c</Key></Key></Object></Delete>",
        "<Delete>" + a + "<Key>b</Key></Delete>",                  // outside an object
        "<Delete>" + a + "text</Delete>",
        "<Delete>" + a + entry("b", "<OnlyIf>x</OnlyIf>") + "</Delete>",
        delete_xml({"a"}, "<Quiet>maybe</Quiet>"),
        nested,
        "<!DOCTYPE Delete>" + delete_xml({"a"}),
        "<!DOCTYPE Delete [<!ENTITY e \"a\">]><Delete><Object><Key>&e;</Key></Object></Delete>"};
    for (const auto& body : bodies) {
        SCOPED_TRACE(body.substr(0, 120));
        expect_refused(delete_request(body).bytes(), 400, "MalformedXML");
    }
}

TEST_F(DeleteObjectsTest, NothingIsDeletedIfTheBodyIsNotWhatWasSent) {
    const auto with = [](const std::string& name, const std::string& value) {
        return sign({.method = "POST",
                     .target = "/bucket?delete",
                     .headers = {{name, value}},
                     .body = delete_xml({"a"})})
            .bytes();
    };
    auto changed = delete_request(delete_xml({"other"}));
    changed.body = delete_xml({"a"});
    changed.announced_size = changed.body.size();
    expect_refused(changed.bytes(), 400, "XAmzContentSHA256Mismatch");
    expect_refused(with("content-md5", content_md5("other")), 400, "BadDigest");
    expect_refused(with("x-amz-checksum-crc32", checksum("crc32", "other")), 400, "BadDigest");
    const Request unsigned_list{
        .method = "POST", .target = "/bucket?delete", .body = delete_xml({"a"})};
    expect_refused(sign(unsigned_list, {.secret = "other"}).bytes(), 403, "SignatureDoesNotMatch");
    const auto md5 = content_md5(delete_xml({"a"}));
    EXPECT_EQ(status_of(with("content-md5", md5)), 200U);
    EXPECT_FALSE(is_stored("bucket/a"));
}

TEST_F(DeleteObjectsTest, ListCanArriveInChunks) {
    const auto xml = delete_xml({"a"});
    const UploadOptions options{.format = kSignedChunksAndTrailer,
                                .data = {xml.substr(0, 20), xml.substr(20)},
                                .method = "POST"};
    auto changed = chunked_upload("/bucket?delete", options);
    changed.chunks[0][changed.chunks[0].find("\r\n") + 2] = 'z';
    expect_refused(changed.bytes(), 403, "SignatureDoesNotMatch");
    const auto list = chunked_upload("/bucket?delete", options).bytes();
    const auto response = Client(server->port()).request(list);
    ASSERT_TRUE(response);
    EXPECT_EQ(result_in(*response), (DeleteResult{.deleted = {"a"}, .errors = {}}));
    EXPECT_FALSE(is_stored("bucket/a"));
}

// Reading the XML makes copies of the names, which the memory for bodies does not include.
TEST_F(DeleteObjectsTest, ListThatIsFarTooLargeIsRefusedBeforeItArrives) {
    Request request{.method = "POST",
                    .target = "/bucket?delete",
                    .headers = {{"x-amz-content-sha256", kUnsignedPayload}},
                    .announced_size = 16 * 1024 * 1024 + 1};
    expect_refused(sign(request).head(), 400, "EntityTooLarge");
}

// The parser can hand over a name in pieces. A lost piece could name another object.
TEST_F(DeleteObjectsTest, UnusualNamesAreReadAndWrittenBackWhole) {
    NameList names = {"a&b<c", "c",     "]]>",      "\"'",     " spaces ", "two\nlines", "\rx\r\n",
                      "a%20b", "a+b?c", "/slashes", "../up/x", "</Key>",   "&amp;"};
    names.insert(names.end(), kUnusualNames.begin(), kUnusualNames.end());
    for (const auto& name : names) {
        SCOPED_TRACE(name);
        // All others must stay, so each name is deleted on its own.
        NameList all;
        for (const auto& each : names) all.push_back("bucket/" + each);
        ASSERT_NO_FATAL_FAILURE(save(all));
        expect_result(delete_request(delete_xml({name})), {.deleted = {name}, .errors = {}});
        for (const auto& each : names) EXPECT_EQ(is_stored("bucket/" + each), each != name) << each;
    }
}

TEST_F(DeleteObjectsTest, OnlyNamesInTheBucketOfTheTargetAreDeleted) {
    ASSERT_NO_FATAL_FAILURE(save({"a", "second/a", "bucket/second/a"}));
    expect_result(delete_request(delete_xml({"a", "second/a"})),
                  {.deleted = {"a", "second/a"}, .errors = {}});
    EXPECT_FALSE(is_stored("bucket/a"));
    EXPECT_FALSE(is_stored("bucket/second/a"));
    EXPECT_TRUE(is_stored("a"));
    EXPECT_TRUE(is_stored("second/a"));
}

// Each of these asks for something else, or names no bucket.
TEST_F(DeleteObjectsTest, OtherPostRequestsDeleteNothing) {
    ASSERT_NO_FATAL_FAILURE(save({"a", "bucket/x/a"}));
    for (const std::string target :
         {"/bucket", "/bucket?uploads", "/bucket?delete&versionId=1",
          "/bucket/x?delete", "/?delete"}) {
        SCOPED_TRACE(target);
        const auto status = status_of(delete_request(delete_xml({"a"}), target).bytes());
        EXPECT_GE(status, 400U);
        EXPECT_LE(status, 501U);
        for (const std::string name : {"a", "bucket/a", "bucket/x/a"}) EXPECT_TRUE(is_stored(name));
    }
}

Request expecting_put(const std::string& target, const std::string& body) {
    return expecting(sign({.method = "PUT", .target = target, .body = body}));
}
// Sends the headers, and the body only after a 100. Returns the final response.
std::optional<Response> send_when_told(Client& client, const Request& request) {
    if (!client.send(request.head())) return std::nullopt;
    const auto go_on = client.receive();
    if (!go_on || go_on->status != 100) {
        ADD_FAILURE() << "got " << (go_on ? go_on->status : 0) << " instead of 100";
        return std::nullopt;
    }
    return client.request(request.body);
}

TEST_F(ServerTest, ClientThatAsksIsToldToSendItsBody) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    // Twice, because the connection must still be usable after the first.
    for (const std::string name : {"a", "b"}) {
        const auto response = send_when_told(client, expecting_put("/bucket/" + name, "hello"));
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, 200U);
        EXPECT_EQ(Client(server->port()).request(get_request("/bucket/" + name))->body, "hello");
    }
}

TEST_F(ServerTest, ClientIsNotToldToSendABodyThatWillBeRefused) {
    options.body_memory = 10'000;
    ASSERT_NO_FATAL_FAILURE(start());
    const auto first_status = [&](const Request& request) {
        Client client(server->port());
        client.send(request.head());
        const auto response = client.receive(3s);
        return response ? response->status : 0;
    };
    const Request put{.method = "PUT", .target = "/bucket/x", .body = "hello"};
    EXPECT_EQ(first_status(expecting(put)), 403U);
    EXPECT_EQ(first_status(expecting(sign(put, {.secret = "other"}))), 403U);
    EXPECT_EQ(first_status(expecting_put("/bucket/a%zz", "hello")), 400U);
    EXPECT_EQ(first_status(expecting_put("/bucket/x", std::string(10'001, 'x'))), 400U);
    EXPECT_EQ(first_status(expecting_put("/bucket/x?partNumber=1&uploadId=2", "hello")), 501U);
}

TEST_F(ServerTest, ClientThatDoesNotAskIsNotToldToSendItsBody) {
    ASSERT_NO_FATAL_FAILURE(start());
    Client client(server->port());
    ASSERT_TRUE(client.send(put_head("/bucket/x", 5)));
    EXPECT_FALSE(client.receive(200ms));
}

TEST_F(ServerTest, ClientThatAsksButDoesNotWaitIsServed) {
    ASSERT_NO_FATAL_FAILURE(start());
    const std::string large(5'000'000, 'x');
    for (const auto& body : {std::string("hello"), std::string(), large}) {
        Client client(server->port());
        ASSERT_TRUE(client.send(expecting_put("/bucket/x", body).bytes()));
        auto response = client.receive();
        // The server may leave out the 100 if it has part of the body already.
        if (response && response->status == 100) response = client.receive();
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, 200U);
        EXPECT_TRUE(Client(server->port()).request(get_request("/bucket/x"))->body == body);
    }
}

TEST_F(ServerTest, ClientThatAsksCanSendSignedChunks) {
    ASSERT_NO_FATAL_FAILURE(start());
    const auto upload = chunked_upload("/bucket/x", {.data = {"hel", "lo"}});
    auto request = expecting(upload.request);
    request.body = upload.body();
    Client client(server->port());
    const auto response = send_when_told(client, request);
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 200U);
    EXPECT_EQ(Client(server->port()).request(get_request("/bucket/x"))->body, "hello");
}

TEST_F(ServerTest, ClientThatAsksCanSendAListToDelete) {
    ASSERT_NO_FATAL_FAILURE(start());
    ASSERT_EQ(status_of(put_request("/bucket/a", "hello")), 200U);
    Request list{.method = "POST",
                 .target = "/bucket?delete",
                 .body = "<Delete><Object><Key>a</Key></Object></Delete>"};
    list.headers["content-md5"] = base64(digest(EVP_md5(), list.body));
    Client client(server->port());
    const auto response = send_when_told(client, expecting(sign(list)));
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 200U);
    EXPECT_FALSE(is_stored("bucket/a"));
}

TEST_F(ServerTest, ClientThatIsToldToSendButIsSilentIsDisconnected) {
    options.body_memory = 10'000;
    options.idle_limit = 1s;
    ASSERT_NO_FATAL_FAILURE(start());
    const std::string body(8'000, 'x');
    Client silent(server->port());
    ASSERT_TRUE(silent.send(expecting_put("/bucket/silent", body).head()));
    const auto go_on = silent.receive();
    ASSERT_TRUE(go_on);
    EXPECT_EQ(go_on->status, 100U);
    EXPECT_TRUE(silent.is_closed_by_server());
    EXPECT_EQ(status_of(put_request("/bucket/x", body)), 200U);
}

// HTTP/1.0 has no 100, so such a client would take it for the final response.
TEST_F(ServerTest, OldClientIsNotToldToSendItsBody) {
    ASSERT_NO_FATAL_FAILURE(start());
    const auto request = expecting_put("/bucket/x", "hello");
    auto head = request.head();
    head.replace(head.find("HTTP/1.1"), 8, "HTTP/1.0");
    Client client(server->port());
    ASSERT_TRUE(client.send(head));
    EXPECT_FALSE(client.receive(200ms));
    const auto response = client.request(request.body);
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 200U);
}

TEST_F(MemoryWaitTest, ClientIsToldToSendItsBodyOnceItsMemoryIsFree) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(10s));
    const auto request = expecting_put("/bucket/x", large);
    Client waiting(server->port());
    ASSERT_NO_FATAL_FAILURE(send(waiting, request.head()));
    EXPECT_FALSE(waiting.receive(200ms));
    finish_holder();
    const auto go_on = waiting.receive();
    ASSERT_TRUE(go_on);
    EXPECT_EQ(go_on->status, 100U);
    ASSERT_TRUE(waiting.send(request.body));
    expect_response(waiting, "");
}

TEST_F(MemoryWaitTest, ClientThatGetsNoMemoryIsNotToldToSendItsBody) {
    ASSERT_NO_FATAL_FAILURE(start_with_full_memory(200ms));
    Client refused(server->port());
    ASSERT_TRUE(refused.send(expecting_put("/bucket/x", large).head()));
    const auto response = refused.receive();
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 503U);
    finish_holder();
}

}  // namespace
