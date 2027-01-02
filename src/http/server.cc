#include "http/server.h"

#include <algorithm>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/write.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <charconv>
#include <cstdint>
#include <exception>
#include <expected>
#include <format>
#include <limits>
#include <list>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "data/record_file.h"
#include "http/body.h"
#include "http/delete_objects.h"
#include "http/digest.h"
#include "http/s3_error.h"
#include "http/signature.h"

namespace ostore::http {
namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace protocol = boost::beast::http;
using asio::ip::tcp;
using boost::system::error_code;
using data::ErrorCode;
using protocol::status;
using Parser = protocol::request_parser<protocol::vector_body<unsigned char>>;

constexpr std::size_t kReadSize = 65536;
// Of a list of objects to delete. Reading it makes copies, which the memory for bodies does not
// include. S3 allows 1000 names of 1024 bytes, which is far less.
constexpr std::uint64_t kMaxListSize = 16 * 1024 * 1024;

// Reports errors in this variable instead of throwing them.
auto redirect(error_code& error) { return asio::redirect_error(asio::use_awaitable, error); }

// The object's name.
std::expected<std::string, S3Error> name_of(std::string_view target) {
    // What follows the "?" can ask for something else than the object.
    if (target.contains('?')) return std::unexpected(errors::kNotImplemented);
    if (target.size() < 2 || target.front() != '/') return std::unexpected(errors::kInvalidUri);
    auto name = unescape(target.substr(1));
    if (!name) return std::unexpected(errors::kInvalidUri);
    return std::move(*name);
}

// A number too large for 64 bits becomes the largest one, which is past the end of any object.
std::optional<std::uint64_t> parse_position(std::string_view text) {
    std::uint64_t number = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), number);
    if (error == std::errc::invalid_argument || end != text.data() + text.size()) return {};
    if (error == std::errc::result_out_of_range) return std::numeric_limits<std::uint64_t>::max();
    return number;
}

// The part that a Range header asks for: "bytes=0-4", "bytes=5-" or "bytes=-5". Returns nothing for
// anything else, also for several ranges. HTTP allows ignoring those, so they get the whole object.
std::optional<store::Part> parse_range(std::string_view text) {
    constexpr std::string_view kUnit = "bytes=";
    if (!beast::iequals(text.substr(0, kUnit.size()), kUnit)) return std::nullopt;
    text.remove_prefix(kUnit.size());
    const auto dash = text.find('-');
    if (dash == text.npos) return std::nullopt;
    const auto last = parse_position(text.substr(dash + 1));
    if (dash == 0) return last ? std::optional<store::Part>(store::Last{*last}) : std::nullopt;
    const auto first = parse_position(text.substr(0, dash));
    if (!first) return std::nullopt;
    if (dash + 1 == text.size()) return store::FromTo{*first};
    if (!last || *last < *first) return std::nullopt;
    return store::FromTo{*first, *last};
}

// The ETag inside an If-Range header. Returns nothing if it is not in quotes, as with a weak ETag or
// a date. Those never match an object.
std::optional<std::string_view> parse_if_range(std::string_view text) {
    if (text.size() < 2 || text.front() != '"' || text.back() != '"') return std::nullopt;
    return text.substr(1, text.size() - 2);
}

// The bucket that a POST wants to delete objects from. No other POST is supported.
std::expected<std::string, S3Error> bucket_to_delete_from(std::string_view target) {
    const auto question = target.find('?');
    const auto query = question == target.npos ? "" : target.substr(question + 1);
    if (query != "delete" && query != "delete=") return std::unexpected(errors::kNotImplemented);
    auto path = target.substr(0, question);
    if (path.ends_with('/')) path.remove_suffix(1);
    auto bucket = name_of(path);
    if (bucket && bucket->contains('/')) return std::unexpected(errors::kNotImplemented);
    return bucket;
}

S3Error s3_error(const data::Error& error) {
    return error.code == ErrorCode::invalid ? errors::kInvalidArgument : errors::kInternalError;
}

// Whether a PUT asks for more than saving its body: to copy another object, or to save only under a
// condition. A server that ignores these replaces objects that the client wants to keep.
bool is_copy_or_conditional(const RequestHead& request) {
    return request.count("x-amz-copy-source") > 0 || request.count("if-none-match") > 0 ||
           request.count("if-match") > 0;
}

// Whether the client may hold back its body until it gets a 100. HTTP/1.0 does not have that.
bool waits_for_permission(const RequestHead& request) {
    return request.version() >= 11 &&
           beast::iequals(values_of(request, "expect").value_or(""), "100-continue");
}

// The memory for request bodies. Whoever finds too little of it left waits in a queue. Only used by
// the thread that runs the connections.
class BodyMemory {
public:
    BodyMemory(asio::io_context& events, std::uint64_t limit) : events_(events), left_(limit) {}

    // Returns whether the memory was taken. If so, it must be given back.
    asio::awaitable<bool> take(std::uint64_t size, std::chrono::milliseconds longest_wait) {
        // Those who wait already go first, even if this one would fit.
        if (waiting_.empty() && size <= left_) {
            left_ -= size;
            co_return true;
        }
        Waiting self{size, asio::steady_timer(events_, longest_wait)};
        waiting_.push_back(&self);
        error_code ignored;
        co_await self.wake.async_wait(redirect(ignored));
        // Not decided by the timer, which may run out just after the memory was assigned.
        if (self.has_memory) co_return true;
        waiting_.remove(&self);
        serve_queue();  // those behind it may fit
        co_return false;
    }
    void give_back(std::uint64_t size) {
        left_ += size;
        serve_queue();
    }
    // Everyone who waits is refused now.
    void stop_waiting() {
        for (auto* waiting : waiting_) waiting->wake.cancel();
        waiting_.clear();
    }

private:
    struct Waiting {
        std::uint64_t size;
        asio::steady_timer wake;  // runs out at the time limit, or is cancelled earlier
        bool has_memory = false;
    };

    void serve_queue() {
        while (!waiting_.empty() && waiting_.front()->size <= left_) {
            auto& next = *waiting_.front();
            waiting_.pop_front();
            // Taken here and not when it wakes up, so that nobody else can take it in between.
            left_ -= next.size;
            next.has_memory = true;
            next.wake.cancel();
        }
    }

    asio::io_context& events_;
    std::uint64_t left_;
    std::list<Waiting*> waiting_;  // in the order in which they arrived
};

// Gives back memory that was taken, when it is destroyed.
class Reservation {
public:
    Reservation(BodyMemory& memory, std::uint64_t size) : memory_(memory), size_(size) {}
    ~Reservation() { memory_.give_back(size_); }
    Reservation(const Reservation&) = delete;
    Reservation& operator=(const Reservation&) = delete;

private:
    BodyMemory& memory_;
    std::uint64_t size_;
};

struct Connection {
    explicit Connection(tcp::socket socket) : stream(std::move(socket)) {}
    beast::tcp_stream stream;
    beast::flat_buffer buffer;  // received, but not parsed yet
    bool answering = false;     // a whole request has arrived, and its response is not sent yet
};

enum class Received { complete, malformed, disconnected };

struct Reply {
    status code;
    std::vector<std::byte> body = {};
    std::string etag = {};  // without its quotes, or empty if there is no object to describe
    std::string content_range = {};  // which bytes of the object these are, if not all of them
    std::string_view content_type = {};
    std::optional<S3Error> error = {};  // the body is made from it just before sending
};

constexpr std::string_view kXml = "application/xml";

std::vector<std::byte> to_bytes(std::string_view text) {
    const auto bytes = std::as_bytes(std::span(text));
    return {bytes.begin(), bytes.end()};
}

Reply refused(const S3Error& error) {
    return {.code = error.status, .content_type = kXml, .error = error};
}

}  // namespace

// One thread runs every connection, so what they share needs no lock. Anything that waits for the
// store runs on the workers instead.
class Server::Impl {
public:
    Impl(store::ObjectStore& store, const Options& options)
        : store_(store),
          options_(options),
          put_workers_(options.put_workers),
          get_workers_(options.get_workers) {
        const tcp::endpoint endpoint(asio::ip::make_address(options.address), options.port);
        acceptor_.open(endpoint.protocol());
        acceptor_.set_option(tcp::acceptor::reuse_address(true));
        acceptor_.bind(endpoint);
        acceptor_.listen();
        port_ = acceptor_.local_endpoint().port();
        asio::co_spawn(events_, accept(), asio::detached);
        thread_ = std::thread([this] { events_.run(); });
    }
    ~Impl() {
        asio::post(events_, [this] {
            stopping_ = true;
            acceptor_.close();
            body_memory_.stop_waiting();
            for (auto* connection : connections_) {
                if (!connection->answering) connection->stream.cancel();
            }
        });
        thread_.join();  // returns once every connection has ended
        put_workers_.join();
        get_workers_.join();
    }
    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;

    std::uint16_t port() const { return port_; }

private:
    asio::awaitable<void> accept() {
        while (!stopping_) {
            error_code error;
            auto socket = co_await acceptor_.async_accept(redirect(error));
            if (stopping_) co_return;
            if (!error) {
                asio::co_spawn(events_, serve(std::move(socket)), asio::detached);
                continue;
            }
            // For example, too many open files. Trying again at once would use a whole core.
            asio::steady_timer pause(events_, std::chrono::milliseconds(100));
            co_await pause.async_wait(redirect(error));
        }
    }

    asio::awaitable<void> serve(tcp::socket socket) {
        Connection connection(std::move(socket));
        connections_.insert(&connection);
        // Also runs if something throws, for example because there is no memory left.
        const auto forget = [this](Connection* ended) { connections_.erase(ended); };
        const std::unique_ptr<Connection, decltype(forget)> registered(&connection, forget);
        error_code ignored;
        connection.stream.socket().set_option(tcp::no_delay(true), ignored);
        while (co_await serve_one(connection)) {
        }
    }

    // Returns whether the connection can take another request.
    asio::awaitable<bool> serve_one(Connection& connection) {
        Parser parser;
        parser.body_limit(boost::none);  // limited by the memory for all bodies instead
        auto reply = co_await answer(connection, parser);
        if (!reply) co_return false;
        connection.answering = true;
        // The client would read a body after HEAD as the start of the next response.
        if (reply->error && parser.get().method() != protocol::verb::head) {
            const std::string_view target = parser.get().target();
            reply->body = to_bytes(to_xml(*reply->error, target.substr(0, target.find('?')),
                                          std::format("{:016X}", next_request_id_++)));
        }
        const bool all_read = parser.is_done();
        const bool keep = all_read && parser.keep_alive() && !stopping_;
        const bool sent = co_await send(connection, *reply, keep);
        connection.answering = false;
        if (sent && !all_read) co_await discard_rest(connection);
        co_return sent && keep && !stopping_;
    }

    // Returns nothing if the client is gone.
    asio::awaitable<std::optional<Reply>> answer(Connection& connection, Parser& parser) {
        const auto head = co_await receive(connection, parser, [&] { return parser.is_header_done(); });
        if (head == Received::disconnected) co_return std::nullopt;
        if (head == Received::malformed) co_return refused(errors::kInvalidRequest);

        const auto& request = parser.get();
        const auto signature = check_signature(
            request, Key{options_.access_key_id, options_.secret_access_key},
            std::chrono::system_clock::now());
        if (!signature) co_return refused(signature.error());
        const auto claims = body_claims(request, *signature);
        if (!claims) co_return refused(claims.error());
        const bool is_list = request.method() == protocol::verb::post;
        const auto name =  // of an object, or of the bucket for a list of objects to delete
            is_list ? bucket_to_delete_from(request.target()) : name_of(request.target());
        if (!name) co_return refused(name.error());
        if (request.method() == protocol::verb::get) {
            connection.answering = true;
            connection.stream.expires_never();
            auto part = parse_range(values_of(request, "range").value_or(""));
            // The client wants the part only if it has the rest of this same version already.
            const auto if_range = values_of(request, "if-range");
            const auto only_if = if_range ? parse_if_range(*if_range) : std::nullopt;
            if (if_range && !only_if) part.reset();
            auto object = co_await on_worker(get_workers_, [&] {
                return store_.get(*name, part.value_or(store::FromTo{}), only_if);
            }); //like in typescript
            if (!object) co_return refused(s3_error(object.error()));
            if (!*object) co_return refused(errors::kNoSuchKey);
            auto& [bytes, etag, offset, object_size] = **object;
            if (only_if && *only_if != etag) part.reset();  // the store returned the whole object
            // The last bytes of an empty object are the whole object (RFC 9110, section 14.1.2).
            const auto* last = part ? std::get_if<store::Last>(&*part) : nullptr;
            if (last && last->count > 0 && object_size == 0) part.reset();
            if (!part) co_return Reply{status::ok, std::move(bytes), std::move(etag)};
            if (bytes.empty()) {
                auto reply = refused(errors::kInvalidRange);
                reply.content_range = std::format("bytes */{}", object_size);
                co_return reply;
            }
            auto content_range =
                std::format("bytes {}-{}/{}", offset, offset + bytes.size() - 1, object_size);
            co_return Reply{status::partial_content, std::move(bytes), std::move(etag),
                            std::move(content_range)};
        }
        if (!is_list && request.method() != protocol::verb::put) {
            co_return refused(errors::kNotImplemented);
        }
        if (!is_list && is_copy_or_conditional(request)) co_return refused(errors::kNotImplemented);
        const auto max_size =
            is_list ? std::min(kMaxListSize, options_.body_memory) : options_.body_memory;
        auto size = parser.content_length();
        // Without a Content-Length, HTTP sends the body in chunks of its own, which the parser
        // removes. The client must still say how large the object is, so that its memory can be
        // reserved before it arrives.
        const bool http_chunks =
            !size && beast::iequals(values_of(request, "transfer-encoding").value_or(""), "chunked");
        if (http_chunks && claims->chunks) {
            const auto object_size = claims->chunks->object_size;
            if (object_size > max_size) co_return refused(errors::kEntityTooLarge);
            size = room_for_chunks(object_size);
            parser.body_limit(size);
        }
        if (!size) co_return refused(errors::kMissingContentLength);
        if (*size > max_size) co_return refused(errors::kEntityTooLarge);
        if (stopping_) co_return std::nullopt;
        if (!co_await body_memory_.take(*size, options_.memory_wait)) {
            if (stopping_) co_return std::nullopt;
            co_return refused(errors::kSlowDown);
        }
        const Reservation reservation(body_memory_, *size);
        // At once, because a vector that grows step by step can take twice the memory it needs.
        parser.get().body().reserve(*size);
        parser.eager(true);
        // Not earlier, so that a client that gets no memory does not send its body for nothing.
        if (*size > 0 && waits_for_permission(request) && connection.buffer.size() == 0 &&
            !co_await send_continue(connection)) {
            co_return std::nullopt;
        }
        const auto body = co_await receive(connection, parser, [&] { return parser.is_done(); });
        if (body == Received::disconnected) co_return std::nullopt;
        if (body == Received::malformed) {
            parser.get().body() = {};  // free it before its reservation ends
            co_return refused(errors::kInvalidRequest);
        }

        connection.answering = true;
        connection.stream.expires_never();
        auto reply = co_await on_worker(put_workers_, [&] {
            const auto object =
                open_body(std::as_writable_bytes(std::span(parser.get().body())), *claims);
            if (!object) return refused(object.error());
            if (is_list) return delete_objects(*name, *object);
            auto etag = hex(digest(EVP_md5(), object->data(), object->size()));
            const auto saved = store_.put(*name, *object, etag);
            if (!saved) return refused(s3_error(saved.error()));
            return Reply{status::ok, {}, std::move(etag)};
        });
        parser.get().body() = {};  // free it before its reservation ends
        co_return reply;
    }

    // Runs on a worker, because it waits for the disk.
    Reply delete_objects(const std::string& bucket, std::span<const std::byte> xml) {
        auto list = parse_delete_list(xml);
        if (!list) return refused(list.error());
        std::vector<DeleteOutcome> outcomes;
        std::vector<std::string> names;
        std::set<std::string> seen;
        for (auto& [key, has_condition] : list->entries) {
            // Like S3, report a repeated name once.
            if (!has_condition && !seen.insert(key).second) continue;
            auto name = bucket + "/" + key;
            std::optional<S3Error> error;
            if (has_condition) {
                error = errors::kNotImplemented;
            } else if (name.size() > data::RecordFile::kMaxNameSize) {
                error = errors::kKeyTooLong;
            } else {
                names.push_back(std::move(name));
            }
            outcomes.push_back({std::move(key), error});
        }
        if (!names.empty()) {
            if (const auto removed = store_.remove_all(names); !removed) {
                for (auto& outcome : outcomes) {
                    if (!outcome.error) outcome.error = s3_error(removed.error());
                }
            }
        }
        return {.code = status::ok,
                .body = to_bytes(to_xml(outcomes, list->quiet)),
                .content_type = kXml};
    }

    asio::awaitable<Received> receive(Connection& connection, Parser& parser, auto is_complete) {
        while (!is_complete()) {
            error_code error = protocol::error::need_more;
            if (connection.buffer.size() > 0) {
                connection.buffer.consume(parser.put(connection.buffer.data(), error));
            }
            if (!error) continue;
            if (error != protocol::error::need_more) co_return Received::malformed;
            if (stopping_) co_return Received::disconnected;
            // Set again for every piece, so that it limits silence and not the whole request.
            connection.stream.expires_after(options_.idle_limit);
            const auto got = co_await connection.stream.async_read_some(
                connection.buffer.prepare(kReadSize), redirect(error));
            if (error) co_return Received::disconnected;
            connection.buffer.commit(got);
        }
        co_return Received::complete;
    }

    // Tells the client to send its body. The response to the request still follows.
    asio::awaitable<bool> send_continue(Connection& connection) {
        constexpr std::string_view kContinue = "HTTP/1.1 100 Continue\r\n\r\n";
        error_code error;
        connection.stream.expires_after(options_.idle_limit);
        co_await asio::async_write(connection.stream, asio::buffer(kContinue), redirect(error));
        co_return !error;
    }

    asio::awaitable<bool> send(Connection& connection, const Reply& reply, bool keep_alive) {
        using Body = protocol::span_body<const char>;
        protocol::response<Body> response(reply.code, 11);
        response.body() = {reinterpret_cast<const char*>(reply.body.data()), reply.body.size()};
        if (!reply.content_type.empty()) {
            response.set(protocol::field::content_type, reply.content_type);
        }
        if (!reply.etag.empty()) response.set(protocol::field::etag, '"' + reply.etag + '"');
        if (!reply.content_range.empty()) {
            response.set(protocol::field::content_range, reply.content_range);
        }
        response.keep_alive(keep_alive);
        response.prepare_payload();
        protocol::response_serializer<Body> serializer(response);
        connection.stream.expires_after(options_.idle_limit);
        while (!serializer.is_done()) {
            error_code error;
            co_await protocol::async_write_some(connection.stream, serializer, redirect(error));
            if (error) co_return false;
            // While stopping, a slow client may not hold up the server for longer than the limit.
            if (!stopping_) connection.stream.expires_after(options_.idle_limit);
        }
        co_return true;
    }

    // Closing a connection that still has unread bytes can destroy the response on its way to the
    // client. So this waits until the client closes it, but not for longer than the limit.
    asio::awaitable<void> discard_rest(Connection& connection) {
        error_code error;
        connection.stream.socket().shutdown(tcp::socket::shutdown_send, error);
        connection.stream.expires_after(options_.idle_limit);
        while (!error && !stopping_) {
            connection.buffer.clear();
            co_await connection.stream.async_read_some(connection.buffer.prepare(kReadSize),
                                                       redirect(error));
        }
    }

    // Runs this on one of these workers, while the event loop goes on with other connections. The
    // caller is paused until it is done, even if the client leaves, so it may use the caller's
    // variables.
    template <typename Work>
    asio::awaitable<std::invoke_result_t<Work>> on_worker(asio::thread_pool& workers, Work work) {
        using Value = std::invoke_result_t<Work>;
        co_return co_await asio::co_spawn( //puts job in worker queue
            workers, [&work]() -> asio::awaitable<Value> { co_return work(); }, //free worker does the task (co_awaited)
            asio::use_awaitable); //co_return gives the result to answer
    }

    store::ObjectStore& store_;
    const Options options_;
    std::uint16_t port_ = 0;
    asio::thread_pool put_workers_;
    asio::thread_pool get_workers_;
    asio::io_context events_{1};
    tcp::acceptor acceptor_{events_};
    // Only used by the thread that runs the connections.
    std::set<Connection*> connections_;
    BodyMemory body_memory_{events_, options_.body_memory};
    // Starts at random, so that ids from before a restart are unlikely to be used again.
    std::uint64_t next_request_id_ = std::uint64_t{std::random_device{}()} << 32;
    bool stopping_ = false;
    std::thread thread_;
};

Server::Server(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
Server::~Server() = default;
std::uint16_t Server::port() const { return impl_->port(); }

data::Result<std::unique_ptr<Server>> Server::start(store::ObjectStore& store,
                                                    const Options& options) {
    if (options.access_key_id.empty() || options.secret_access_key.empty()) {
        return std::unexpected(data::Error{ErrorCode::invalid, "start: the access key is missing"});
    }
    try {
        return std::unique_ptr<Server>(new Server(std::make_unique<Impl>(store, options)));
    } catch (const std::exception& error) {
        return std::unexpected(data::Error{ErrorCode::io, std::string("start: ") + error.what()});
    }
}

}  // namespace ostore::http
