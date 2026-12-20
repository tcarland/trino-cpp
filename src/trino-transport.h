#pragma once

/*  Internal: the HTTP transport behind trino::Client.
 *
 *  Not installed and not part of the public API. One Transport per Client
 *  keeps a libcurl easy handle, so connections (and TLS sessions) are
 *  reused between requests. The retry decisions are pure functions so they
 *  can be unit-tested without a server. See docs/design-session-control.md
 *  §4.1, §4.4 and §5.4.
 */

#include "trino-protocol.h"
#include "trino-query.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <optional>
#include <string>
#include <vector>

namespace trino {
namespace detail {

enum class Method { Get, Post, Delete };

/** How a request failed before an HTTP status arrived. **/
enum class Failure {
    None,          // an HTTP response was received (see Attempt::httpCode)
    Timeout,       // connect or request timeout
    Connection,    // resolve, connect, TLS handshake, send or receive error
    Aborted,       // stopped by the Interrupt (cancel() or queryTimeout)
    Other          // anything else (bad URL, certificate problem, ...)
};


// ── Cancellation ────────────────────────────────────────────────────────────────

// cancel() must be async-signal-safe: plain loads and stores of a lock-free
// atomic, nothing else.
static_assert(std::atomic<uint64_t>::is_always_lock_free,
              "Client::cancel() needs a lock-free std::atomic<uint64_t>");

enum class Stop { None, Requested, Timeout };


/** Whether the running operation should stop: cancel() was called for
  * it, or its deadline (queryTimeout) has passed. Safe to call from a
  * libcurl callback.
 **/
struct Interrupt {
    using Clock = std::chrono::steady_clock;

    const std::atomic<uint64_t> *    cancelRequested = nullptr;
    uint64_t                         operation       = 0;
    std::optional<Clock::time_point> deadline;

    Stop  check() const noexcept;
};


/** The state behind Client::cancel(), kept at a fixed address so another
  * thread (or a signal handler) can reach it while the Client runs.
 **/
struct OperationState {
    std::atomic<uint64_t>  active          { 0 };   // running operation's id; 0: none
    std::atomic<uint64_t>  cancelRequested { 0 };   // id that cancel() was called for
    uint64_t               lastId          = 0;     // touched by the running thread only
    Interrupt              interrupt;
};


/** Marks one public call as the running operation. Only the outermost
  * scope counts: a nested one (execute() inside insert()) changes nothing,
  * so cancel() and the deadline cover the whole outer call.
 **/
class OperationScope {
public:
    OperationScope ( OperationState & state, std::chrono::milliseconds timeout );
    ~OperationScope();

    OperationScope ( const OperationScope & )            = delete;
    OperationScope & operator= ( const OperationScope & ) = delete;

private:
    OperationState &  state_;
    bool              owner_;
};


/** Thrown by send() when the Interrupt fires. Internal only: Client turns
  * it into a CancelledException once it has cancelled on the server.
 **/
struct Interrupted : std::exception {
    Stop  reason      = Stop::Requested;
    bool  requestSent = false;     // some of the request reached the wire

    Interrupted ( Stop r, bool sent ) : reason(r), requestSent(sent) {}

    const char *  what() const noexcept override { return "trino: operation interrupted"; }
};


// ── Requests ────────────────────────────────────────────────────────────────────


struct Request {
    Method                     method = Method::Get;
    std::string                url;
    std::string                body;       // POST only
    std::vector<std::string>   headers;    // "Name: value"
    std::string                user;       // basic auth, when password is set
    std::string                password;
};


/** One try of a Request. **/
struct Attempt {
    HttpResponse  response;
    long          httpCode    = 0;
    Failure       failure     = Failure::None;
    bool          requestSent = false;     // any bytes of the request were sent
    std::string   error;                   // libcurl's message, when failure != None
};


bool  retryable ( Method method, Failure failure, long httpCode, bool requestSent );

std::chrono::milliseconds  backoffDelay ( const RetryPolicy & policy, int retry );

void  validateOptions ( const ClientOptions & options );


/** A libcurl easy handle reused for every request of one Client. **/
class Transport {
public:
    Transport();
    ~Transport();

    Transport ( const Transport & )            = delete;
    Transport & operator= ( const Transport & ) = delete;

    Attempt  perform ( const Request & request, const ClientOptions & options,
                       const Interrupt * interrupt = nullptr );

private:
    void *  curl_;     // CURL *, kept opaque so curl.h stays out of this header
};


HttpResponse  send ( Transport & transport, const Request & request,
                     const ClientOptions & options, bool retry,
                     const Interrupt * interrupt = nullptr );

} // namespace detail
} // namespace trino
