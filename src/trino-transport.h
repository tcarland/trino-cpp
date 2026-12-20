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

#include <chrono>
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
    Other          // anything else (bad URL, certificate problem, ...)
};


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

    Attempt  perform ( const Request & request, const ClientOptions & options );

private:
    void *  curl_;     // CURL *, kept opaque so curl.h stays out of this header
};


HttpResponse  send ( Transport & transport, const Request & request,
                     const ClientOptions & options, bool retry );

} // namespace detail
} // namespace trino
