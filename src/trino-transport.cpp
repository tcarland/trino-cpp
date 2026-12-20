/*  The HTTP transport behind trino::Client: one reused libcurl handle,
 *  timeouts, and the retry policy. See docs/design-session-control.md §4.1,
 *  §4.4 and §5.4.
 */
#include "trino-transport.h"

#include <curl/curl.h>

#include <algorithm>
#include <stdexcept>
#include <thread>
#include <utility>

namespace trino {
namespace detail {

// ── Helpers ───────────────────────────────────────────────────────────────────

namespace {

/// libcurl write callback: appends received bytes to a std::string.
size_t
writeCallback ( char * ptr, size_t size, size_t nmemb, std::string * out )
{
    out->append(ptr, size * nmemb);
    return size * nmemb;
}

/// libcurl header callback: collects the final response's header lines.
size_t
headerCallback ( char * ptr, size_t size, size_t nmemb,
                 std::vector<std::string> * headers )
{
    // Exceptions must not propagate through libcurl's C frames; returning
    // a short count makes curl_easy_perform() fail with CURLE_WRITE_ERROR.
    try {
        collectHeaderLine(*headers, std::string(ptr, size * nmemb));
    } catch ( ... ) {
        return 0;
    }
    return size * nmemb;
}

/// RAII wrapper around a curl_slist header list.
struct CurlHeaders {
    curl_slist * list = nullptr;

    CurlHeaders()                                   = default;
    CurlHeaders ( const CurlHeaders & )             = delete;
    CurlHeaders & operator= ( const CurlHeaders & ) = delete;
    ~CurlHeaders() { curl_slist_free_all(list); }

    void add ( const std::string & header )
    {
        curl_slist * next = curl_slist_append(list, header.c_str());
        if ( next == nullptr )
            throw TrinoException("libcurl error: out of memory building request headers");
        list = next;
    }
};


Failure
classify ( CURLcode rc )
{
    switch ( rc )
    {
        case CURLE_OK:
            return Failure::None;
        case CURLE_OPERATION_TIMEDOUT:
            return Failure::Timeout;
        case CURLE_COULDNT_RESOLVE_PROXY:
        case CURLE_COULDNT_RESOLVE_HOST:
        case CURLE_COULDNT_CONNECT:
        case CURLE_SSL_CONNECT_ERROR:
        case CURLE_SEND_ERROR:
        case CURLE_RECV_ERROR:
        case CURLE_GOT_NOTHING:
        case CURLE_PARTIAL_FILE:
        case CURLE_HTTP2:
        case CURLE_HTTP2_STREAM:
            return Failure::Connection;
        default:
            return Failure::Other;
    }
}


const char *
action ( Method method )
{
    switch ( method )
    {
        case Method::Post:   return "submitting query";
        case Method::Get:    return "fetching results";
        case Method::Delete: return "cancelling query";
    }
    return "sending request";
}


/** "libcurl error: <msg>" or "HTTP <code> <action>: <body>", with the
  * number of attempts when there was more than one.
 **/
std::string
describe ( const Request & request, const Attempt & attempt, int attempts )
{
    const std::string tries = ( attempts > 1 )
                            ? " (after " + std::to_string(attempts) + " attempts)" : "";

    if ( attempt.failure != Failure::None )
        return "libcurl error " + std::string(action(request.method)) + tries + ": " + attempt.error;

    return "HTTP " + std::to_string(attempt.httpCode) + " " + action(request.method)
         + tries + ": " + attempt.response.body;
}

} // namespace


// ── Retry policy ──────────────────────────────────────────────────────────────

/** Whether a failed request may be sent again (design §4.4).
  *
  * A nextUri GET can be repeated safely, so it is retried on proxy and
  * back-pressure errors (502, 503, 504), timeouts and connection errors.
  * A POST is retried only when the query can't have been created: HTTP 503
  * (Trino refused it), or a failure before any of the request was sent.
  * A DELETE (cancel) is never retried.
 **/
bool
retryable ( Method method, Failure failure, long httpCode, bool requestSent )
{
    if ( method == Method::Delete || failure == Failure::Other )
        return false;

    if ( failure == Failure::None )
    {
        if ( method == Method::Get )
            return httpCode == 502 || httpCode == 503 || httpCode == 504;
        return httpCode == 503;
    }

    // Timeout or connection error.
    return method == Method::Get || ! requestSent;
}


/** Delay before retry number `retry` (0 for the first retry):
  * initialDelay doubled each time, capped at maxDelay.
 **/
std::chrono::milliseconds
backoffDelay ( const RetryPolicy & policy, int retry )
{
    std::chrono::milliseconds delay = policy.initialDelay;

    for ( int i = 0; i < retry && delay < policy.maxDelay; ++i )
        delay *= 2;

    return std::min(delay, policy.maxDelay);
}


/** @throws std::invalid_argument for a negative duration, a requestTimeout
  *         between 0 and 2 s (Trino holds a poll for about 1 s), a retry
  *         policy whose initialDelay isn't positive or exceeds maxDelay, or
  *         a bad header value (see validateHeaderOptions()).
 **/
void
validateOptions ( const ClientOptions & options )
{
    using std::chrono::milliseconds;

    if ( options.connectTimeout < milliseconds(0) )
        throw std::invalid_argument("ClientOptions: connectTimeout is negative");

    if ( options.requestTimeout < milliseconds(0) )
        throw std::invalid_argument("ClientOptions: requestTimeout is negative");

    if ( options.requestTimeout > milliseconds(0) && options.requestTimeout < milliseconds(2000) )
        throw std::invalid_argument("ClientOptions: requestTimeout must be 0 (none) or at least 2 s, "
                                    "longer than Trino's long poll");

    if ( options.retry.initialDelay <= milliseconds(0) )
        throw std::invalid_argument("RetryPolicy: initialDelay must be positive");

    if ( options.retry.maxDelay < options.retry.initialDelay )
        throw std::invalid_argument("RetryPolicy: maxDelay is shorter than initialDelay");

    if ( options.retry.maxRetryTime < milliseconds(0) )
        throw std::invalid_argument("RetryPolicy: maxRetryTime is negative");

    validateHeaderOptions(options);
}


// ── Transport ─────────────────────────────────────────────────────────────────

Transport::Transport()
  : curl_(curl_easy_init())
{
    if ( curl_ == nullptr )
        throw TrinoException("Failed to initialise libcurl handle");
}


Transport::~Transport()
{
    curl_easy_cleanup(static_cast<CURL *>(curl_));
}


/** One try of `request`. Never throws for a transport or HTTP failure;
  * that's reported in the Attempt.
  *
  * curl_easy_reset() clears the previous request's options but keeps the
  * handle's connection and TLS session caches, so the connection is
  * reused when the server allows it.
 **/
Attempt
Transport::perform ( const Request & request, const ClientOptions & options )
{
    CURL * const curl = static_cast<CURL *>(curl_);
    CurlHeaders  hdrs;
    Attempt      attempt;

    for ( const auto & header : request.headers )
        hdrs.add(header);

    const std::string userAgent = "trino-cpp/" + Client::Version;

    curl_easy_reset(curl);

    curl_easy_setopt(curl, CURLOPT_URL,            request.url.c_str());
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER,     hdrs.list);
    curl_easy_setopt(curl, CURLOPT_USERAGENT,      userAgent.c_str());
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION,  writeCallback);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA,      &attempt.response.body);
    curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, headerCallback);
    curl_easy_setopt(curl, CURLOPT_HEADERDATA,     &attempt.response.headers);

    // Timeouts must not use signals (SIGALRM) in a multi-threaded program.
    curl_easy_setopt(curl, CURLOPT_NOSIGNAL,           1L);
    curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT_MS,  static_cast<long>(options.connectTimeout.count()));
    curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS,         static_cast<long>(options.requestTimeout.count()));

    switch ( request.method )
    {
        case Method::Post:
            curl_easy_setopt(curl, CURLOPT_POST,              1L);
            curl_easy_setopt(curl, CURLOPT_POSTFIELDS,        request.body.c_str());
            curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE_LARGE,
                             static_cast<curl_off_t>(request.body.size()));
            break;
        case Method::Get:
            curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);
            break;
        case Method::Delete:
            curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "DELETE");
            break;
    }

    if ( ! request.password.empty() )
    {
        curl_easy_setopt(curl, CURLOPT_HTTPAUTH, CURLAUTH_BASIC);
        curl_easy_setopt(curl, CURLOPT_USERNAME, request.user.c_str());
        curl_easy_setopt(curl, CURLOPT_PASSWORD, request.password.c_str());
    }

    const CURLcode rc = curl_easy_perform(curl);

    if ( rc != CURLE_OK )
    {
        long sent = 0;
        curl_easy_getinfo(curl, CURLINFO_REQUEST_SIZE, &sent);

        attempt.failure     = classify(rc);
        attempt.requestSent = sent > 0;
        attempt.error       = curl_easy_strerror(rc);
        return attempt;
    }

    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &attempt.httpCode);
    return attempt;
}


/** Send `request`, retrying per options.retry when `retry` is set and the
  * failure is retryable(). Retries stop once the next delay would take the
  * time spent on this request past maxRetryTime.
  *
  * @return  the first 2xx response.
  * @throws TrinoException  for the last failure: "libcurl error ..." or
  *         "HTTP <code> ...", with the attempt count after retries.
 **/
HttpResponse
send ( Transport & transport, const Request & request,
       const ClientOptions & options, bool retry )
{
    using Clock = std::chrono::steady_clock;

    const Clock::time_point start = Clock::now();

    for ( int attempts = 1; ; ++attempts )
    {
        Attempt attempt = transport.perform(request, options);

        if ( attempt.failure == Failure::None && attempt.httpCode >= 200 && attempt.httpCode < 300 )
            return std::move(attempt.response);

        const std::chrono::milliseconds delay = backoffDelay(options.retry, attempts - 1);
        const Clock::duration           spent = Clock::now() - start;

        if ( ! retry
             || ! retryable(request.method, attempt.failure, attempt.httpCode, attempt.requestSent)
             || spent + delay > options.retry.maxRetryTime )
        {
            throw TrinoException(describe(request, attempt, attempts));
        }

        std::this_thread::sleep_for(delay);
    }
}

} // namespace detail
} // namespace trino
