#include "trino-query.h"
#include "trino-protocol.h"

#include <curl/curl.h>

#include <charconv>
#include <chrono>
#include <limits>
#include <thread>
#include <utility>

namespace trino {

// ── Internal helpers ──────────────────────────────────────────────────────────

namespace {

/// libcurl write callback: appends received bytes to a std::string.
size_t
writeCallback ( char* ptr, size_t size, size_t nmemb, std::string* out ) 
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
        detail::collectHeaderLine(*headers, std::string(ptr, size * nmemb));
    } catch ( ... ) {
        return 0;
    }
    return size * nmemb;
}

/// RAII wrapper around a CURL easy handle.
struct CurlHandle {
    CURL* h;
    
    CurlHandle() : h(curl_easy_init()) {
        if ( ! h ) 
            throw TrinoException("Failed to initialise libcurl handle");
    }
    ~CurlHandle() { curl_easy_cleanup(h); }

    operator CURL*() const { return h; }

    CurlHandle ( const CurlHandle& )            = delete;
    CurlHandle& operator= ( const CurlHandle& ) = delete;
};

/// RAII wrapper around a curl_slist header list.
struct CurlHeaders {
    curl_slist* list = nullptr;

    CurlHeaders()                                 = default;
    CurlHeaders ( const CurlHeaders& )            = delete;
    CurlHeaders& operator= ( const CurlHeaders& ) = delete;

    void add ( const std::string& header ) {
        list = curl_slist_append(list, header.c_str());
    }
    ~CurlHeaders() { curl_slist_free_all(list); }
};


/** Builds QueryException::what(): "<errorName>: <message> (query <id>, line L:C)" **/
std::string
formatQueryError ( const std::string & message,   const std::string & queryId,
                   const std::string & errorName, int line, int column )
{
    std::string s = errorName.empty() ? "Query failed" : errorName;

    s += ": " + message;

    std::string detail;
    if ( ! queryId.empty() )
        detail = "query " + queryId;
    if ( line >= 0 )
    {
        if ( ! detail.empty() )
            detail += ", ";
        detail += "line " + std::to_string(line);
        if ( column >= 0 )
            detail += ":" + std::to_string(column);
    }
    if ( ! detail.empty() )
        s += " (" + detail + ")";

    return s;
}

} // anonymous namespace


// ── QueryException ─────────────────────────────────────────────────────────────

/** The coordinator accepted the request but the query failed, as reported by
  * an "error" object in a response page (syntax error, missing table,
  * permission denied, ...).
 **/
QueryException::QueryException ( const std::string & message,
                                 const std::string & queryId,
                                 const std::string & errorName,
                                 int                 errorCode,
                                 const std::string & errorType,
                                 int                 line,
                                 int                 column )
  : TrinoException(formatQueryError(message, queryId, errorName, line, column)),
    message_(message),
    queryId_(queryId),
    errorName_(errorName),
    errorCode_(errorCode),
    errorType_(errorType),
    line_(line),
    column_(column)
{}


// ── Value ──────────────────────────────────────────────────────────────────────

Value::Value ( Kind kind, std::string text )
  : kind_(kind),
    text_(kind == Kind::Null ? std::string() : std::move(text))
{}


const char*
Value::KindName ( Kind kind )
{
    switch ( kind )
    {
        case Kind::Null:    return "null";
        case Kind::Boolean: return "boolean";
        case Kind::Number:  return "number";
        case Kind::String:  return "string";
        case Kind::Array:   return "array";
        case Kind::Object:  return "object";
    }
    return "unknown";
}


namespace {

[[noreturn]] void
throwConversion ( const Value & v, const char * target, const char * reason = nullptr )
{
    std::string msg = std::string("cannot convert ") + Value::KindName(v.kind()) + " value";

    if ( ! v.isNull() )
        msg += " '" + (v.text().size() > 64 ? v.text().substr(0, 64) + "..." : v.text()) + "'";

    msg += std::string(" to ") + target;
    if ( reason != nullptr )
        msg += std::string(": ") + reason;

    throw ValueError(msg);
}

} // anonymous namespace


/** Exact integer from a Number written as an integer literal.
  * @throws ValueError for NULL, other kinds, fractional or exponent
  *         forms, and values outside the int64 range.
 **/
int64_t
Value::asInt64() const
{
    if ( kind_ != Kind::Number )
        throwConversion(*this, "int64");

    int64_t     out   = 0;
    const char * first = text_.data();
    const char * last  = text_.data() + text_.size();

    const auto res = std::from_chars(first, last, out);

    if ( res.ec == std::errc::result_out_of_range )
        throwConversion(*this, "int64", "out of range");
    if ( res.ec != std::errc() || res.ptr != last )
        throwConversion(*this, "int64", "not an integer");

    return out;
}


/** Nearest double from a Number, or from the strings "NaN", "Infinity"
  * and "-Infinity" that Trino uses for non-finite REAL/DOUBLE values.
  * @throws ValueError for NULL, other kinds and out-of-range values.
 **/
double
Value::asDouble() const
{
    if ( kind_ == Kind::String )
    {
        if ( text_ == "NaN" )
            return std::numeric_limits<double>::quiet_NaN();
        if ( text_ == "Infinity" )
            return std::numeric_limits<double>::infinity();
        if ( text_ == "-Infinity" )
            return -std::numeric_limits<double>::infinity();
        throwConversion(*this, "double");
    }
    if ( kind_ != Kind::Number )
        throwConversion(*this, "double");

    double       out   = 0.0;
    const char * first = text_.data();
    const char * last  = text_.data() + text_.size();

    // from_chars is locale-independent. On out-of-range input (overflow or
    // underflow) it leaves `out` untouched, so both are reported as errors.
    const auto res = std::from_chars(first, last, out);

    if ( res.ec == std::errc::result_out_of_range )
        throwConversion(*this, "double", "out of range");
    if ( res.ec != std::errc() || res.ptr != last )
        throwConversion(*this, "double", "not a number");

    return out;
}


/** @throws ValueError unless the value is a Boolean. **/
bool
Value::asBool() const
{
    if ( kind_ != Kind::Boolean )
        throwConversion(*this, "bool");
    return text_ == "true";
}


/** @throws ValueError unless the value is a String. **/
const std::string&
Value::asString() const
{
    if ( kind_ != Kind::String )
        throwConversion(*this, "string");
    return text_;
}


// ── QueryResult ────────────────────────────────────────────────────────────────

/** Index of the named column (exact match), or -1 if not found. **/
int
QueryResult::columnIndex ( const std::string & name ) const
{
    for ( size_t i = 0; i < columns.size(); ++i )
    {
        if ( columns[i].name == name )
            return static_cast<int>(i);
    }
    return -1;
}


// ── Client ────────────────────────────────────────────────────────────────────

const std::string Client::Version = "0.5.0";

/**
  * @param uri      Base URI of the Trino coordinator, e.g. "http://host:8080".
  *                 A trailing slash is ignored.
  * @param catalog  Trino catalog name (X-Trino-Catalog header).
  * @param schema   Trino schema name  (X-Trino-Schema  header).
  * @param user     Trino user identity (X-Trino-User   header). Defaults to "trino".
  * @param password Password for basic authentication (optional).
 **/
Client::Client ( std::string uri,    std::string catalog,
                 std::string schema, std::string user, 
                 std::string password )
  : uri_(std::move(uri)),
    catalog_(std::move(catalog)),
    schema_(std::move(schema)),
    user_(std::move(user)),
    password_(std::move(password))
{
    // Normalise: strip trailing slashes from the base URI.
    while ( ! uri_.empty() && uri_.back() == '/' )
        uri_.pop_back();
}

Client::~Client() = default;

// ── Private transport helpers ─────────────────────────────────────────────────

/** POST the SQL to /v1/statement; returns the raw JSON body and headers. */
detail::HttpResponse
Client::submitQuery ( const std::string & sql ) const
{
    CurlHandle  curl;
    CurlHeaders hdrs;

    hdrs.add("X-Trino-User: "    + user_);
    hdrs.add("X-Trino-Catalog: " + catalog_);
    hdrs.add("X-Trino-Schema: "  + schema_);
    hdrs.add("Content-Type: text/plain");
    hdrs.add("Accept: application/json");

    // Names are validated on the way in, and values are URL-encoded, so
    // neither can break out of the header.
    for ( const auto & prop : session_ )
        hdrs.add("X-Trino-Session: " + prop.first + "=" + detail::urlEncode(prop.second));

    // One comma-joined header; names and SQL are URL-encoded the same way.
    if ( ! prepared_.empty() )
        hdrs.add("X-Trino-Prepared-Statement: " + detail::preparedStatementHeader(prepared_));

    const std::string url = uri_ + "/v1/statement";
    detail::HttpResponse response;

    curl_easy_setopt(curl, CURLOPT_URL,            url.c_str());
    curl_easy_setopt(curl, CURLOPT_POST,           1L);
    curl_easy_setopt(curl, CURLOPT_POSTFIELDS,     sql.c_str());
    curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE,  static_cast<long>(sql.size()));
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER,     hdrs.list);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION,  writeCallback);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA,      &response.body);
    curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, headerCallback);
    curl_easy_setopt(curl, CURLOPT_HEADERDATA,     &response.headers);

    // Enable basic authentication if password is provided
    if ( ! password_.empty() ) {
        curl_easy_setopt(curl, CURLOPT_HTTPAUTH, CURLAUTH_BASIC);
        curl_easy_setopt(curl, CURLOPT_USERNAME, user_.c_str());
        curl_easy_setopt(curl, CURLOPT_PASSWORD, password_.c_str());
    }

    const CURLcode rc = curl_easy_perform(curl);
    if ( rc != CURLE_OK ) {
        throw TrinoException(std::string("libcurl error: ") + curl_easy_strerror(rc));
    }

    long httpCode = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &httpCode);
    if ( httpCode < 200 || httpCode >= 300 ) {
        throw TrinoException("HTTP " + std::to_string(httpCode) +
                             " submitting query: " + response.body);
    }

    return response;
}
 

/** GET a nextUri, retrying automatically on HTTP 503. Returns the final
  * attempt's JSON body and headers.
 **/
detail::HttpResponse
Client::fetchNext ( const std::string & nextUri ) const
{
    // Trino returns HTTP 503 when the coordinator is under back-pressure.
    // Retry the same URI after a short fixed delay.
    constexpr int  kMaxAttempts = 60;
    constexpr auto kRetryDelay  = std::chrono::milliseconds(100);

    for ( int attempt = 0; attempt < kMaxAttempts; ++attempt ) 
    {
        CurlHandle  curl;
        CurlHeaders hdrs;

        hdrs.add("X-Trino-User: " + user_);
        hdrs.add("Accept: application/json");

        detail::HttpResponse response;

        curl_easy_setopt(curl, CURLOPT_URL,            nextUri.c_str());
        curl_easy_setopt(curl, CURLOPT_HTTPGET,        1L);
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER,     hdrs.list);
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION,  writeCallback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA,      &response.body);
        curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, headerCallback);
        curl_easy_setopt(curl, CURLOPT_HEADERDATA,     &response.headers);

        // Enable basic authentication if password is provided
        if ( ! password_.empty() ) {
            curl_easy_setopt(curl, CURLOPT_HTTPAUTH, CURLAUTH_BASIC);
            curl_easy_setopt(curl, CURLOPT_USERNAME, user_.c_str());
            curl_easy_setopt(curl, CURLOPT_PASSWORD, password_.c_str());
        }

        const CURLcode rc = curl_easy_perform(curl);
        if ( rc != CURLE_OK )
            throw TrinoException(std::string("libcurl error: ") + curl_easy_strerror(rc));

        long httpCode = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &httpCode);

        if ( httpCode == 200 )
            return response;
        if ( httpCode == 503 ) {
            std::this_thread::sleep_for(kRetryDelay);
            continue;
        }

        throw TrinoException("HTTP " + std::to_string(httpCode) +
                             " fetching results: " + response.body);
    }

    throw TrinoException("Exceeded maximum retry attempts polling: " + nextUri);
}


/** Submit the SQL and follow nextUri until the last page or until the
  * handler returns false. Throws QueryException on a Trino query error.
  *
  * With `params`, the statement is sent as EXECUTE IMMEDIATE ... USING
  * (detail::wrapExecuteImmediate), and a QueryException from the server
  * has its position mapped back to `sql` (detail::remapImmediateError).
  * Exceptions thrown by `onPage` are passed through unchanged.
  *
  * A trailing ';' is stripped before submitting. Client-state changes the
  * server sends in response headers (USE, SET SESSION, RESET SESSION,
  * PREPARE, DEALLOCATE PREPARE) are collected over every page and applied
  * only once the statement has finished successfully; nothing is applied
  * if it fails or the handler stops early.
  *
  * @throws ProtocolException after a successful statement whose state
  *         change this client can't apply yet (START TRANSACTION,
  *         SET ROLE, ...). Supported changes from the same statement are
  *         still applied.
 **/
void
Client::runQuery ( const std::string & sql, const Params & params,
                   bool withRows, const PageHandler & onPage )
{
    const bool wrapped = ! params.empty();

    detail::SessionUpdate update;
    detail::HttpResponse  response = submitQuery(wrapped
                                                 ? detail::wrapExecuteImmediate(sql, params)
                                                 : detail::stripTrailingSemicolon(sql));
    std::string           queryId;

    while ( true )
    {
        detail::Page page;

        // Throws QueryException if the page reports a failed query.
        try {
            page = detail::parsePage(response.body, withRows);
        } catch ( const QueryException & ex ) {
            if ( wrapped )
                throw detail::remapImmediateError(ex, sql);
            throw;
        }

        if ( ! page.queryId.empty() )
            queryId = page.queryId;

        for ( const auto & line : response.headers )
            detail::applyHeader(update, line);

        // Stopped early: the statement may not have completed, so its
        // state changes are not applied.
        if ( ! onPage(response.body, page) )
            return;

        // An absent or null nextUri means the coordinator has no more pages.
        if ( page.nextUri.empty() )
            break;

        response = fetchNext(page.nextUri);
    }

    if ( update.empty() )
        return;

    if ( update.setCatalog )
        catalog_ = *update.setCatalog;
    if ( update.setSchema )
        schema_ = *update.setSchema;

    for ( const auto & name : update.clearSession )
        session_.erase(name);
    for ( const auto & prop : update.setSession )
        session_[prop.first] = prop.second;

    for ( const auto & name : update.deallocatedPrepare )
        prepared_.erase(name);
    for ( const auto & stmt : update.addedPrepare )
        prepared_[stmt.first] = stmt.second;

    if ( ! update.unsupported.empty() )
    {
        std::string names;
        for ( const auto & name : update.unsupported )
            names += ( names.empty() ? "" : ", " ) + name;

        throw ProtocolException("Statement succeeded on the server (query " + queryId +
                                "), but this client can't apply the state change it "
                                "returned (" + names + "); the change has no effect");
    }
}


// ── Public API ────────────────────────────────────────────────────────────────

/**
  * Execute a SQL statement and collect the full result in memory.
  *
  * Pages through every nextUri returned by the coordinator and retries
  * automatically on HTTP 503 back-pressure responses.
  *
  * @param sql    SQL statement to execute.
  * @return       Columns, rows, and update type/count when present.
  * @throws QueryException    if Trino reports that the query failed.
  * @throws ProtocolException if a response can't be understood.
  * @throws TrinoException    on transport or HTTP failure.
 **/
QueryResult
Client::query ( const std::string & sql )
{
    return query(sql, Params{});
}


/**
  * Execute a SQL statement and stream rows to a callback instead of
  * holding them in memory.
  *
  * If the handler returns false, no further pages are fetched. The
  * query is not cancelled on the server; Trino abandons it once the
  * client stops polling.
  *
  * @return  Query metadata (queryId, columns, update type/count) with
  *          `rows` left empty.
  * @throws  Same as query(sql), plus anything thrown by the handler.
 **/
QueryResult
Client::query ( const std::string & sql, const RowHandler & handler )
{
    return query(sql, Params{}, handler);
}


/**
  * Run a statement with values bound to its '?' parameters, and collect
  * the full result in memory.
  *
  * Sent as  EXECUTE IMMEDIATE '<sql>' USING <literals>  (Trino 418 or
  * later), so Trino finds the placeholders and values are never spliced
  * into the SQL text. Parameters may stand for values only, not for
  * table or column names (use quoteIdentifier() for those). An empty
  * `params` sends `sql` unchanged, exactly like query(sql).
  *
  *   client.query("SELECT * FROM users WHERE id = ? AND region = ?",
  *                { 42, region });
  *
  * Error positions (QueryException::line() / column() and the "line L:C:"
  * message prefix) refer to `sql`. An error in a parameter value itself
  * has no position in `sql`, so line and column are -1.
  *
  * @throws QueryException    if Trino reports that the query failed, e.g.
  *                           INVALID_PARAMETER_USAGE for a wrong number
  *                           of parameters.
  * @throws ProtocolException if a response can't be understood.
  * @throws TrinoException    on transport or HTTP failure.
 **/
QueryResult
Client::query ( const std::string & sql, const Params & params )
{
    QueryResult result;

    runQuery(sql, params, true, [&result] ( const std::string &, detail::Page & page ) {
        return detail::applyPage(result, page, nullptr);
    });

    return result;
}


/** Same as query(sql, params). Needed so a braced list such as
  * { nullptr } binds as parameters rather than as a RowHandler.
 **/
QueryResult
Client::query ( const std::string & sql, std::initializer_list<Param> params )
{
    return query(sql, Params(params));
}


/**
  * Run a statement with bound parameters (see query(sql, params)) and
  * stream rows to a callback (see query(sql, handler)).
 **/
QueryResult
Client::query ( const std::string & sql, const Params & params,
                const RowHandler  & handler )
{
    QueryResult result;

    runQuery(sql, params, true, [&result, &handler] ( const std::string &, detail::Page & page ) {
        return detail::applyPage(result, page, &handler);
    });

    return result;
}


QueryResult
Client::query ( const std::string & sql, std::initializer_list<Param> params,
                const RowHandler  & handler )
{
    return query(sql, Params(params), handler);
}


/**
  * Execute a statement that doesn't return rows (INSERT, UPDATE, DELETE,
  * MERGE, CREATE, DROP, ALTER, USE, SET SESSION, ...) and wait for it to
  * finish.
  *
  * Every response page is consumed, so the statement always runs to
  * completion; it only stops early if an exception is thrown. Any rows
  * the statement returns are discarded without being converted, so use
  * query() for SELECT, SHOW and similar statements. Running a SELECT here
  * is allowed and returns a result with no updateType.
  *
  * @param sql    One SQL statement. A trailing ';' is stripped.
  * @return       Query ID, update type, and affected-row count when the
  *               connector reports one. A missing count is not zero.
  * @throws QueryException    if Trino reports that the statement failed.
  * @throws ProtocolException if a response can't be understood, or the
  *                           statement changes session state that this
  *                           client can't apply yet.
  * @throws TrinoException    on transport or HTTP failure.
 **/
ExecuteResult
Client::execute ( const std::string & sql )
{
    return execute(sql, Params{});
}


/**
  * Run a statement that doesn't return rows, with values bound to its '?'
  * parameters (see query(sql, params) for how they are sent):
  *
  *   client.execute("INSERT INTO t (id, name, d) VALUES (?, ?, ?)",
  *                  { 7, "O'Brien", trino::Param::date("2026-01-02") });
  *
  * @return  Same as execute(sql).
  * @throws  Same as execute(sql).
 **/
ExecuteResult
Client::execute ( const std::string & sql, const Params & params )
{
    QueryResult meta;

    runQuery(sql, params, false, [&meta] ( const std::string &, detail::Page & page ) {
        detail::applyPage(meta, page, nullptr);
        return true;
    });

    return ExecuteResult{ meta.queryId, meta.updateType, meta.updateCount };
}


ExecuteResult
Client::execute ( const std::string & sql, std::initializer_list<Param> params )
{
    return execute(sql, Params(params));
}


/**
  * Execute  SELECT * FROM <table> [LIMIT <limit>].
  *
  * `table` is inserted into the SQL as written, unquoted, so it can be a
  * qualified name such as "hive.web.orders" or a quoted one. It must come
  * from a trusted source: anything else in it runs as SQL. For names from
  * user input, use selectAll(nameParts, limit), which quotes each part.
  *
  * @param table  Fully- or partially-qualified table name (trusted SQL).
  * @param limit  Optional LIMIT clause value.
  * @return       Raw JSON array where each element is one Trino response page.
  * @throws QueryException    if Trino reports that the query failed.
  * @throws ProtocolException if a response can't be understood.
  * @throws TrinoException    on transport or HTTP failure.
 **/
std::string
Client::selectAll ( const std::string & table, std::optional<int> limit )
{
    std::string sql = "SELECT * FROM " + table;
    
    if ( limit.has_value() )
        sql += " LIMIT " + std::to_string(*limit);

    return select(sql);
}


/**
  * Execute  SELECT * FROM "<part>"."<part>"... [LIMIT <limit>], quoting
  * each name part with quoteIdentifier(), so the parts may come from
  * untrusted input:
  *
  *   client.selectAll({ "hive", "web", tableName }, 100);
  *
  * A dot inside one part is part of that name. Quoting doesn't change
  * case handling: most connectors still match names case-insensitively.
  *
  * @param nameParts  [[catalog,] schema,] table.
  * @throws std::invalid_argument for an empty list, or an empty part or
  *         one containing a NUL byte (before anything is sent).
  * @throws Same as selectAll(table, limit).
 **/
std::string
Client::selectAll ( const std::vector<std::string> & nameParts, std::optional<int> limit )
{
    return selectAll(quoteIdentifier(nameParts), limit);
}


/** Same as selectAll(nameParts, limit). Needed so a braced list such as
  * { "web", "t" } isn't ambiguous with the std::string overload.
 **/
std::string
Client::selectAll ( std::initializer_list<std::string> nameParts, std::optional<int> limit )
{
    return selectAll(std::vector<std::string>(nameParts), limit);
}


/**
     * Execute an arbitrary SQL query and return the raw response pages.
     *
     * @param sql    SQL query string to execute.
     * @return       Raw JSON array where each element is one Trino response page.
     * @throws QueryException    if Trino reports that the query failed.
     * @throws ProtocolException if a response can't be understood.
     * @throws TrinoException    on transport or HTTP failure.
     */
std::string
Client::select ( const std::string & sql )
{
    // Collect every raw response page into a JSON array so the caller receives
    // a single, valid JSON document containing the full result set. Pages are
    // still parsed (without converting rows) to detect query errors.
    std::string output    = "[";
    bool        firstPage = true;

    runQuery(sql, Params{}, false, [&output, &firstPage] ( const std::string & body, detail::Page & ) {
        if ( ! firstPage )
            output += ',';
        output   += body;
        firstPage = false;
        return true;
    });

    output += ']';
    return output;
}


/**
  * Set a session property for every following statement; same effect as
  * SET SESSION name = 'value', without a round trip. Trino validates the
  * property when the next statement is submitted and fails that statement
  * if the name or value is invalid.
  *
  * @param name   Property name, e.g. "query_max_run_time" or
  *               "hive.compression_codec".
  * @param value  Property value as text, e.g. "10m", "true", "ZSTD".
  * @throws std::invalid_argument if `name` isn't made of [A-Za-z0-9_.].
 **/
void
Client::setSessionProperty ( const std::string & name, const std::string & value )
{
    if ( ! detail::isValidSessionName(name) )
        throw std::invalid_argument("Invalid session property name: '" + name + "'");

    session_[name] = value;
}


/** Remove a session property; same effect as RESET SESSION name. No-op
  * if the property isn't set.
 **/
void
Client::resetSessionProperty ( const std::string & name )
{
    session_.erase(name);
}

} // namespace trino
