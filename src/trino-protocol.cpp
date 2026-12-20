#include "trino-protocol.h"

#include <tcajson/JSON.h>

#include <algorithm>
#include <cstring>
#include <utility>

namespace trino {
namespace detail {

using tcajson::JsonArray;
using tcajson::JsonNumber;
using tcajson::JsonObject;
using tcajson::JsonType;

// ── Internal helpers ──────────────────────────────────────────────────────────

namespace {

constexpr size_t kSnippetLen = 200;


std::string
snippet ( const std::string & body )
{
    if ( body.size() <= kSnippetLen )
        return body;
    return body.substr(0, kSnippetLen) + "...";
}


bool
isType ( const JsonType * item, tcajson::json_t type )
{
    return item != nullptr && item->getType() == type;
}


/** Returns the string at `key`, an empty string if the key is missing or
  * null, and throws if it holds anything else.
 **/
std::string
stringField ( const JsonObject & obj, const std::string & key,
              const std::string & context )
{
    const JsonType * item = obj[key];

    if ( item == nullptr || item->getType() == tcajson::JSON_NULL )
        return {};
    if ( item->getType() != tcajson::JSON_STRING )
        throw ProtocolException("Trino response: '" + context + key +
                                "' is not a string");

    return item->toString(false);
}


/** Returns the exact integer at `key`, or nullopt if the key is missing or
  * null. Throws if it holds anything else.
 **/
std::optional<int64_t>
intField ( const JsonObject & obj, const std::string & key,
           const std::string & context )
{
    const JsonType * item = obj[key];

    if ( item == nullptr || item->getType() == tcajson::JSON_NULL )
        return std::nullopt;

    int64_t value = 0;

    // The tcajson parser produces JsonNumber for every JSON_NUMBER item.
    if ( item->getType() != tcajson::JSON_NUMBER
        || ! static_cast<const JsonNumber*>(item)->asInt64(value) )
    {
        throw ProtocolException("Trino response: '" + context + key +
                                "' is not an integer");
    }

    return value;
}


Value
makeValue ( const JsonType * item )
{
    if ( item == nullptr )
        return Value();

    switch ( item->getType() )
    {
        case tcajson::JSON_BOOLEAN:
            return Value(Value::Kind::Boolean, item->toString());
        case tcajson::JSON_NUMBER:
            // JsonNumber::toString() is the exact text from the response.
            return Value(Value::Kind::Number, item->toString());
        case tcajson::JSON_STRING:
            return Value(Value::Kind::String, item->toString(false));
        case tcajson::JSON_ARRAY:
            return Value(Value::Kind::Array, item->toString());
        case tcajson::JSON_OBJECT:
            return Value(Value::Kind::Object, item->toString());
        case tcajson::JSON_NULL:
        default:
            break;
    }

    return Value();
}


[[noreturn]] void
throwQueryError ( const JsonObject & err, const std::string & queryId )
{
    const std::string message   = stringField(err, "message",   "error.");
    const std::string errorName = stringField(err, "errorName", "error.");
    const std::string errorType = stringField(err, "errorType", "error.");
    const auto        errorCode = intField(err, "errorCode", "error.");

    int line   = -1;
    int column = -1;

    const JsonType * loc = err["errorLocation"];
    if ( isType(loc, tcajson::JSON_OBJECT) )
    {
        const JsonObject & lobj = *static_cast<const JsonObject*>(loc);
        const auto ln = intField(lobj, "lineNumber",   "error.errorLocation.");
        const auto cn = intField(lobj, "columnNumber", "error.errorLocation.");
        if ( ln )
            line = static_cast<int>(*ln);
        if ( cn )
            column = static_cast<int>(*cn);
    }

    throw QueryException(message, queryId, errorName,
                         static_cast<int>(errorCode.value_or(0)),
                         errorType, line, column);
}


void
parseColumns ( const JsonType * item, Page & page )
{
    if ( ! isType(item, tcajson::JSON_ARRAY) )
        throw ProtocolException("Trino response: 'columns' is not an array");

    const JsonArray & cols = *static_cast<const JsonArray*>(item);

    for ( const JsonType * col : cols )
    {
        if ( ! isType(col, tcajson::JSON_OBJECT) )
            throw ProtocolException("Trino response: column entry is not an object");

        const JsonObject & cobj = *static_cast<const JsonObject*>(col);

        Column c;
        c.name = stringField(cobj, "name", "columns[].");
        c.type = stringField(cobj, "type", "columns[].");
        page.columns.push_back(std::move(c));
    }

    page.hasColumns = true;
}


void
parseRows ( const JsonType * item, Page & page )
{
    if ( ! isType(item, tcajson::JSON_ARRAY) )
        throw ProtocolException("Trino response: 'data' is not an array");

    const JsonArray & data = *static_cast<const JsonArray*>(item);

    for ( const JsonType * row : data )
    {
        if ( ! isType(row, tcajson::JSON_ARRAY) )
            throw ProtocolException("Trino response: data row is not an array");

        const JsonArray & cells = *static_cast<const JsonArray*>(row);

        Row r;
        r.reserve(cells.size());
        for ( const JsonType * cell : cells )
            r.push_back(makeValue(cell));

        page.rows.push_back(std::move(r));
    }
}


/** State headers that item 5 will handle. Seeing one means the statement
  * changed client state that this client can't carry yet.
 **/
const char * const kUnsupportedStateHeaders[] = {
    "X-Trino-Set-Role",
    "X-Trino-Set-Path",
    "X-Trino-Set-Authorization-User",
    "X-Trino-Reset-Authorization-User",
};


/** Strip leading and trailing spaces, tabs, CR and LF. **/
std::string
trim ( const std::string & s )
{
    const char * ws    = " \t\r\n";
    const size_t first = s.find_first_not_of(ws);

    if ( first == std::string::npos )
        return {};

    return s.substr(first, s.find_last_not_of(ws) - first + 1);
}


std::string
toLower ( std::string s )
{
    for ( char & c : s )
    {
        if ( c >= 'A' && c <= 'Z' )
            c = static_cast<char>(c - 'A' + 'a');
    }
    return s;
}


/** Value of one hex digit, or -1. **/
int
hexValue ( char c )
{
    if ( c >= '0' && c <= '9' )
        return c - '0';
    if ( c >= 'A' && c <= 'F' )
        return c - 'A' + 10;
    if ( c >= 'a' && c <= 'f' )
        return c - 'a' + 10;
    return -1;
}


void
eraseValue ( std::vector<std::string> & v, const std::string & value )
{
    v.erase(std::remove(v.begin(), v.end(), value), v.end());
}


/** Split a comma-separated header value into trimmed, non-empty parts. **/
std::vector<std::string>
splitList ( const std::string & value )
{
    std::vector<std::string> parts;
    size_t                   start = 0;

    while ( start <= value.size() )
    {
        size_t comma = value.find(',', start);
        if ( comma == std::string::npos )
            comma = value.size();

        std::string part = trim(value.substr(start, comma - start));
        if ( ! part.empty() )
            parts.push_back(std::move(part));

        start = comma + 1;
    }
    return parts;
}

} // anonymous namespace


// ── Public (internal) API ─────────────────────────────────────────────────────

/** Fold one raw header line, as delivered by libcurl's header callback,
  * into `headers`.
  *
  *  - A status line ("HTTP/...") starts a new response, so `headers` is
  *    cleared. Only the final response's headers are kept, e.g. not those
  *    of a "100 Continue" or a proxy CONNECT.
  *  - The trailing CR/LF is removed, and the blank line that ends the
  *    header block is skipped.
  *  - A line starting with a space or tab continues the previous header
  *    (obsolete line folding) and is joined to it with a single space.
 **/
void
collectHeaderLine ( std::vector<std::string> & headers,
                    const std::string        & line )
{
    std::string s = line;

    while ( ! s.empty() && (s.back() == '\n' || s.back() == '\r') )
        s.pop_back();

    if ( s.compare(0, 5, "HTTP/") == 0 ) {
        headers.clear();
        return;
    }
    if ( s.empty() )
        return;

    if ( s[0] == ' ' || s[0] == '\t' )
    {
        const size_t start = s.find_first_not_of(" \t");

        if ( ! headers.empty() && start != std::string::npos )
        {
            headers.back() += ' ';
            headers.back() += s.substr(start);
        }
        return;
    }

    headers.push_back(std::move(s));
}


bool
SessionUpdate::empty() const
{
    return ! setCatalog && ! setSchema && setSession.empty()
        && clearSession.empty() && addedPrepare.empty()
        && deallocatedPrepare.empty() && ! startedTransaction
        && ! clearTransaction && unsupported.empty();
}


/** Fold one "Name: value" header line into `update`.
  *
  * Header names are matched case-insensitively, and names and values are
  * trimmed of spaces, tabs and a stray CR. Lines without a ':' and
  * unrelated headers are ignored. A later set or clear of the same session
  * property, or add or deallocate of the same prepared statement,
  * overrides an earlier one.
  *
  * X-Trino-Added-Prepare is "name=sql[,name=sql...]" and
  * X-Trino-Deallocated-Prepare is "name[,name...]", every part URL-encoded
  * (so a ',' or '=' inside one is %-escaped).
  *
  * X-Trino-Started-Transaction-Id (START TRANSACTION) and
  * X-Trino-Clear-Transaction-Id (COMMIT, ROLLBACK): the later one wins.
  *
  * @throws ProtocolException for an X-Trino-Set-Session or
  *         X-Trino-Clear-Session header whose property name isn't valid
  *         (see isValidSessionName()), a malformed %-escape in a
  *         session value or prepared-statement header, a prepare
  *         header with an empty name or (when added) no '=', or a
  *         started transaction id that is empty or has control
  *         characters.
 **/
void
applyHeader ( SessionUpdate & update, const std::string & line )
{
    const size_t colon = line.find(':');
    if ( colon == std::string::npos )
        return;

    const std::string name  = toLower(trim(line.substr(0, colon)));
    const std::string value = trim(line.substr(colon + 1));

    if ( name.compare(0, 8, "x-trino-") != 0 )
        return;

    if ( name == "x-trino-set-catalog" ) {
        update.setCatalog = value;
    }
    else if ( name == "x-trino-set-schema" ) {
        update.setSchema = value;
    }
    else if ( name == "x-trino-set-session" )
    {
        // "name=value": the value is URL-encoded and may itself contain '='.
        const size_t      eq   = value.find('=');
        const std::string prop = trim(value.substr(0, eq));
        const std::string val  = ( eq == std::string::npos )
                               ? std::string() : urlDecode(trim(value.substr(eq + 1)));

        if ( ! isValidSessionName(prop) )
            throw ProtocolException("Trino response: X-Trino-Set-Session has an invalid property name '" +
                                    prop + "'");

        eraseValue(update.clearSession, prop);
        update.setSession[prop] = val;
    }
    else if ( name == "x-trino-clear-session" )
    {
        if ( ! isValidSessionName(value) )
            throw ProtocolException("Trino response: X-Trino-Clear-Session has an invalid property name '" +
                                    value + "'");

        update.setSession.erase(value);
        eraseValue(update.clearSession, value);
        update.clearSession.push_back(value);
    }
    else if ( name == "x-trino-added-prepare" )
    {
        // name=sql[,name=sql...]; both sides are URL-encoded, so the first
        // '=' ends the name and ',' only separates entries.
        for ( const auto & part : splitList(value) )
        {
            const size_t eq = part.find('=');
            if ( eq == std::string::npos )
                throw ProtocolException("Trino response: X-Trino-Added-Prepare entry without '=': '" +
                                        part + "'");

            const std::string stmt = urlDecode(trim(part.substr(0, eq)));
            if ( stmt.empty() )
                throw ProtocolException("Trino response: X-Trino-Added-Prepare has an empty name");

            eraseValue(update.deallocatedPrepare, stmt);
            update.addedPrepare[stmt] = urlDecode(trim(part.substr(eq + 1)));
        }
    }
    else if ( name == "x-trino-deallocated-prepare" )
    {
        for ( const auto & part : splitList(value) )
        {
            const std::string stmt = urlDecode(part);
            if ( stmt.empty() )
                throw ProtocolException("Trino response: X-Trino-Deallocated-Prepare has an empty name");

            update.addedPrepare.erase(stmt);
            eraseValue(update.deallocatedPrepare, stmt);
            update.deallocatedPrepare.push_back(stmt);
        }
    }
    else if ( name == "x-trino-started-transaction-id" )
    {
        // Sent back in X-Trino-Transaction-Id, so it must be a safe value.
        const bool control = std::any_of(value.begin(), value.end(), [] ( char c ) {
            return static_cast<unsigned char>(c) < 0x20 || c == 0x7f;
        });
        if ( value.empty() || control )
            throw ProtocolException("Trino response: X-Trino-Started-Transaction-Id has an invalid id '" +
                                    value + "'");

        update.startedTransaction = value;
        update.clearTransaction   = false;
    }
    else if ( name == "x-trino-clear-transaction-id" )
    {
        update.startedTransaction.reset();
        update.clearTransaction = true;
    }
    else
    {
        for ( const char * hdr : kUnsupportedStateHeaders )
        {
            if ( name == toLower(hdr) )
            {
                eraseValue(update.unsupported, hdr);
                update.unsupported.push_back(hdr);
                break;
            }
        }
    }
}


/** Percent-encode `s` the way Java's URLEncoder does for the characters
  * it keeps: A-Z a-z 0-9 - _ . * pass through, every other byte becomes
  * %XX (uppercase hex). Spaces are written as %20, not '+'.
 **/
std::string
urlEncode ( const std::string & s )
{
    static const char kHex[] = "0123456789ABCDEF";
    std::string out;

    out.reserve(s.size());

    for ( const char ch : s )
    {
        const unsigned char c = static_cast<unsigned char>(ch);

        if ( (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
            || c == '-' || c == '_' || c == '.' || c == '*' )
        {
            out += ch;
        }
        else
        {
            out += '%';
            out += kHex[c >> 4];
            out += kHex[c & 0x0F];
        }
    }

    return out;
}


/** Decode %XX escapes (either hex case) and '+' (as a space).
  * @throws ProtocolException on a truncated or non-hex escape.
 **/
std::string
urlDecode ( const std::string & s )
{
    std::string out;

    out.reserve(s.size());

    for ( size_t i = 0; i < s.size(); ++i )
    {
        if ( s[i] == '+' ) {
            out += ' ';
        }
        else if ( s[i] == '%' )
        {
            const int hi = ( i + 2 < s.size() ) ? hexValue(s[i + 1]) : -1;
            const int lo = ( i + 2 < s.size() ) ? hexValue(s[i + 2]) : -1;

            if ( hi < 0 || lo < 0 )
                throw ProtocolException("Trino response: malformed %-escape in '" + s + "'");

            out += static_cast<char>((hi << 4) | lo);
            i   += 2;
        }
        else {
            out += s[i];
        }
    }

    return out;
}


/** The X-Trino-Prepared-Statement header value for `prepared` (name ->
  * SQL): "name=sql,name=sql" with every name and SQL text urlEncode()d.
  * Empty if there are none.
 **/
std::string
preparedStatementHeader ( const std::map<std::string, std::string> & prepared )
{
    std::string out;

    for ( const auto & stmt : prepared )
    {
        if ( ! out.empty() )
            out += ',';
        out += urlEncode(stmt.first) + "=" + urlEncode(stmt.second);
    }
    return out;
}


// ── Client headers ────────────────────────────────────────────────────────────

namespace {

void
checkHeaderValue ( const char * field, const std::string & value )
{
    if ( value.find_first_of(std::string("\r\n\0", 3)) != std::string::npos )
        throw std::invalid_argument(std::string("ClientOptions: ") + field +
                                    " contains a CR, LF or NUL character");
}

} // namespace


/** @throws std::invalid_argument if a header value in `options` contains
  *         CR, LF or NUL (which would break the header), or a client tag
  *         is empty or contains ',' (the tag separator).
 **/
void
validateHeaderOptions ( const ClientOptions & options )
{
    checkHeaderValue("source",     options.source);
    checkHeaderValue("clientInfo", options.clientInfo);
    checkHeaderValue("traceToken", options.traceToken);
    checkHeaderValue("timeZone",   options.timeZone);
    checkHeaderValue("language",   options.language);

    for ( const auto & tag : options.clientTags )
    {
        if ( tag.empty() )
            throw std::invalid_argument("ClientOptions: clientTags has an empty tag");
        if ( tag.find(',') != std::string::npos )
            throw std::invalid_argument("ClientOptions: client tag '" + tag + "' contains ','");
        checkHeaderValue("clientTags", tag);
    }
}


/** The identification and session headers for `options`, as "Name: value"
  * lines: X-Trino-Source, -Client-Tags, -Client-Info, -Trace-Token,
  * -Time-Zone, -Language and -Client-Capabilities. An empty option sends
  * no header. The options must have passed validateHeaderOptions().
  *
  * X-Trino-Transaction-Id is always sent: `transactionId`, or NONE outside
  * a transaction. Without it Trino refuses START TRANSACTION
  * (INCOMPATIBLE_CLIENT).
 **/
std::vector<std::string>
requestHeaders ( const ClientOptions & options, const std::string & transactionId )
{
    std::vector<std::string> out;

    auto add = [&out] ( const char * name, const std::string & value )
    {
        if ( ! value.empty() )
            out.push_back(std::string(name) + ": " + value);
    };

    std::string tags;
    for ( const auto & tag : options.clientTags )
    {
        if ( ! tags.empty() )
            tags += ',';
        tags += tag;
    }

    add("X-Trino-Source",      options.source);
    add("X-Trino-Client-Tags", tags);
    add("X-Trino-Client-Info", options.clientInfo);
    add("X-Trino-Trace-Token", options.traceToken);
    add("X-Trino-Time-Zone",   options.timeZone);
    add("X-Trino-Language",    options.language);

    if ( options.parametricDatetime )
        out.push_back("X-Trino-Client-Capabilities: PARAMETRIC_DATETIME");

    out.push_back("X-Trino-Transaction-Id: " + ( transactionId.empty() ? std::string("NONE")
                                                                         : transactionId ));
    return out;
}


/** Remove trailing whitespace, then at most one trailing ';', then any
  * whitespace before it. Trino rejects a statement ending in ';'.
 **/
std::string
stripTrailingSemicolon ( const std::string & sql )
{
    const char * ws  = " \t\r\n\f\v";
    size_t       end = sql.find_last_not_of(ws);

    if ( end == std::string::npos )
        return {};

    if ( sql[end] == ';' )
    {
        if ( end == 0 )
            return {};
        end = sql.find_last_not_of(ws, end - 1);
        if ( end == std::string::npos )
            return {};
    }

    return sql.substr(0, end + 1);
}


/** True if `sql` is a COMMIT statement ("COMMIT [WORK]"): its first word,
  * after whitespace and -- or block comments, is COMMIT in any case.
 **/
bool
isCommitStatement ( const std::string & sql )
{
    const char * ws  = " \t\r\n\f\v";
    size_t       pos = 0;

    while ( true )
    {
        pos = sql.find_first_not_of(ws, pos);
        if ( pos == std::string::npos )
            return false;

        if ( sql.compare(pos, 2, "--") == 0 )
        {
            pos = sql.find('\n', pos);
            if ( pos == std::string::npos )
                return false;
        }
        else if ( sql.compare(pos, 2, "/*") == 0 )
        {
            pos = sql.find("*/", pos + 2);
            if ( pos == std::string::npos )
                return false;
            pos += 2;
        }
        else
            break;
    }

    const std::string word = "commit";
    if ( toLower(sql.substr(pos, word.size())) != word )
        return false;

    // The word must end there: COMMITTED or commit_log is not COMMIT.
    const size_t after = pos + word.size();
    if ( after == sql.size() )
        return true;

    return ( sql[after] != '\0' && std::strchr(" \t\r\n\f\v;", sql[after]) != nullptr )
        || sql.compare(after, 2, "--") == 0
        || sql.compare(after, 2, "/*") == 0;
}


/** True if `name` is a valid session property name: one or more of
  * [A-Za-z0-9_.] (catalog properties are "catalog.property").
 **/
bool
isValidSessionName ( const std::string & name )
{
    if ( name.empty() )
        return false;

    for ( const char c : name )
    {
        const bool ok = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
                     || (c >= '0' && c <= '9') || c == '_' || c == '.';
        if ( ! ok )
            return false;
    }

    return true;
}


/** Parse one response body.
  *
  * @param body      Raw JSON response body.
  * @param withRows  Convert the page's "data" rows into Values. Pass false
  *                  when only paging and error detection are needed.
  * @throws QueryException    if the page contains an "error" object.
  * @throws ProtocolException if the body is not a valid Trino response.
 **/
Page
parsePage ( const std::string & body, bool withRows )
{
    tcajson::JSON doc;

    if ( ! doc.parse(body) )
    {
        throw ProtocolException("Trino response is not valid JSON (offset " +
                                std::to_string(doc.getErrorPos()) + " near '" +
                                doc.getErrorStr() + "'): " + snippet(body));
    }
    if ( doc.getRootType() != tcajson::JSON_OBJECT )
        throw ProtocolException("Trino response is not a JSON object: " + snippet(body));

    const JsonObject & root = doc.json();
    Page page;

    page.queryId = stringField(root, "id", "");

    // Check for a query failure first; the rest of a failed page is moot.
    const JsonType * err = root["error"];
    if ( isType(err, tcajson::JSON_OBJECT) )
        throwQueryError(*static_cast<const JsonObject*>(err), page.queryId);

    page.nextUri = stringField(root, "nextUri", "");

    const JsonType * stats = root["stats"];
    if ( isType(stats, tcajson::JSON_OBJECT) )
        page.state = stringField(*static_cast<const JsonObject*>(stats), "state", "stats.");

    const JsonType * cols = root["columns"];
    if ( cols != nullptr && cols->getType() != tcajson::JSON_NULL )
        parseColumns(cols, page);

    if ( withRows )
    {
        const JsonType * data = root["data"];
        if ( data != nullptr && data->getType() != tcajson::JSON_NULL )
            parseRows(data, page);
    }

    const std::string updateType = stringField(root, "updateType", "");
    if ( ! updateType.empty() )
        page.updateType = updateType;

    page.updateCount = intField(root, "updateCount", "");

    return page;
}


/** How a query ended, from a GET /v1/query/<id> body (QueryInfo; only the
  * top-level "state", "errorCode" and "updateType" are read, so
  * ?pruned=true is enough).
  *
  * A write (any statement with an "updateType": INSERT, CTAS, DELETE,
  * ALTER TABLE EXECUTE, CALL, DDL, ...) is never reported as cancelled:
  * Trino can commit it (e.g. an Iceberg INSERT while FINISHING) and still
  * end the query FAILED with USER_CANCELED.
  *
  * @return  true for a read that ended FAILED with USER_CANCELED; false for
  *          FINISHED, any other failure, or a cancelled write; nullopt
  *          while the query hasn't reached a final state yet.
  * @throws ProtocolException  for a body that isn't a QueryInfo object.
 **/
std::optional<bool>
queryInfoCancelled ( const std::string & body )
{
    tcajson::JSON doc;

    if ( ! doc.parse(body) || doc.getRootType() != tcajson::JSON_OBJECT )
        throw ProtocolException("Trino query info is not a JSON object: " + snippet(body));

    const JsonObject &  root  = doc.json();
    const std::string   state = stringField(root, "state", "");

    if ( state.empty() )
        throw ProtocolException("Trino query info has no 'state': " + snippet(body));

    if ( state == "FINISHED" )
        return false;
    if ( state != "FAILED" )
        return std::nullopt;

    const JsonType * code = root["errorCode"];
    if ( ! isType(code, tcajson::JSON_OBJECT) )
        return false;

    if ( stringField(*static_cast<const JsonObject*>(code), "name", "errorCode.") != "USER_CANCELED" )
        return false;

    return stringField(root, "updateType", "").empty();
}


/** Merge a parsed page into a result.
  *
  * Records the query ID, the columns (from the first page that has them) and
  * the update type/count. Rows are validated against the column count, then
  * either moved into `result.rows` or, when `handler` is set, passed to the
  * handler.
  *
  * @return  false if the handler asked to stop.
  * @throws ProtocolException if rows arrive before the columns, or a row's
  *         length doesn't match the column count.
 **/
bool
applyPage ( QueryResult & result, Page & page, const RowHandler * handler )
{
    if ( result.queryId.empty() )
        result.queryId = page.queryId;

    if ( page.hasColumns && result.columns.empty() )
        result.columns = std::move(page.columns);

    if ( page.updateType )
        result.updateType = page.updateType;
    if ( page.updateCount )
        result.updateCount = page.updateCount;

    if ( page.rows.empty() )
        return true;

    if ( result.columns.empty() )
        throw ProtocolException("Trino response: data received before column metadata");

    for ( Row & row : page.rows )
    {
        if ( row.size() != result.columns.size() )
        {
            throw ProtocolException("Trino response: row has " +
                                    std::to_string(row.size()) + " values, expected " +
                                    std::to_string(result.columns.size()));
        }

        if ( handler != nullptr )
        {
            if ( ! (*handler)(result.columns, row) )
                return false;
        }
        else
        {
            result.rows.push_back(std::move(row));
        }
    }

    return true;
}


// ── EXECUTE IMMEDIATE ────────────────────────────────────────────────────────

namespace {

const std::string  kImmediatePrefix = "EXECUTE IMMEDIATE '";


/** Parse a leading "line L:C: " from `msg`.
  * @return  the length of the prefix, or 0 if there is none.
 **/
size_t
parseLinePrefix ( const std::string & msg, int & line, int & column )
{
    static const std::string tag = "line ";

    if ( msg.compare(0, tag.size(), tag) != 0 )
        return 0;

    size_t pos   = tag.size();
    auto   digits = [&] ( int & out ) -> bool
    {
        size_t start = pos;
        long   v     = 0;
        while ( pos < msg.size() && msg[pos] >= '0' && msg[pos] <= '9' && pos - start < 9 )
            v = v * 10 + (msg[pos++] - '0');
        out = static_cast<int>(v);
        return pos > start;
    };

    if ( ! digits(line) || pos >= msg.size() || msg[pos++] != ':' )
        return 0;
    if ( ! digits(column) || msg.compare(pos, 2, ": ") != 0 )
        return 0;

    return pos + 2;
}

} // namespace


/** The statement Client sends for query(sql, params):
  *
  *   EXECUTE IMMEDIATE '<sql, trailing ; stripped, ' doubled>'
  *   USING <lit1>, <lit2>, ...
  *
  * USING is on its own line so error positions can be mapped back (see
  * mapImmediateLocation()). It is omitted when `params` is empty.
 **/
std::string
wrapExecuteImmediate ( const std::string        & sql,
                       const std::vector<Param> & params )
{
    const std::string stmt = stripTrailingSemicolon(sql);

    std::string out = kImmediatePrefix;
    out.reserve(out.size() + stmt.size() + 16 + params.size() * 8);

    for ( char c : stmt )
    {
        if ( c == '\'' )
            out += '\'';
        out += c;
    }
    out += '\'';

    for ( size_t i = 0; i < params.size(); ++i )
    {
        out += ( i == 0 ) ? "\nUSING " : ", ";
        out += params[i].literal();
    }
    return out;
}


/** Map an error position reported for wrapExecuteImmediate(sql, ...) back
  * to `sql`. With `n` lines in sql (after stripTrailingSemicolon(); lines
  * end at '\n'):
  *   - lines 1..n are the statement: same line, column - 19 (the length
  *     of "EXECUTE IMMEDIATE '"; Trino shifts every line by that much);
  *   - anything else (the USING line, or a position that maps before
  *     column 1) has no position in sql: nullopt.
  * @return  { line, column }, 1-based.
 **/
std::optional<std::pair<int, int>>
mapImmediateLocation ( const std::string & sql, int line, int column )
{
    const std::string stmt  = stripTrailingSemicolon(sql);
    const int         lines = 1 + static_cast<int>(std::count(stmt.begin(), stmt.end(), '\n'));
    const int         shift = static_cast<int>(kImmediatePrefix.size());

    if ( line < 1 || line > lines || column - shift < 1 )
        return std::nullopt;

    return std::make_pair(line, column - shift);
}


/** `ex`, raised by wrapExecuteImmediate(sql, ...), with its position
  * mapped by mapImmediateLocation(). A leading "line L:C: " in message()
  * that matches the reported position is rewritten too. If the position
  * doesn't map, line and column become -1 and the message is kept as
  * Trino sent it. All other fields are unchanged.
 **/
QueryException
remapImmediateError ( const QueryException & ex, const std::string & sql )
{
    auto mapped = mapImmediateLocation(sql, ex.line(), ex.column());

    if ( ! mapped )
    {
        return QueryException(ex.message(), ex.queryId(), ex.errorName(),
                              ex.errorCode(), ex.errorType(), -1, -1);
    }

    std::string message = ex.message();
    int         mline   = 0;
    int         mcol    = 0;
    size_t      plen    = parseLinePrefix(message, mline, mcol);

    if ( plen > 0 && mline == ex.line() && mcol == ex.column() )
    {
        message = "line " + std::to_string(mapped->first) + ":" +
                  std::to_string(mapped->second) + ": " + message.substr(plen);
    }

    return QueryException(message, ex.queryId(), ex.errorName(), ex.errorCode(),
                          ex.errorType(), mapped->first, mapped->second);
}

} // namespace detail
} // namespace trino
