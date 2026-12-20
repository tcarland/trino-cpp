/*  Unit tests for Trino response parsing (src/trino-protocol.h), the
 *  public Value / QueryResult / QueryException types, parameter literals /
 *  identifier quoting (Param, sqlLiteral, quoteIdentifier), the INSERT
 *  statement builder (src/trino-insert.h), and table procedure statements
 *  (src/trino-maintenance.h). No server needed: every
 *  response case feeds recorded bodies through the same code the Client
 *  uses.
 */
#include "trino-insert.h"
#include "trino-maintenance.h"
#include "trino-protocol.h"
#include "trino-query.h"
#include "trino-transport.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstdint>
#include <functional>
#include <iostream>
#include <limits>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <vector>

using trino::CancelledException;
using trino::Column;
using trino::Client;
using trino::ClientOptions;
using trino::InsertException;
using trino::InsertOptions;
using trino::InsertResult;
using trino::Param;
using trino::ProcedureArgs;
using trino::Params;
using trino::ProtocolException;
using trino::QueryException;
using trino::QueryResult;
using trino::Row;
using trino::RetryPolicy;
using trino::TrinoException;
using trino::Value;
using trino::ValueError;
using trino::quoteIdentifier;
using trino::sqlLiteral;
using trino::detail::Page;
using trino::detail::InsertBuilder;
using trino::detail::SessionUpdate;
using trino::detail::applyHeader;
using trino::detail::applyPage;
using trino::detail::collectHeaderLine;
using trino::detail::insertHeader;
using trino::detail::isCommitStatement;
using trino::detail::isValidSessionName;
using trino::detail::isProcedureName;
using trino::detail::mapImmediateLocation;
using trino::detail::parsePage;
using trino::detail::procedureMetrics;
using trino::detail::queryInfoCancelled;
using trino::detail::remapImmediateError;
using trino::detail::stripTrailingSemicolon;
using trino::detail::tableProcedureSql;
using trino::detail::urlDecode;
using trino::detail::urlEncode;
using trino::detail::utf16Length;
using trino::detail::varcharMapParam;
using trino::detail::wrapExecuteImmediate;

using namespace std::chrono_literals;


/** Options for clients pointed at a closed port: fail at once. **/
static ClientOptions
noRetry()
{
    ClientOptions o;
    o.retry.maxRetryTime = 0ms;
    return o;
}

static int  g_checks   = 0;
static int  g_failures = 0;

#define CHECK(cond)                                                           \
    do {                                                                      \
        ++g_checks;                                                           \
        if ( ! (cond) ) {                                                     \
            ++g_failures;                                                     \
            std::cerr << __FILE__ << ":" << __LINE__ << ": CHECK failed: "    \
                      << #cond << "\n";                                       \
        }                                                                     \
    } while ( 0 )

#define CHECK_THROWS(ExType, expr)                                            \
    do {                                                                      \
        ++g_checks;                                                           \
        bool _caught = false;                                                 \
        try { (void)(expr); }                                                 \
        catch ( const ExType & ) { _caught = true; }                          \
        catch ( ... ) {}                                                      \
        if ( ! _caught ) {                                                    \
            ++g_failures;                                                     \
            std::cerr << __FILE__ << ":" << __LINE__ << ": expected "         \
                      << #ExType << " from: " << #expr << "\n";               \
        }                                                                     \
    } while ( 0 )


/** Run a sequence of pages through parsePage/applyPage like Client::query. **/
static QueryResult
collect ( const std::vector<std::string> & bodies )
{
    QueryResult result;
    for ( const auto & body : bodies )
    {
        Page page = parsePage(body);
        applyPage(result, page, nullptr);
    }
    return result;
}


// ----------------------------------------------------------------------

static void
testTypesPage()
{
    const std::string body = R"J({
        "id": "20261218_000001_00000_abcde",
        "nextUri": "http://localhost:8080/v1/statement/executing/q1/y/1",
        "columns": [
            { "name": "b",   "type": "boolean" },
            { "name": "i",   "type": "integer" },
            { "name": "big", "type": "bigint" },
            { "name": "d",   "type": "double" },
            { "name": "dec", "type": "decimal(38,10)" },
            { "name": "s",   "type": "varchar" },
            { "name": "dt",  "type": "date" },
            { "name": "arr", "type": "array(integer)" },
            { "name": "m",   "type": "map(varchar,integer)" },
            { "name": "n",   "type": "varchar" }
        ],
        "data": [
            [ true, 42, 9007199254740993, 3.5, "12345678901234567890.0123456789",
              "a\"b\ncaf\u00e9", "2026-12-18", [1, null, 3], {"k": 1}, null ]
        ],
        "stats": { "state": "RUNNING" }
    })J";

    Page page = parsePage(body);

    CHECK(page.queryId == "20261218_000001_00000_abcde");
    CHECK(page.nextUri == "http://localhost:8080/v1/statement/executing/q1/y/1");
    CHECK(page.state == "RUNNING");
    CHECK(page.hasColumns);
    CHECK(page.columns.size() == 10);
    CHECK(page.columns[4].name == "dec");
    CHECK(page.columns[4].type == "decimal(38,10)");
    CHECK(page.rows.size() == 1);

    const Row & r = page.rows[0];
    CHECK(r.size() == 10);

    CHECK(r[0].kind() == Value::Kind::Boolean);
    CHECK(r[0].asBool() == true);

    CHECK(r[1].kind() == Value::Kind::Number);
    CHECK(r[1].asInt64() == 42);

    // 2^53 + 1: not representable as a double, must survive exactly.
    CHECK(r[2].text() == "9007199254740993");
    CHECK(r[2].asInt64() == INT64_C(9007199254740993));

    CHECK(r[3].asDouble() == 3.5);

    CHECK(r[4].kind() == Value::Kind::String);
    CHECK(r[4].asString() == "12345678901234567890.0123456789");

    CHECK(r[5].asString() == "a\"b\ncaf\xC3\xA9");   // unescaped, UTF-8
    CHECK(r[6].asString() == "2026-12-18");

    CHECK(r[7].kind() == Value::Kind::Array);
    CHECK(r[7].text().find("null") != std::string::npos);
    CHECK(r[8].kind() == Value::Kind::Object);
    CHECK(r[8].text().find("\"k\"") != std::string::npos);

    CHECK(r[9].isNull());
    CHECK(r[9].kind() == Value::Kind::Null);
    CHECK(r[9].text().empty());
}


static void
testBigintExtremes()
{
    const std::string body = R"J({ "id": "q",
        "columns": [ { "name": "v", "type": "bigint" } ],
        "data": [ [9223372036854775807], [-9223372036854775808], [0] ] })J";

    QueryResult res = collect({ body });

    CHECK(res.rows.size() == 3);
    CHECK(res.rows[0][0].asInt64() == std::numeric_limits<int64_t>::max());
    CHECK(res.rows[1][0].asInt64() == std::numeric_limits<int64_t>::min());
    CHECK(res.rows[0][0].text() == "9223372036854775807");
    CHECK(res.rows[2][0].asInt64() == 0);
}


static void
testDoubles()
{
    const std::string body = R"J({ "id": "q",
        "columns": [ { "name": "v", "type": "double" } ],
        "data": [ ["NaN"], ["Infinity"], ["-Infinity"], [1.0E-7], [-2.5] ] })J";

    QueryResult res = collect({ body });

    CHECK(res.rows.size() == 5);
    CHECK(std::isnan(res.rows[0][0].asDouble()));
    CHECK(res.rows[1][0].asDouble() == std::numeric_limits<double>::infinity());
    CHECK(res.rows[2][0].asDouble() == -std::numeric_limits<double>::infinity());
    CHECK(res.rows[3][0].asDouble() == 1.0e-7);
    CHECK(res.rows[4][0].asDouble() == -2.5);
}


static void
testPaging()
{
    // Typical sequence: queued (no columns), columns with no data, data
    // pages, then a final page without nextUri.
    const std::vector<std::string> bodies = {
        R"J({ "id": "q2", "nextUri": "http://h/1", "stats": { "state": "QUEUED" } })J",
        R"J({ "id": "q2", "nextUri": "http://h/2",
             "columns": [ { "name": "a", "type": "integer" },
                          { "name": "b", "type": "varchar" } ] })J",
        R"J({ "id": "q2", "nextUri": "http://h/3",
             "columns": [ { "name": "a", "type": "integer" },
                          { "name": "b", "type": "varchar" } ],
             "data": [ [1, "x"], [2, null] ] })J",
        R"J({ "id": "q2", "nextUri": "http://h/4", "data": [] })J",
        R"J({ "id": "q2",
             "columns": [ { "name": "a", "type": "integer" },
                          { "name": "b", "type": "varchar" } ],
             "data": [ [3, "z"] ], "stats": { "state": "FINISHED" } })J"
    };

    Page first = parsePage(bodies[0]);
    CHECK(! first.hasColumns);
    CHECK(first.nextUri == "http://h/1");

    Page last = parsePage(bodies.back());
    CHECK(last.nextUri.empty());
    CHECK(last.state == "FINISHED");

    QueryResult res = collect(bodies);

    CHECK(res.queryId == "q2");
    CHECK(res.columns.size() == 2);
    CHECK(res.rows.size() == 3);
    CHECK(res.rows[0][0].asInt64() == 1);
    CHECK(res.rows[1][1].isNull());
    CHECK(res.rows[2][1].asString() == "z");
    CHECK(res.columnIndex("b") == 1);
    CHECK(res.columnIndex("missing") == -1);
    CHECK(! res.updateType.has_value());
}


static void
testNullNextUri()
{
    Page page = parsePage(R"J({ "id": "q", "nextUri": null })J");
    CHECK(page.nextUri.empty());
}


static void
testUpdate()
{
    QueryResult res = collect({
        R"J({ "id": "q3", "nextUri": "http://h/1" })J",
        R"J({ "id": "q3", "updateType": "INSERT",
             "columns": [ { "name": "rows", "type": "bigint" } ],
             "data": [ [5] ], "updateCount": 5 })J"
    });

    CHECK(res.updateType.has_value() && *res.updateType == "INSERT");
    CHECK(res.updateCount.has_value() && *res.updateCount == 5);
    CHECK(res.rows.size() == 1);
}


static void
testQueryErrors()
{
    const std::string withLocation = R"J({ "id": "q4",
        "stats": { "state": "FAILED" },
        "error": {
            "message": "line 1:15: Table 'tpch.sf1.nope' does not exist",
            "errorCode": 46,
            "errorName": "TABLE_NOT_FOUND",
            "errorType": "USER_ERROR",
            "errorLocation": { "lineNumber": 1, "columnNumber": 15 }
        } })J";

    bool caught = false;
    try {
        parsePage(withLocation);
    } catch ( const QueryException & ex ) {
        caught = true;
        CHECK(ex.queryId() == "q4");
        CHECK(ex.errorName() == "TABLE_NOT_FOUND");
        CHECK(ex.errorCode() == 46);
        CHECK(ex.errorType() == "USER_ERROR");
        CHECK(ex.line() == 1);
        CHECK(ex.column() == 15);
        CHECK(ex.message() == "line 1:15: Table 'tpch.sf1.nope' does not exist");
        CHECK(std::string(ex.what()) ==
              "TABLE_NOT_FOUND: line 1:15: Table 'tpch.sf1.nope' does not exist "
              "(query q4, line 1:15)");
    }
    CHECK(caught);

    // No location; error detected even when rows are not being converted.
    const std::string noLocation = R"J({ "id": "q5",
        "error": { "message": "Query exceeded maximum time limit",
                   "errorCode": 131075, "errorName": "EXCEEDED_TIME_LIMIT",
                   "errorType": "INSUFFICIENT_RESOURCES" } })J";

    caught = false;
    try {
        parsePage(noLocation, false);
    } catch ( const QueryException & ex ) {
        caught = true;
        CHECK(ex.line() == -1);
        CHECK(ex.column() == -1);
        CHECK(std::string(ex.what()) ==
              "EXCEEDED_TIME_LIMIT: Query exceeded maximum time limit (query q5)");
    }
    CHECK(caught);

    // Error on a later page; QueryException is still a TrinoException.
    CHECK_THROWS(trino::TrinoException, collect({
        R"J({ "id": "q6", "nextUri": "http://h/1" })J",
        R"J({ "id": "q6", "error": { "message": "boom", "errorCode": 1,
             "errorName": "GENERIC_INTERNAL_ERROR", "errorType": "INTERNAL_ERROR" } })J"
    }));
}


static void
testProtocolErrors()
{
    CHECK_THROWS(ProtocolException, parsePage(""));
    CHECK_THROWS(ProtocolException, parsePage("<html>502 Bad Gateway</html>"));
    CHECK_THROWS(ProtocolException, parsePage(R"J({ "id": "q", )J"));
    CHECK_THROWS(ProtocolException, parsePage(R"J([ { "id": "q" } ])J"));
    CHECK_THROWS(ProtocolException, parsePage(R"J({ "id": 7 })J"));
    CHECK_THROWS(ProtocolException, parsePage(R"J({ "id": "q", "columns": {} })J"));
    CHECK_THROWS(ProtocolException, parsePage(R"J({ "id": "q", "columns": [ 1 ] })J"));
    CHECK_THROWS(ProtocolException, parsePage(R"J({ "id": "q", "data": [ 1 ] })J"));
    CHECK_THROWS(ProtocolException, parsePage(R"J({ "id": "q", "updateCount": 1.5 })J"));

    // Row data before any column metadata.
    CHECK_THROWS(ProtocolException, collect({ R"J({ "id": "q", "data": [ [1] ] })J" }));

    // Row length doesn't match the columns.
    CHECK_THROWS(ProtocolException, collect({
        R"J({ "id": "q", "columns": [ { "name": "a", "type": "integer" } ],
             "data": [ [1, 2] ] })J" }));

    // A non-JSON body is reported with a snippet, not the whole body.
    try {
        parsePage(std::string(1000, 'x'));
    } catch ( const ProtocolException & ex ) {
        CHECK(std::string(ex.what()).size() < 400);
    }
}


static void
testWithoutRows()
{
    Page page = parsePage(R"J({ "id": "q", "nextUri": "http://h/2",
        "columns": [ { "name": "a", "type": "integer" } ],
        "data": [ [1], [2] ] })J", false);

    CHECK(page.rows.empty());
    CHECK(page.hasColumns);
    CHECK(page.nextUri == "http://h/2");
}


/** Process pages the way Client::execute() does: rows are not converted. **/
static QueryResult
collectMeta ( const std::vector<std::string> & bodies )
{
    QueryResult result;
    for ( const auto & body : bodies )
    {
        Page page = parsePage(body, false);
        CHECK(applyPage(result, page, nullptr));
    }
    return result;
}


static void
testExecutePages()
{
    // INSERT: the count arrives on a later page than the first.
    QueryResult r = collectMeta({
        R"J({ "id": "qi", "nextUri": "http://h/1", "stats": { "state": "QUEUED" } })J",
        R"J({ "id": "qi", "nextUri": "http://h/2", "updateType": "INSERT",
             "columns": [ { "name": "rows", "type": "bigint" } ] })J",
        R"J({ "id": "qi", "updateType": "INSERT",
             "columns": [ { "name": "rows", "type": "bigint" } ],
             "data": [ [2] ], "updateCount": 2 })J" });
    CHECK(r.queryId == "qi");
    CHECK(r.updateType && *r.updateType == "INSERT");
    CHECK(r.updateCount && *r.updateCount == 2);
    CHECK(r.rows.empty());

    // DELETE whose connector can't count rows: no updateCount, not zero.
    r = collectMeta({
        R"J({ "id": "qd", "updateType": "DELETE",
             "columns": [ { "name": "rows", "type": "bigint" } ],
             "data": [ [null] ] })J" });
    CHECK(r.updateType && *r.updateType == "DELETE");
    CHECK(! r.updateCount.has_value());

    // DELETE that matched nothing: a real zero.
    r = collectMeta({
        R"J({ "id": "qz", "updateType": "DELETE",
             "columns": [ { "name": "rows", "type": "bigint" } ],
             "data": [ [0] ], "updateCount": 0 })J" });
    CHECK(r.updateCount && *r.updateCount == 0);

    // DDL: placeholder result column, no count.
    r = collectMeta({
        R"J({ "id": "qc", "nextUri": "http://h/1" })J",
        R"J({ "id": "qc", "updateType": "CREATE TABLE",
             "columns": [ { "name": "result", "type": "boolean" } ],
             "data": [ [true] ] })J" });
    CHECK(r.updateType && *r.updateType == "CREATE TABLE");
    CHECK(! r.updateCount.has_value());

    // DDL as Trino 484 sends it: an empty column list and no data.
    r = collectMeta({
        R"J({ "id": "qd", "nextUri": "http://h/1" })J",
        R"J({ "id": "qd", "updateType": "DROP TABLE", "columns": [] })J" });
    CHECK(r.updateType && *r.updateType == "DROP TABLE");
    CHECK(! r.updateCount.has_value());
    CHECK(r.columns.empty());
    CHECK(r.rows.empty());

    // A SELECT run through execute(): rows drained, no update type.
    r = collectMeta({
        R"J({ "id": "qs", "nextUri": "http://h/1",
             "columns": [ { "name": "a", "type": "integer" } ],
             "data": [ [1], [2] ] })J",
        R"J({ "id": "qs", "data": [ [3] ] })J" });
    CHECK(! r.updateType.has_value());
    CHECK(! r.updateCount.has_value());
    CHECK(r.rows.empty());

    // Counts beyond 2^53 are exact.
    r = collectMeta({
        R"J({ "id": "qb", "updateType": "INSERT",
             "updateCount": 9223372036854775807 })J" });
    CHECK(r.updateCount && *r.updateCount == std::numeric_limits<int64_t>::max());

    // A failed write still throws with withRows = false.
    CHECK_THROWS(QueryException, collectMeta({
        R"J({ "id": "qf", "nextUri": "http://h/1" })J",
        R"J({ "id": "qf", "error": { "message": "Insert query has mismatched column types",
             "errorCode": 58, "errorName": "TYPE_MISMATCH", "errorType": "USER_ERROR" } })J" }));
}


static void
testRowHandler()
{
    const std::string body = R"J({ "id": "q7",
        "columns": [ { "name": "a", "type": "integer" } ],
        "data": [ [1], [2], [3], [4] ] })J";

    // Streaming: rows go to the handler, not the result.
    {
        QueryResult          result;
        std::vector<int64_t> seen;
        trino::RowHandler    handler = [&seen] ( const std::vector<Column> & cols, const Row & row ) {
            CHECK(cols.size() == 1);
            seen.push_back(row[0].asInt64());
            return true;
        };

        Page page = parsePage(body);
        CHECK(applyPage(result, page, &handler));
        CHECK(seen.size() == 4);
        CHECK(result.rows.empty());
        CHECK(result.columns.size() == 1);
        CHECK(result.queryId == "q7");
    }

    // Early stop after two rows.
    {
        QueryResult        result;
        int                calls = 0;
        trino::RowHandler  handler = [&calls] ( const std::vector<Column> &, const Row & ) {
            return ++calls < 2;
        };

        Page page = parsePage(body);
        CHECK(! applyPage(result, page, &handler));
        CHECK(calls == 2);
    }
}


static void
testValueConversions()
{
    const Value null;
    const Value num(Value::Kind::Number, "1.5");
    const Value exp(Value::Kind::Number, "1e3");
    const Value big(Value::Kind::Number, "9223372036854775808");
    const Value huge(Value::Kind::Number, "1e400");
    const Value str(Value::Kind::String, "42");
    const Value boo(Value::Kind::Boolean, "false");

    CHECK_THROWS(ValueError, null.asInt64());
    CHECK_THROWS(ValueError, null.asDouble());
    CHECK_THROWS(ValueError, null.asBool());
    CHECK_THROWS(ValueError, null.asString());

    CHECK_THROWS(ValueError, num.asInt64());
    CHECK_THROWS(ValueError, exp.asInt64());
    CHECK_THROWS(ValueError, big.asInt64());
    CHECK_THROWS(ValueError, huge.asDouble());
    CHECK_THROWS(ValueError, str.asInt64());     // strings are not coerced
    CHECK_THROWS(ValueError, str.asDouble());
    CHECK_THROWS(ValueError, boo.asString());
    CHECK_THROWS(ValueError, num.asBool());

    CHECK(num.asDouble() == 1.5);
    CHECK(exp.asDouble() == 1000.0);
    CHECK(boo.asBool() == false);
    CHECK(str.asString() == "42");

    // A Null value never carries text.
    CHECK(Value(Value::Kind::Null, "junk").text().empty());

    // ValueError is a TrinoException.
    CHECK_THROWS(trino::TrinoException, null.asInt64());
}


/** Feed raw lines through collectHeaderLine(), as libcurl would. **/
static std::vector<std::string>
collectHeaders ( const std::vector<std::string> & lines )
{
    std::vector<std::string> headers;
    for ( const auto & line : lines )
        collectHeaderLine(headers, line);
    return headers;
}


static void
testHeaderLines()
{
    // Typical response: status line, headers, blank terminator.
    auto h = collectHeaders({
        "HTTP/1.1 200 OK\r\n",
        "Content-Type: application/json\r\n",
        "X-Trino-Set-Schema: tiny\r\n",
        "\r\n" });
    CHECK(h.size() == 2);
    CHECK(h[0] == "Content-Type: application/json");
    CHECK(h[1] == "X-Trino-Set-Schema: tiny");

    // Interim responses are discarded; only the final block is kept.
    h = collectHeaders({
        "HTTP/1.1 100 Continue\r\n",
        "X-Interim: yes\r\n",
        "\r\n",
        "HTTP/2 200\r\n",
        "x-trino-set-catalog: tpch\r\n",
        "\r\n" });
    CHECK(h.size() == 1);
    CHECK(h[0] == "x-trino-set-catalog: tpch");

    // Bare LF line endings and a line without any terminator.
    h = collectHeaders({ "HTTP/1.1 200 OK\n", "A: 1\n", "B: 2" });
    CHECK(h.size() == 2);
    CHECK(h[0] == "A: 1");
    CHECK(h[1] == "B: 2");

    // Obsolete folding joins continuation lines with one space.
    h = collectHeaders({
        "HTTP/1.1 200 OK\r\n",
        "X-Long: part one\r\n",
        " \t part two\r\n",
        "\tpart three\r\n",
        "   \r\n",                      // whitespace-only continuation: ignored
        "\r\n" });
    CHECK(h.size() == 1);
    CHECK(h[0] == "X-Long: part one part two part three");

    // A continuation with nothing before it is dropped.
    h = collectHeaders({ "HTTP/1.1 200 OK\r\n", " orphan\r\n", "C: 3\r\n" });
    CHECK(h.size() == 1);
    CHECK(h[0] == "C: 3");

    // Each new status line resets (e.g. a 503 seen on the same handle).
    h = collectHeaders({
        "HTTP/1.1 503 Service Unavailable\r\n",
        "Retry-After: 1\r\n",
        "\r\n",
        "HTTP/1.1 200 OK\r\n",
        "\r\n" });
    CHECK(h.empty());
}


/** Fold header lines into a SessionUpdate. **/
static SessionUpdate
sessionFrom ( const std::vector<std::string> & lines )
{
    SessionUpdate update;
    for ( const auto & line : lines )
        applyHeader(update, line);
    return update;
}


static void
testApplyHeader()
{
    // Unrelated and malformed lines change nothing.
    SessionUpdate u = sessionFrom({
        "Content-Type: application/json",
        "X-Trino-Something-New: 1",
        "no colon here",
        "" });
    CHECK(u.empty());

    // USE catalog.schema; mixed-case names, padding and a stray CR.
    u = sessionFrom({ "x-TRINO-set-catalog:  tpch \r", "X-Trino-Set-Schema:\ttiny" });
    CHECK(! u.empty());
    CHECK(u.setCatalog && *u.setCatalog == "tpch");
    CHECK(u.setSchema && *u.setSchema == "tiny");
    CHECK(u.unsupported.empty());

    // USE schema only.
    u = sessionFrom({ "X-Trino-Set-Schema: sf1" });
    CHECK(! u.setCatalog);
    CHECK(u.setSchema && *u.setSchema == "sf1");

    // SET SESSION: decoded values, '=' inside the value, an empty value,
    // and a catalog-qualified name.
    u = sessionFrom({
        "X-Trino-Set-Session: query_max_run_time=1m",
        "X-Trino-Set-Session: a = x%2Cy+z ",
        "X-Trino-Set-Session: expr=k%3Dv=w",
        "X-Trino-Set-Session: empty=",
        "X-Trino-Set-Session: noeq",
        "X-Trino-Set-Session: hive.compression_codec=ZSTD" });
    CHECK(u.setSession.size() == 6);
    CHECK(u.setSession["query_max_run_time"] == "1m");
    CHECK(u.setSession["a"] == "x,y z");
    CHECK(u.setSession["expr"] == "k=v=w");
    CHECK(u.setSession["empty"].empty());
    CHECK(u.setSession["noeq"].empty());
    CHECK(u.setSession["hive.compression_codec"] == "ZSTD");
    CHECK(u.clearSession.empty());

    // RESET SESSION, and the later of set/clear wins.
    u = sessionFrom({
        "X-Trino-Set-Session: p=1",
        "X-Trino-Clear-Session: p",
        "X-Trino-Clear-Session: q",
        "X-Trino-Clear-Session: q",
        "X-Trino-Set-Session: q=2" });
    CHECK(u.setSession.size() == 1);
    CHECK(u.setSession["q"] == "2");
    CHECK(u.clearSession.size() == 1);
    CHECK(u.clearSession[0] == "p");

    // Unsupported state headers are recorded once each, by canonical name.
    u = sessionFrom({
        "X-Trino-Set-Role: hive=ROLE{admin}",
        "X-Trino-Set-Role: system=ALL",
        "X-Trino-Set-Path: a.b",
        "X-Trino-Set-Authorization-User: bob",
        "X-Trino-Reset-Authorization-User: true" });
    CHECK(u.unsupported.size() == 4);
    CHECK(u.unsupported[0] == "X-Trino-Set-Role");
    CHECK(u.unsupported[1] == "X-Trino-Set-Path");
    CHECK(! u.empty());

    // Transactions, in any case; the later of start/clear wins.
    u = sessionFrom({ "x-trino-started-transaction-id: 6b1c-42 " });
    CHECK(u.startedTransaction && *u.startedTransaction == "6b1c-42");
    CHECK(! u.clearTransaction);
    CHECK(u.unsupported.empty());
    CHECK(! u.empty());

    u = sessionFrom({ "X-TRINO-CLEAR-TRANSACTION-ID: true" });
    CHECK(! u.startedTransaction);
    CHECK(u.clearTransaction);
    CHECK(! u.empty());

    u = sessionFrom({ "x-trino-clear-transaction-id: true", "x-trino-started-transaction-id: t2" });
    CHECK(u.startedTransaction && *u.startedTransaction == "t2");
    CHECK(! u.clearTransaction);

    u = sessionFrom({ "x-trino-started-transaction-id: t1", "x-trino-clear-transaction-id: true" });
    CHECK(! u.startedTransaction);
    CHECK(u.clearTransaction);

    SessionUpdate badTxn;
    CHECK_THROWS(ProtocolException, applyHeader(badTxn, "x-trino-started-transaction-id:"));
    CHECK_THROWS(ProtocolException, applyHeader(badTxn, "x-trino-started-transaction-id: a\x01b"));
    CHECK_THROWS(ProtocolException, applyHeader(badTxn, std::string("x-trino-started-transaction-id: a") + '\0' + "b"));

    // The prepare headers are supported now, not "unsupported".
    u = sessionFrom({ "X-Trino-Added-Prepare: s1=SELECT+1", "X-Trino-Deallocated-Prepare: s2" });
    CHECK(u.unsupported.empty());
    CHECK(! u.empty());

    // Bad session headers.
    SessionUpdate bad;
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Set-Session: =v"));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Set-Session:"));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Clear-Session:  "));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Set-Session: p=%zz"));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Set-Session: a,b=1"));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Set-Session: a b=1"));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Clear-Session: a;b"));
}


static void
testPrepareHeaders()
{
    // The exact header Trino 484 sent for
    //   PREPARE p1 FROM SELECT ? + 1 AS r, 'q''s' AS s
    SessionUpdate u = sessionFrom({
        "X-Trino-Added-Prepare: p1=SELECT%0A++%28%3F+%2B+1%29+r%0A%2C+%27q%27%27s%27+s%0A%0A" });
    CHECK(u.addedPrepare.size() == 1);
    CHECK(u.addedPrepare["p1"] == "SELECT\n  (? + 1) r\n, 'q''s' s\n\n");
    CHECK(u.deallocatedPrepare.empty());
    CHECK(u.unsupported.empty());

    // Comma-joined and repeated headers, encoded names, case kept, a ','
    // and '=' inside the SQL, padding, and an empty entry.
    u = sessionFrom({
        "x-trino-added-prepare: a=SELECT+1 , MyStmt=SELECT+%27x%2Cy%3Dz%27,",
        "X-Trino-Added-Prepare: we%2Cird%3Dname=SELECT+2" });
    CHECK(u.addedPrepare.size() == 3);
    CHECK(u.addedPrepare["a"] == "SELECT 1");
    CHECK(u.addedPrepare["MyStmt"] == "SELECT 'x,y=z'");
    CHECK(u.addedPrepare["we,ird=name"] == "SELECT 2");

    // DEALLOCATE PREPARE, comma-joined, recorded once each.
    u = sessionFrom({ "X-Trino-Deallocated-Prepare: p1, p%2C2", "X-Trino-Deallocated-Prepare: p1" });
    CHECK(u.addedPrepare.empty());
    CHECK(( u.deallocatedPrepare == std::vector<std::string>{ "p,2", "p1" } ));
    CHECK(! u.empty());

    // The later of add/deallocate for one name wins.
    u = sessionFrom({
        "X-Trino-Added-Prepare: p=SELECT+1",
        "X-Trino-Deallocated-Prepare: p",
        "X-Trino-Deallocated-Prepare: q",
        "X-Trino-Added-Prepare: q=SELECT+2" });
    CHECK(u.addedPrepare.size() == 1);
    CHECK(u.addedPrepare["q"] == "SELECT 2");
    CHECK(( u.deallocatedPrepare == std::vector<std::string>{ "p" } ));

    // An empty header changes nothing.
    u = sessionFrom({ "X-Trino-Added-Prepare:  ", "X-Trino-Deallocated-Prepare:" });
    CHECK(u.empty());

    // Malformed.
    SessionUpdate bad;
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Added-Prepare: p1"));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Added-Prepare: =SELECT+1"));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Added-Prepare: p=SELECT%G1"));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Added-Prepare: p%=SELECT+1"));
    CHECK_THROWS(ProtocolException, applyHeader(bad, "X-Trino-Deallocated-Prepare: p%4"));
}


static void
testPreparedStatementHeader()
{
    using trino::detail::preparedStatementHeader;

    CHECK(preparedStatementHeader({}).empty());
    CHECK(preparedStatementHeader({ { "p1", "SELECT ? + 1" } }) == "p1=SELECT%20%3F%20%2B%201");

    // Sorted by name (std::map), comma-joined; nothing can break the header.
    const std::string h = preparedStatementHeader({
        { "b", "SELECT 'x,y=z'\r\nX-Evil: 1" },
        { "A,=", "SELECT 2" } });
    CHECK(h == "A%2C%3D=SELECT%202,b=SELECT%20%27x%2Cy%3Dz%27%0D%0AX-Evil%3A%201");

    // Round trip through the response-header parser.
    SessionUpdate u = sessionFrom({ "X-Trino-Added-Prepare: " + h });
    CHECK(u.addedPrepare.size() == 2);
    CHECK(u.addedPrepare["A,="] == "SELECT 2");
    CHECK(u.addedPrepare["b"] == "SELECT 'x,y=z'\r\nX-Evil: 1");
}


static void
testSessionNames()
{
    CHECK(isValidSessionName("query_max_run_time"));
    CHECK(isValidSessionName("hive.compression_codec"));
    CHECK(isValidSessionName("A1"));
    CHECK(! isValidSessionName(""));
    CHECK(! isValidSessionName("a b"));
    CHECK(! isValidSessionName("a=b"));
    CHECK(! isValidSessionName("a,b"));
    CHECK(! isValidSessionName("a\r\nX-Evil: 1"));
    CHECK(! isValidSessionName("caf\xC3\xA9"));
}


static void
testStripSemicolon()
{
    CHECK(stripTrailingSemicolon("SELECT 1") == "SELECT 1");
    CHECK(stripTrailingSemicolon("SELECT 1;") == "SELECT 1");
    CHECK(stripTrailingSemicolon("SELECT 1 ;\n") == "SELECT 1");
    CHECK(stripTrailingSemicolon("SELECT 1\n\t ") == "SELECT 1");
    CHECK(stripTrailingSemicolon("SELECT 1;;") == "SELECT 1;");     // only one is removed
    CHECK(stripTrailingSemicolon("SELECT ';'") == "SELECT ';'");
    CHECK(stripTrailingSemicolon("  SELECT 1;") == "  SELECT 1");   // leading text untouched
    CHECK(stripTrailingSemicolon(";").empty());
    CHECK(stripTrailingSemicolon("  ; ").empty());
    CHECK(stripTrailingSemicolon("").empty());
    CHECK(stripTrailingSemicolon(" \n").empty());
}


static void
testUrlCoding()
{
    CHECK(urlEncode("").empty());
    CHECK(urlEncode("AZaz09-_.*") == "AZaz09-_.*");
    CHECK(urlEncode("a b,c=d+e%f") == "a%20b%2Cc%3Dd%2Be%25f");
    CHECK(urlEncode("caf\xC3\xA9") == "caf%C3%A9");
    CHECK(urlEncode("\r\n") == "%0D%0A");     // can't break out of the header

    CHECK(urlDecode("").empty());
    CHECK(urlDecode("a+b%20c") == "a b c");
    CHECK(urlDecode("%2c%2C") == ",,");
    CHECK(urlDecode("caf%C3%A9") == "caf\xC3\xA9");

    const std::string tricky = "x = 'a,b' + 100% \xE2\x82\xAC\t/?&#";
    CHECK(urlDecode(urlEncode(tricky)) == tricky);

    CHECK_THROWS(ProtocolException, urlDecode("%"));
    CHECK_THROWS(ProtocolException, urlDecode("abc%4"));
    CHECK_THROWS(ProtocolException, urlDecode("%G1"));
    CHECK_THROWS(ProtocolException, urlDecode("%1G"));
}


// Overload set: what may and may not become a Param.
static_assert(std::is_constructible_v<Param, int8_t>);
static_assert(std::is_constructible_v<Param, uint8_t>);
static_assert(std::is_constructible_v<Param, char *>);
static_assert(std::is_constructible_v<Param, std::optional<std::string>>);
static_assert(! std::is_constructible_v<Param, char>);            // not a number
static_assert(! std::is_constructible_v<Param, const int *>);     // not a bool
static_assert(! std::is_constructible_v<Param, const void *>);
static_assert(! std::is_constructible_v<Param, long double>);     // ambiguous


// Overload set of Client::query / execute (design §5.5): which call shapes
// compile against the real Client. SFINAE turns an ambiguous or invalid
// call into `false`. Which overload is chosen is checked by the
// integration test.
using trino::Client;

#define CALL_COMPILES(Name, call)                                             \
    template <typename C, typename = void>                                    \
    struct Name : std::false_type {};                                         \
    template <typename C>                                                     \
    struct Name<C, std::void_t<decltype(std::declval<C &>().call)>>           \
        : std::true_type {}

namespace overloads {

using Row_     = trino::Row;
using Columns_ = std::vector<Column>;
inline auto handler = [] ( const Columns_ &, const Row_ & ) { return true; };
inline std::string           str;
inline Params                params;
inline std::optional<int>    maybe;

CALL_COMPILES(Mixed,          query("", { 42, "x", str }));
CALL_COMPILES(NullOnly,       query("", { nullptr }));
CALL_COMPILES(NulloptOnly,    query("", { std::nullopt }));
CALL_COMPILES(IntOnly,        query("", { 42 }));
CALL_COMPILES(StrOnly,        query("", { str }));
CALL_COMPILES(OptOnly,        query("", { maybe }));
CALL_COMPILES(Empty,          query("", {}));
CALL_COMPILES(Handler,        query("", handler));
CALL_COMPILES(Vec,            query("", params));
CALL_COMPILES(VecHandler,     query("", params, handler));
CALL_COMPILES(ListHandler,    query("", { nullptr, 1 }, handler));
CALL_COMPILES(ExecList,       execute("", { 1, nullptr, 1.5 }));
CALL_COMPILES(ExecNull,       execute("", { nullptr }));
CALL_COMPILES(ExecEmpty,      execute("", {}));
CALL_COMPILES(ExecVec,        execute("", params));
CALL_COMPILES(CharParam,      query("", { 'c' }));
CALL_COMPILES(PtrParam,       query("", { static_cast<const int *>(nullptr) }));
CALL_COMPILES(ExecHandler,    execute("", params, handler));
CALL_COMPILES(SelLiteral,     selectAll("hive.web.t"));
CALL_COMPILES(SelString,      selectAll(str, 10));
CALL_COMPILES(SelTwo,         selectAll({ "web", "t" }));
CALL_COMPILES(SelThree,       selectAll({ "hive", "web", str }, 10));
CALL_COMPILES(SelOne,         selectAll({ "t" }));
CALL_COMPILES(SelVec,         selectAll(std::vector<std::string>{ "t" }, std::nullopt));

static_assert(Mixed<Client>::value);
static_assert(NullOnly<Client>::value);
static_assert(NulloptOnly<Client>::value);
static_assert(IntOnly<Client>::value);
static_assert(StrOnly<Client>::value);
static_assert(OptOnly<Client>::value);
static_assert(Empty<Client>::value);
static_assert(Handler<Client>::value);
static_assert(Vec<Client>::value);
static_assert(VecHandler<Client>::value);
static_assert(ListHandler<Client>::value);
static_assert(ExecList<Client>::value);
static_assert(ExecNull<Client>::value);
static_assert(ExecEmpty<Client>::value);
static_assert(ExecVec<Client>::value);
static_assert(! CharParam<Client>::value);      // a char is not a number
static_assert(! PtrParam<Client>::value);       // a pointer is not a bool
static_assert(! ExecHandler<Client>::value);    // execute() has no row handler
static_assert(SelLiteral<Client>::value);
static_assert(SelString<Client>::value);
static_assert(SelTwo<Client>::value);           // not the std::string iterator-pair ctor
static_assert(SelThree<Client>::value);
static_assert(SelOne<Client>::value);
static_assert(SelVec<Client>::value);

static_assert(std::is_same_v<decltype(std::declval<Client &>().execute("", { 1 })),
                             trino::ExecuteResult>);

} // namespace overloads


static void
testParamScalars()
{
    std::optional<int>  noInt;
    const char        * nullStr = nullptr;

    CHECK(Param(nullptr).literal() == "NULL");
    CHECK(Param(std::nullopt).literal() == "NULL");
    CHECK(Param(noInt).literal() == "NULL");
    CHECK(Param(nullStr).literal() == "NULL");
    CHECK(Param(std::optional<int>(7)).literal() == "7");
    CHECK(Param(std::optional<std::string>("o'k")).literal() == "'o''k'");

    CHECK(Param(true).literal() == "true");
    CHECK(Param(false).literal() == "false");

    CHECK(Param(0).literal() == "0");
    CHECK(Param(-1).literal() == "-1");
    CHECK(Param(static_cast<int8_t>(-5)).literal() == "-5");
    CHECK(Param(static_cast<uint8_t>(200)).literal() == "200");
    CHECK(Param(static_cast<short>(-300)).literal() == "-300");
    CHECK(Param(3000000000u).literal() == "3000000000");
    CHECK(Param(std::numeric_limits<int64_t>::min()).literal() == "-9223372036854775808");
    CHECK(Param(std::numeric_limits<int64_t>::max()).literal() == "9223372036854775807");
    CHECK(Param(static_cast<uint64_t>(std::numeric_limits<int64_t>::max())).literal()
          == "9223372036854775807");
    CHECK_THROWS(std::out_of_range,
                 Param(static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 1));
    CHECK_THROWS(std::out_of_range, Param(std::numeric_limits<uint64_t>::max()));

    const double inf = std::numeric_limits<double>::infinity();
    CHECK(Param(1.5).literal() == "DOUBLE '1.5'");
    CHECK(Param(0.1).literal() == "DOUBLE '0.1'");
    CHECK(Param(1e20).literal() == "DOUBLE '1e+20'");
    CHECK(Param(-0.0).literal() == "DOUBLE '-0'");
    CHECK(Param(std::numeric_limits<double>::denorm_min()).literal() == "DOUBLE '5e-324'");
    CHECK(Param(std::numeric_limits<double>::max()).literal()
          == "DOUBLE '1.7976931348623157e+308'");
    CHECK(Param(std::nan("")).literal() == "DOUBLE 'NaN'");
    CHECK(Param(inf).literal() == "DOUBLE 'Infinity'");
    CHECK(Param(-inf).literal() == "DOUBLE '-Infinity'");

    CHECK(Param(1.5f).literal() == "REAL '1.5'");
    CHECK(Param(0.1f).literal() == "REAL '0.1'");
    CHECK(Param(std::numeric_limits<float>::quiet_NaN()).literal() == "REAL 'NaN'");
    CHECK(Param(-std::numeric_limits<float>::infinity()).literal() == "REAL '-Infinity'");
}


static void
testParamStrings()
{
    CHECK(Param("").literal() == "''");
    CHECK(Param("it's").literal() == "'it''s'");
    CHECK(Param("''").literal() == "''''''");
    CHECK(Param("'; DROP TABLE t; --").literal() == "'''; DROP TABLE t; --'");
    CHECK(Param(std::string("a\\b\nc")).literal() == "'a\\b\nc'");     // no escapes
    CHECK(Param(std::string("a\0b", 3)).literal() == std::string("'a\0b'", 5));
    CHECK(Param(std::string_view("x'y")).literal() == "'x''y'");

    char buf[] = "mutable";
    CHECK(Param(buf).literal() == "'mutable'");

    // Valid UTF-8: 2-, 3- and 4-byte sequences, and the range limits.
    CHECK(Param("h\xC3\xA9 \xE2\x98\x83 \xF0\x9F\x98\x80").literal()
          == "'h\xC3\xA9 \xE2\x98\x83 \xF0\x9F\x98\x80'");
    CHECK(Param("\xED\x9F\xBF").literal() == "'\xED\x9F\xBF'");            // U+D7FF
    CHECK(Param("\xEE\x80\x80").literal() == "'\xEE\x80\x80'");            // U+E000
    CHECK(Param("\xF4\x8F\xBF\xBF").literal() == "'\xF4\x8F\xBF\xBF'");    // U+10FFFF

    // Invalid UTF-8.
    CHECK_THROWS(std::invalid_argument, Param("\x80"));                  // lone continuation
    CHECK_THROWS(std::invalid_argument, Param("a\xC3"));                 // truncated
    CHECK_THROWS(std::invalid_argument, Param("\xE2\x98"));              // truncated
    CHECK_THROWS(std::invalid_argument, Param("\xC3\x41"));              // bad continuation
    CHECK_THROWS(std::invalid_argument, Param("\xC0\xAF"));              // overlong '/'
    CHECK_THROWS(std::invalid_argument, Param("\xE0\x80\xAF"));          // overlong
    CHECK_THROWS(std::invalid_argument, Param("\xF0\x80\x80\xAF"));      // overlong
    CHECK_THROWS(std::invalid_argument, Param("\xED\xA0\x80"));          // surrogate
    CHECK_THROWS(std::invalid_argument, Param("\xF4\x90\x80\x80"));      // above U+10FFFF
    CHECK_THROWS(std::invalid_argument, Param("\xFF"));
    CHECK_THROWS(std::invalid_argument, Param(std::string("ok\xFE")));
    CHECK_THROWS(std::invalid_argument, Param(std::string_view("\xC1\xBF")));
}


static void
testParamFactories()
{
    CHECK(Param::decimal("-12.34").literal() == "DECIMAL '-12.34'");
    CHECK(Param::date("2026-01-02").literal() == "DATE '2026-01-02'");
    CHECK(Param::time("01:02:03.5").literal() == "TIME '01:02:03.5'");
    CHECK(Param::timestamp("2026-01-02 03:04:05.123 UTC").literal()
          == "TIMESTAMP '2026-01-02 03:04:05.123 UTC'");
    CHECK(Param::decimal("1'2").literal() == "DECIMAL '1''2'");     // Trino rejects it, safely
    CHECK_THROWS(std::invalid_argument, Param::date("\xC3"));

    CHECK(Param::varbinary("").literal() == "X''");
    CHECK(Param::varbinary(std::string_view("\x00\xFF\x1a'", 4)).literal() == "X'00FF1A27'");

    CHECK(Param::typed("uuid", "12151fd2-7586-11e9-8f9e-2a86e4085a59").literal()
          == "UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59'");
    CHECK(Param::typed("IpAddress", "10.0.0.1").literal() == "IPADDRESS '10.0.0.1'");
    CHECK(Param::typed("t_2", "a'b").literal() == "T_2 'a''b'");

    for ( const char * bad : { "", "1abc", "_x", "double precision", "varchar(3)",
                               "a;", "a--", "a/*", "a'", "a\"", "x\n", "caf\xC3\xA9" } )
    {
        CHECK_THROWS(std::invalid_argument, Param::typed(bad, "v"));
    }
    CHECK_THROWS(std::invalid_argument, Param::typed(std::string_view("a\0b", 3), "v"));
    CHECK_THROWS(std::invalid_argument, Param::typed("json", "\xFF"));

    // sqlLiteral() and a braced Params list.
    CHECK(sqlLiteral(Param("x")) == "'x'");
    CHECK(sqlLiteral(42) == "42");

    std::string s = "s";
    Params ps = { 42, "a", s, nullptr, std::nullopt, 1.5, true, Param::date("2026-01-02") };
    std::vector<std::string> lits;
    for ( const auto & p : ps )
        lits.push_back(p.literal());
    CHECK(( lits == std::vector<std::string>{ "42", "'a'", "'s'", "NULL", "NULL",
                                              "DOUBLE '1.5'", "true", "DATE '2026-01-02'" } ));
}


static void
testQuoteIdentifier()
{
    CHECK(quoteIdentifier("t") == "\"t\"");
    CHECK(quoteIdentifier("we\"ird col") == "\"we\"\"ird col\"");
    CHECK(quoteIdentifier("a.b") == "\"a.b\"");                   // one name, not two
    CHECK(quoteIdentifier("\"") == "\"\"\"\"");
    CHECK(quoteIdentifier("MixedCase") == "\"MixedCase\"");
    CHECK_THROWS(std::invalid_argument, quoteIdentifier(""));
    CHECK_THROWS(std::invalid_argument, quoteIdentifier(std::string("a\0b", 3)));

    std::string table = "orders";
    CHECK(quoteIdentifier({ "hive", "web", table }) == "\"hive\".\"web\".\"orders\"");
    CHECK(quoteIdentifier({ "web", "t" }) == "\"web\".\"t\"");
    CHECK(quoteIdentifier({ "t" }) == "\"t\"");
    CHECK(quoteIdentifier(std::vector<std::string>{ "a\"b", "c.d" }) == "\"a\"\"b\".\"c.d\"");
    CHECK_THROWS(std::invalid_argument, quoteIdentifier(std::vector<std::string>{}));
    CHECK_THROWS(std::invalid_argument, quoteIdentifier({ "hive", "" }));
}


static void
testWrapExecuteImmediate()
{
    CHECK(wrapExecuteImmediate("SELECT ? AS a, ? AS b", { 1, "x" })
          == "EXECUTE IMMEDIATE 'SELECT ? AS a, ? AS b'\nUSING 1, 'x'");
    CHECK(wrapExecuteImmediate("SELECT 'a''b', ?", { "it's" })
          == "EXECUTE IMMEDIATE 'SELECT ''a''''b'', ?'\nUSING 'it''s'");
    CHECK(wrapExecuteImmediate("SELECT ?;  \n", { nullptr })
          == "EXECUTE IMMEDIATE 'SELECT ?'\nUSING NULL");
    CHECK(wrapExecuteImmediate("SELECT 1,\n ?", { Param::date("2026-01-02") })
          == "EXECUTE IMMEDIATE 'SELECT 1,\n ?'\nUSING DATE '2026-01-02'");
    CHECK(wrapExecuteImmediate("SELECT 1", {}) == "EXECUTE IMMEDIATE 'SELECT 1'");
    CHECK(wrapExecuteImmediate("", {}) == "EXECUTE IMMEDIATE ''");

    // A value is never inside the quoted statement, so it isn't escaped twice.
    CHECK(wrapExecuteImmediate("SELECT ?", { "'" }) == "EXECUTE IMMEDIATE 'SELECT ?'\nUSING ''''");
}


static void
testMapImmediateLocation()
{
    using Pos = std::optional<std::pair<int, int>>;
    auto at   = [] ( int l, int c ) { return Pos(std::make_pair(l, c)); };

    // Positions observed on Trino 484 (design-prepared-statements.md §3):
    // statement, reported for the wrapped text, plain position.
    CHECK(mapImmediateLocation("SELECT 'a''b', 'c' FROMM x", 1, 45) == at(1, 26));
    CHECK(mapImmediateLocation("SELECT 1,\n 'q', 'r' FROMM x", 2, 36) == at(2, 17));
    CHECK(mapImmediateLocation("SELECT 1\n\n   FROMM x", 3, 29) == at(3, 10));
    CHECK(mapImmediateLocation("SELECT 'h\xC3\xA9\xE2\x98\x83', 'x' FROMM y", 1, 44) == at(1, 25));
    CHECK(mapImmediateLocation("SELECT '\xF0\x9F\x98\x80', 'x' FROMM y", 1, 42) == at(1, 23));
    CHECK(mapImmediateLocation("SELECT * FROM nosuch_t WHERE 'it''s' = ?", 1, 34) == at(1, 15));
    CHECK(mapImmediateLocation("SELECT ?, ?", 1, 20) == at(1, 1));      // wrong parameter count
    CHECK(mapImmediateLocation("SELECT 1,\n ? FROMM x", 2, 29) == at(2, 10));

    // The USING line (an error in a parameter literal) has no position in sql.
    CHECK(mapImmediateLocation("SELECT 1,\n ?", 3, 7) == std::nullopt);
    CHECK(mapImmediateLocation("SELECT ?", 2, 7) == std::nullopt);
    CHECK(mapImmediateLocation("SELECT ?\n;\n", 2, 1) == std::nullopt);   // ';' line is stripped

    // Out of range or not reported.
    CHECK(mapImmediateLocation("SELECT ?", 1, 19) == std::nullopt);
    CHECK(mapImmediateLocation("SELECT ?", 0, 25) == std::nullopt);
    CHECK(mapImmediateLocation("SELECT ?", -1, -1) == std::nullopt);
}


static void
testRemapImmediateError()
{
    // Statement error: position and message prefix both mapped.
    const std::string sql1 = "SELECT 1,\n ? FROMM x";
    QueryException    e1("line 2:29: mismatched input 'FROMM'. Expecting: <EOF>",
                         "q1", "SYNTAX_ERROR", 1, "USER_ERROR", 2, 29);
    QueryException    m1 = remapImmediateError(e1, sql1);
    CHECK(m1.line() == 2);
    CHECK(m1.column() == 10);
    CHECK(m1.message() == "line 2:10: mismatched input 'FROMM'. Expecting: <EOF>");
    CHECK(m1.queryId() == "q1");
    CHECK(m1.errorName() == "SYNTAX_ERROR");
    CHECK(m1.errorCode() == 1);
    CHECK(m1.errorType() == "USER_ERROR");
    CHECK(std::string(m1.what()).find("line 2:10") != std::string::npos);
    CHECK(std::string(m1.what()).find("2:29") == std::string::npos);

    // Parameter literal error (USING line): no position, message kept.
    QueryException e2("line 3:7: '2026-13-45' is not a valid DATE literal",
                      "q2", "INVALID_LITERAL", 2, "USER_ERROR", 3, 7);
    QueryException m2 = remapImmediateError(e2, "SELECT 1,\n ?");
    CHECK(m2.line() == -1);
    CHECK(m2.column() == -1);
    CHECK(m2.message() == e2.message());
    CHECK(m2.errorName() == "INVALID_LITERAL");

    // No prefix in the message: only the position changes.
    QueryException e3("Incorrect number of parameters: expected 2 but found 1",
                      "q3", "INVALID_PARAMETER_USAGE", 3, "USER_ERROR", 1, 20);
    QueryException m3 = remapImmediateError(e3, "SELECT ?, ?");
    CHECK(m3.line() == 1);
    CHECK(m3.column() == 1);
    CHECK(m3.message() == e3.message());

    // A prefix that doesn't match the reported position is left alone.
    QueryException e4("line 1:5: something", "q4", "X", 4, "USER_ERROR", 1, 25);
    QueryException m4 = remapImmediateError(e4, "SELECT 1");
    CHECK(m4.column() == 6);
    CHECK(m4.message() == "line 1:5: something");

    // No position at all.
    QueryException e5("line 1:20: x", "q5", "X", 5, "USER_ERROR");
    QueryException m5 = remapImmediateError(e5, "SELECT 1");
    CHECK(m5.line() == -1);
    CHECK(m5.message() == "line 1:20: x");
}


// ── INSERT builder (design-bulk-insert.md §5.3) ──────────────────────────

static void
testUtf16Length()
{
    CHECK(utf16Length("") == 0);
    CHECK(utf16Length("abc") == 3);
    CHECK(utf16Length("\xC3\xA9") == 1);                     // é, 2 bytes
    CHECK(utf16Length("\xE2\x98\x83") == 1);                 // ☃, 3 bytes
    CHECK(utf16Length("\xF0\x9F\x98\x80") == 2);             // 😀, a surrogate pair
    CHECK(utf16Length("a\xF0\x9F\x98\x80\xC3\xA9\n") == 5);
    CHECK(utf16Length(std::string("a\0b", 3)) == 3);
}


static void
testInsertHeader()
{
    CHECK(insertHeader({ "t" }, {}) == "INSERT INTO \"t\" VALUES");
    CHECK(insertHeader({ "s", "t" }, { "id" }) == "INSERT INTO \"s\".\"t\" (\"id\") VALUES");
    CHECK(insertHeader({ "c", "s", "T" }, { "id", "we\"ird" })
          == "INSERT INTO \"c\".\"s\".\"T\" (\"id\", \"we\"\"ird\") VALUES");
    CHECK(insertHeader({ "a.b" }, { "x y" }) == "INSERT INTO \"a.b\" (\"x y\") VALUES");

    CHECK_THROWS(std::invalid_argument, insertHeader({}, { "id" }));
    CHECK_THROWS(std::invalid_argument, insertHeader({ "c", "" }, {}));
    CHECK_THROWS(std::invalid_argument, insertHeader({ "t" }, { "id", "" }));
    CHECK_THROWS(std::invalid_argument, insertHeader({ "t" }, { std::string("a\0b", 3) }));
}


static void
testInsertBuilderSql()
{
    const std::string header = insertHeader({ "t" }, { "id", "name" });
    InsertBuilder     b(header, 10, 1000);

    CHECK(b.empty());
    CHECK(b.rows() == 0);
    CHECK(b.sql() == header);
    CHECK(b.units() == header.size());

    CHECK(b.add({ 1, "a" }));
    CHECK(b.add({ 2, "it's" }));
    CHECK(b.add({ nullptr, Param::date("2026-01-02") }));
    CHECK(! b.empty());
    CHECK(b.rows() == 3);
    CHECK(b.sql() == "INSERT INTO \"t\" (\"id\", \"name\") VALUES\n"
                     "(1, 'a'),\n"
                     "(2, 'it''s'),\n"
                     "(NULL, DATE '2026-01-02')");
    CHECK(b.units() == b.sql().size());

    CHECK_THROWS(std::invalid_argument, b.add(Params{}));
    CHECK(b.rows() == 3);

    // clear() starts over with the same header.
    b.clear();
    CHECK(b.empty());
    CHECK(b.sql() == header);
    CHECK(b.units() == header.size());
    CHECK(b.rowForLine(2) == std::nullopt);
    CHECK(b.add({ 3, "c" }));
    CHECK(b.sql() == header + "\n(3, 'c')");
    CHECK(b.rowForLine(2) == std::optional<size_t>(0));

    // Constructor limits.
    CHECK_THROWS(std::invalid_argument, InsertBuilder(header, 0, 1000));
    CHECK_THROWS(std::invalid_argument, InsertBuilder(header, 1, header.size() - 1));

    InsertBuilder tight(header, 1, header.size());                // header only: no row fits
    CHECK_THROWS(std::length_error, tight.add({ 1, "a" }));
    CHECK(tight.empty());
    CHECK(tight.sql() == header);
}


static void
testInsertBuilderLimits()
{
    const std::string header = insertHeader({ "t" }, {});        // 22 units
    CHECK(header.size() == 22);

    // maxRows.
    InsertBuilder r(header, 2, 1000);
    CHECK(r.add({ 1 }));
    CHECK(r.add({ 2 }));
    std::string full = r.sql();
    CHECK(! r.add({ 3 }));
    CHECK(r.rows() == 2);
    CHECK(r.sql() == full);                                       // a refused row leaves no trace
    r.clear();
    CHECK(r.add({ 3 }));
    CHECK(r.sql() == header + "\n(3)");

    // maxChars, exactly: "\n(1)" is 4 units, ",\n(2)" is 5.
    InsertBuilder exact(header, 100, 22 + 4 + 5);
    CHECK(exact.add({ 1 }));
    CHECK(exact.add({ 2 }));
    CHECK(exact.units() == 31);
    CHECK(! exact.add({ 3 }));

    InsertBuilder under(header, 100, 22 + 4 + 5 - 1);
    CHECK(under.add({ 1 }));
    CHECK(! under.add({ 2 }));
    CHECK(under.rows() == 1);

    // Emoji count 2: "\n('😀')" is 7 units (9 bytes), ",\n('😀')" is 8.
    const Params emoji = { "\xF0\x9F\x98\x80" };

    InsertBuilder e1(header, 100, 22 + 7);
    CHECK(e1.add(emoji));
    CHECK(e1.units() == 29);
    CHECK(e1.sql().size() == 31);
    CHECK(! e1.add(emoji));

    InsertBuilder e2(header, 100, 22 + 7 + 8);
    CHECK(e2.add(emoji));
    CHECK(e2.add(emoji));
    CHECK(e2.units() == 37);
    CHECK(! e2.add({ 1 }));                                       // ",\n(1)" needs 5 more

    InsertBuilder e3(header, 100, 22 + 7 - 1);                    // one unit short
    CHECK_THROWS(std::length_error, e3.add(emoji));
    CHECK(e3.empty());

    // A row too large for any statement throws at once, even with rows
    // queued; one that only doesn't fit after them is refused.
    InsertBuilder big(header, 100, 40);
    CHECK(big.add({ 1 }));
    CHECK(! big.add({ std::string(12, 'x') }));                   // ",\n('x..x')" = 18; 26 + 18 > 40
    CHECK_THROWS(std::length_error, big.add({ std::string(20, 'x') }));   // 22 + 25 > 40
    CHECK(big.rows() == 1);
    big.clear();
    CHECK(big.add({ std::string(12, 'x') }));                     // 22 + 17 <= 40

    // A full statement (maxRows) still reports an oversized row.
    InsertBuilder one(header, 1, 40);
    CHECK(one.add({ 1 }));
    CHECK_THROWS(std::length_error, one.add({ std::string(20, 'x') }));
}


static void
testInsertBuilderLines()
{
    using Row = std::optional<size_t>;

    // One header line; rows on lines 2, 3, 4.
    InsertBuilder b(insertHeader({ "t" }, {}), 100, 1000);
    CHECK(b.rowForLine(2) == std::nullopt);                       // no rows yet
    CHECK(b.add({ 1 }));
    CHECK(b.add({ 2 }));
    CHECK(b.add({ 3 }));
    CHECK(b.rowForLine(1) == std::nullopt);                       // header (TYPE_MISMATCH at 1:54)
    CHECK(b.rowForLine(2) == Row(0));
    CHECK(b.rowForLine(3) == Row(1));
    CHECK(b.rowForLine(4) == Row(2));
    CHECK(b.rowForLine(5) == std::nullopt);
    CHECK(b.rowForLine(0) == std::nullopt);
    CHECK(b.rowForLine(-1) == std::nullopt);

    // Newlines inside literals: row 0 spans lines 2-3, row 1 is line 4,
    // row 2 spans 5-7, row 3 is line 8 (the §3 probe: line 6 after a
    // string with two newlines).
    InsertBuilder m(insertHeader({ "t" }, {}), 100, 1000);
    CHECK(m.add({ "a\nb" }));
    CHECK(m.add({ "x" }));
    CHECK(m.add({ "c\n\nd" }));
    CHECK(m.add({ "y" }));
    CHECK(m.rowForLine(2) == Row(0));
    CHECK(m.rowForLine(3) == Row(0));
    CHECK(m.rowForLine(4) == Row(1));
    CHECK(m.rowForLine(5) == Row(2));
    CHECK(m.rowForLine(7) == Row(2));
    CHECK(m.rowForLine(8) == Row(3));
    CHECK(m.rowForLine(9) == std::nullopt);

    // A newline inside a quoted column name makes the header two lines.
    InsertBuilder h(insertHeader({ "t" }, { "a\nb" }), 100, 1000);
    CHECK(h.add({ 1 }));
    CHECK(h.add({ 2 }));
    CHECK(h.rowForLine(2) == std::nullopt);
    CHECK(h.rowForLine(3) == Row(0));
    CHECK(h.rowForLine(4) == Row(1));
}


// ── Client::insert (design-bulk-insert.md §5.1-5.5) ───────────────────────

/** Run `f`, which must throw InsertException; returns it, or nullopt (a
  * failed check) if it threw something else or nothing.
 **/
static std::optional<InsertException>
catchInsert ( const std::function<void ( )> & f )
{
    ++g_checks;
    try {
        f();
    }
    catch ( const InsertException & ex ) {
        return ex;
    }
    catch ( const std::exception & ex ) {
        std::cerr << "expected InsertException, got: " << ex.what() << "\n";
    }
    ++g_failures;
    std::cerr << "expected InsertException\n";
    return std::nullopt;
}


static bool
contains ( const std::string & s, const std::string & part )
{
    return s.find(part) != std::string::npos;
}


static void
testInsertException()
{
    QueryException qe("line 4:5: '2026-13-45' is not a valid DATE literal",
                      "q1", "INVALID_LITERAL", 2, "USER_ERROR", 4, 5);
    InsertResult   committed{ 20000, 2, { "a", "b" } };

    InsertException e1("INVALID_LITERAL: " + qe.message(), committed, 20000, 10000, 20002, false, qe);
    CHECK(std::string(e1.what())
          == "insert failed at rows 20000-29999 (20000 rows committed): INVALID_LITERAL: "
             "line 4:5: '2026-13-45' is not a valid DATE literal (row 20002)");
    CHECK(e1.rowsInserted() == 20000);
    CHECK(e1.result().statements == 2);
    CHECK(e1.result().queryIds.size() == 2);
    CHECK(e1.failedRow() == 20000);
    CHECK(e1.failedCount() == 10000);
    CHECK(e1.row() == 20002);
    CHECK(! e1.outcomeUnknown());
    CHECK(e1.queryError().has_value());
    CHECK(e1.queryError()->errorName() == "INVALID_LITERAL");
    CHECK(e1.queryError()->line() == 4);

    const trino::TrinoException & base = e1;
    CHECK(contains(base.what(), "20000 rows committed"));

    InsertException e2("libcurl error: x", InsertResult{}, 0, 5, -1, true);
    CHECK(std::string(e2.what())
          == "insert failed at rows 0-4 (0 rows committed; the failed statement may "
             "have committed too): libcurl error: x");
    CHECK(e2.outcomeUnknown());
    CHECK(! e2.queryError());
    CHECK(e2.row() == -1);

    // A problem found before sending, and a one-row statement.
    InsertException e3("row has 1 values; expected 2", InsertResult{}, 7, 0, 7, false);
    CHECK(std::string(e3.what())
          == "insert failed at row 7 (0 rows committed): row has 1 values; expected 2");
    InsertException e4("X: y", InsertResult{}, 3, 1, 3, false);
    CHECK(std::string(e4.what()) == "insert failed at row 3 (0 rows committed): X: y");
}


static void
testInsertValidation()
{
    // Nothing listens on port 1: every check below must fail before a
    // request, except the last two, which show the transport failure path.
    Client c("http://127.0.0.1:1", "iceberg", "default", "trino", "", noRetry());

    const std::vector<std::string>   cols  = { "id", "name" };
    const std::vector<Params>        good  = { { 1, "a" }, { 2, "b" } };
    InsertOptions                    zero;
    InsertOptions                    tiny;
    zero.maxRows  = 0;
    tiny.maxChars = 10;

    // Vector rows: widths are checked up front.
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, cols, { { 1, "a" }, { 2 } }));
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, cols, { { 1, "a" }, { 2, "b", 3 } }));
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, {}, { { 1, "a" }, { 2 } }));
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, {}, { Params{}, Params{} }));

    // Names and options, even with no rows.
    CHECK_THROWS(std::invalid_argument, c.insert({}, cols, good));
    CHECK_THROWS(std::invalid_argument, c.insert({ "s", "" }, cols, good));
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, { "id", "" }, good));
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, cols, good, zero));
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, cols, std::vector<Params>{}, zero));
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, cols, good, tiny));

    // No rows: nothing sent.
    InsertResult none = c.insert({ "t" }, cols, std::vector<Params>{});
    CHECK(none.rows == 0);
    CHECK(none.statements == 0);
    CHECK(none.queryIds.empty());

    int calls = 0;
    none = c.insert({ "t" }, cols, [&calls] ( Params & ) { ++calls; return false; });
    CHECK(calls == 1);
    CHECK(none.rows == 0);

    // RowSource: name/option checks come before the source is called.
    calls = 0;
    auto counting = [&calls] ( Params & row ) { ++calls; row = { 1, "a" }; return calls < 3; };
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, cols, counting, zero));
    CHECK_THROWS(std::invalid_argument, c.insert({ "" }, cols, counting));
    CHECK(calls == 0);
    CHECK_THROWS(std::invalid_argument, c.insert({ "t" }, cols, trino::RowSource{}));

    // The source's row is empty on each call.
    bool alwaysEmpty = true;
    calls = 0;
    auto checking = [&] ( Params & row ) {
        alwaysEmpty = alwaysEmpty && row.empty();
        row = { 1 };
        return ++calls < 3;
    };
    (void)catchInsert([&] { c.insert({ "t" }, { "id" }, checking); });   // ends in a transport failure
    CHECK(alwaysEmpty);
    CHECK(calls == 3);

    // RowSource: a wrong width is found when the row arrives; nothing queued is sent.
    calls = 0;
    auto ragged = [&calls] ( Params & row ) {
        row = calls == 0 ? Params{ 1, "a" } : Params{ 2 };
        return ++calls <= 2;
    };
    if ( auto ex = catchInsert([&] { c.insert({ "t" }, cols, ragged); }) )
    {
        CHECK(ex->rowsInserted() == 0);
        CHECK(ex->failedRow() == 1);
        CHECK(ex->failedCount() == 0);
        CHECK(ex->row() == 1);
        CHECK(! ex->outcomeUnknown());
        CHECK(! ex->queryError());
        CHECK(contains(ex->what(), "row has 1 values; expected 2"));
    }

    // No column list: the first row sets the width; an empty one is an error.
    if ( auto ex = catchInsert([&] { c.insert({ "t" }, {}, [] ( Params & ) { return true; }); }) )
    {
        CHECK(ex->row() == 0);
        CHECK(contains(ex->what(), "no values"));
    }

    // A row larger than maxChars: InsertException at that row, even with a
    // row queued before it (header 28 + "\n(1)" 4 = 32 <= 40).
    InsertOptions small;
    small.maxChars = 40;
    if ( auto ex = catchInsert([&] { c.insert({ "t" }, { "a" }, { { 1 }, { std::string(100, 'x') } }, small); }) )
    {
        CHECK(ex->rowsInserted() == 0);
        CHECK(ex->row() == 1);
        CHECK(ex->failedCount() == 0);
        CHECK(! ex->outcomeUnknown());
        CHECK(contains(ex->what(), "doesn't fit"));
    }

    // Exceptions from the source pass through unchanged.
    CHECK_THROWS(std::domain_error,
                 c.insert({ "t" }, cols, [] ( Params & ) -> bool { throw std::domain_error("src"); }));

    // Transport failure: the statement was sent, so its outcome is unknown.
    if ( auto ex = catchInsert([&] { c.insert({ "t" }, cols, good); }) )
    {
        CHECK(ex->outcomeUnknown());
        CHECK(ex->rowsInserted() == 0);
        CHECK(ex->result().statements == 0);
        CHECK(ex->failedRow() == 0);
        CHECK(ex->failedCount() == 2);
        CHECK(ex->row() == -1);
        CHECK(! ex->queryError());
        CHECK(contains(ex->what(), "insert failed at rows 0-1"));
    }

    InsertOptions one;
    one.maxRows = 1;
    int batches = 0;
    one.onBatch = [&batches] ( const InsertResult & ) { ++batches; };
    if ( auto ex = catchInsert([&] { c.insert({ "t" }, cols, good, one); }) )
    {
        CHECK(ex->failedCount() == 1);
        CHECK(contains(ex->what(), "insert failed at row 0 "));
    }
    CHECK(batches == 0);
}


// ── Table maintenance (design-bulk-insert.md §5.7) ────────────────────────

static void
testTableProcedureSql()
{
    CHECK(isProcedureName("optimize"));
    CHECK(isProcedureName("OPTIMIZE_manifests"));
    CHECK(isProcedureName("_x1"));
    CHECK(! isProcedureName(""));
    CHECK(! isProcedureName("1a"));
    CHECK(! isProcedureName("a b"));
    CHECK(! isProcedureName("a;"));
    CHECK(! isProcedureName("opt-imize"));
    CHECK(! isProcedureName("\"x\""));
    CHECK(! isProcedureName("caf\xC3\xA9"));

    CHECK(tableProcedureSql({ "t" }, "optimize", {}, "")
          == "ALTER TABLE \"t\" EXECUTE optimize");
    CHECK(tableProcedureSql({ "iceberg", "default", "t" }, "optimize",
                            { { "file_size_threshold", "128MB" } }, "")
          == "ALTER TABLE \"iceberg\".\"default\".\"t\" EXECUTE optimize(file_size_threshold => '128MB')");
    CHECK(tableProcedureSql({ "t" }, "p", { { "b", 1 }, { "a", "it's" }, { "c", nullptr } }, "")
          == "ALTER TABLE \"t\" EXECUTE p(b => 1, a => 'it''s', c => NULL)");
    CHECK(tableProcedureSql({ "t" }, "rollback_to_snapshot",
                            { { "snapshot_id", int64_t(7457193584045820739) } }, "")
          == "ALTER TABLE \"t\" EXECUTE rollback_to_snapshot(snapshot_id => 7457193584045820739)");
    CHECK(tableProcedureSql({ "we\"ird" }, "optimize", {}, "")
          == "ALTER TABLE \"we\"\"ird\" EXECUTE optimize");

    // WHERE: appended as written; blank is none.
    CHECK(tableProcedureSql({ "t" }, "optimize", {}, "part = 'a'")
          == "ALTER TABLE \"t\" EXECUTE optimize WHERE part = 'a'");
    CHECK(tableProcedureSql({ "t" }, "optimize", { { "file_size_threshold", "1MB" } },
                            "part = " + sqlLiteral("x'y"))
          == "ALTER TABLE \"t\" EXECUTE optimize(file_size_threshold => '1MB') WHERE part = 'x''y'");
    CHECK(tableProcedureSql({ "t" }, "optimize", {}, " \n\t")
          == "ALTER TABLE \"t\" EXECUTE optimize");

    // A map argument.
    CHECK(tableProcedureSql({ "t" }, "add_files_from_table",
                            { { "schema_name", "s" }, { "table_name", "h" },
                              { "partition_filter", varcharMapParam({ { "p", "x" } }) } }, "")
          == "ALTER TABLE \"t\" EXECUTE add_files_from_table(schema_name => 's', table_name => 'h', "
             "partition_filter => MAP(ARRAY['p'], ARRAY['x']))");

    // Names that can't be written unquoted, and bad table names.
    CHECK_THROWS(std::invalid_argument, tableProcedureSql({ "t" }, "", {}, ""));
    CHECK_THROWS(std::invalid_argument, tableProcedureSql({ "t" }, "a b", {}, ""));
    CHECK_THROWS(std::invalid_argument, tableProcedureSql({ "t" }, "optimize;", {}, ""));
    CHECK_THROWS(std::invalid_argument, tableProcedureSql({ "t" }, "1a", {}, ""));
    CHECK_THROWS(std::invalid_argument, tableProcedureSql({ "t" }, "p", { { "", 1 } }, ""));
    CHECK_THROWS(std::invalid_argument, tableProcedureSql({ "t" }, "p", { { "a", 1 }, { "x y", 2 } }, ""));
    CHECK_THROWS(std::invalid_argument, tableProcedureSql({ "t" }, "p", { { "a=>1) --", 1 } }, ""));
    CHECK_THROWS(std::invalid_argument, tableProcedureSql({}, "optimize", {}, ""));
    CHECK_THROWS(std::invalid_argument, tableProcedureSql({ "s", "" }, "optimize", {}, ""));
}


/** isCommitStatement(): a failed COMMIT clears transactionId(). **/
static void
testIsCommitStatement()
{
    CHECK(isCommitStatement("COMMIT"));
    CHECK(isCommitStatement("commit"));
    CHECK(isCommitStatement("  Commit WORK"));
    CHECK(isCommitStatement("COMMIT;"));
    CHECK(isCommitStatement("\n\tCOMMIT\n"));
    CHECK(isCommitStatement("-- done\nCOMMIT"));
    CHECK(isCommitStatement("/* a */ /* b */COMMIT"));
    CHECK(isCommitStatement("COMMIT-- trailing"));
    CHECK(isCommitStatement("COMMIT/* x */"));

    CHECK(! isCommitStatement(""));
    CHECK(! isCommitStatement("   "));
    CHECK(! isCommitStatement("COMMITTED"));
    CHECK(! isCommitStatement("commit_log"));
    CHECK(! isCommitStatement("COMMI"));
    CHECK(! isCommitStatement("ROLLBACK"));
    CHECK(! isCommitStatement("SELECT 'COMMIT'"));
    CHECK(! isCommitStatement("-- COMMIT"));
    CHECK(! isCommitStatement("/* COMMIT */ SELECT 1"));
    CHECK(! isCommitStatement("/* unterminated COMMIT"));
    CHECK(! isCommitStatement(std::string("COMMIT") + '\0'));
}


/** queryInfoCancelled(): how a query ended, from GET /v1/query/<id>. **/
static void
testQueryInfoCancelled()
{
    std::optional<bool> s;

    s = queryInfoCancelled(R"J({ "queryId": "q", "state": "FINISHED" })J");
    CHECK(s && ! *s);

    s = queryInfoCancelled(R"J({ "queryId": "q", "state": "FAILED",
        "errorCode": { "code": 3, "name": "USER_CANCELED", "type": "USER_ERROR" } })J");
    CHECK(s && *s);

    s = queryInfoCancelled(R"J({ "queryId": "q", "state": "FAILED",
        "errorCode": { "code": 1, "name": "SYNTAX_ERROR", "type": "USER_ERROR" } })J");
    CHECK(s && ! *s);

    // A read: updateType null.
    s = queryInfoCancelled(R"J({ "state": "FAILED", "updateType": null,
        "errorCode": { "code": 3, "name": "USER_CANCELED", "type": "USER_ERROR" } })J");
    CHECK(s && *s);

    // A cancelled write may still have committed (Iceberg commits while
    // FINISHING), so it's never reported as cancelled.
    s = queryInfoCancelled(R"J({ "state": "FAILED", "updateType": "INSERT",
        "errorCode": { "code": 3, "name": "USER_CANCELED", "type": "USER_ERROR" } })J");
    CHECK(s && ! *s);
    s = queryInfoCancelled(R"J({ "state": "FAILED", "updateType": "ALTER TABLE EXECUTE",
        "errorCode": { "code": 3, "name": "USER_CANCELED", "type": "USER_ERROR" } })J");
    CHECK(s && ! *s);
    s = queryInfoCancelled(R"J({ "state": "RUNNING", "updateType": "INSERT" })J");
    CHECK(! s);
    CHECK_THROWS(ProtocolException, queryInfoCancelled(R"J({ "state": "FAILED", "updateType": 1,
        "errorCode": { "code": 3, "name": "USER_CANCELED", "type": "USER_ERROR" } })J"));

    // FAILED without an errorCode: some other failure.
    s = queryInfoCancelled(R"J({ "state": "FAILED" })J");
    CHECK(s && ! *s);

    s = queryInfoCancelled(R"J({ "queryId": "q", "state": "RUNNING" })J");
    CHECK(! s);
    s = queryInfoCancelled(R"J({ "state": "FINISHING" })J");
    CHECK(! s);

    CHECK_THROWS(ProtocolException, queryInfoCancelled(R"J({ "queryId": "q" })J"));
    CHECK_THROWS(ProtocolException, queryInfoCancelled("not json"));
    CHECK_THROWS(ProtocolException, queryInfoCancelled("[1, 2]"));
    CHECK_THROWS(ProtocolException, queryInfoCancelled(""));
}


static void
testProcedureMetrics()
{
    using K = Value::Kind;

    // The §3 optimize result.
    QueryResult r;
    r.columns = { { "metric_name", "varchar" }, { "metric_value", "bigint" } };
    r.rows    = { { Value(K::String, "rewritten_data_files_count"), Value(K::Number, "5") },
                  { Value(K::String, "removed_delete_files_count"), Value(K::Number, "0") },
                  { Value(K::String, "added_data_files_count"),     Value(K::Number, "2") } };
    auto m = procedureMetrics(r);
    CHECK(m.size() == 3);
    CHECK(m["rewritten_data_files_count"] == 5);
    CHECK(m["removed_delete_files_count"] == 0);
    CHECK(m["added_data_files_count"] == 2);

    // Large values keep their precision.
    r.rows = { { Value(K::String, "deleted_bytes"), Value(K::Number, "9007199254740993") } };
    CHECK(procedureMetrics(r).at("deleted_bytes") == 9007199254740993LL);

    // No rows (expire_snapshots): empty.
    r.rows.clear();
    CHECK(procedureMetrics(r).empty());

    // Other column order and extra columns.
    QueryResult o;
    o.columns = { { "x", "varchar" }, { "metric_value", "bigint" }, { "metric_name", "varchar" } };
    o.rows    = { { Value(K::String, "-"), Value(K::Number, "7"), Value(K::String, "n") } };
    CHECK(procedureMetrics(o).at("n") == 7);

    // NULL names or values are skipped.
    o.rows = { { Value(), Value(), Value(K::String, "a") },
               { Value(), Value(K::Number, "1"), Value() },
               { Value(), Value(K::Number, "2"), Value(K::String, "b") } };
    m = procedureMetrics(o);
    CHECK(m.size() == 1);
    CHECK(m["b"] == 2);

    // Any other result: empty.
    QueryResult other;
    other.columns = { { "rows", "bigint" } };
    other.rows    = { { Value(K::Number, "3") } };
    CHECK(procedureMetrics(other).empty());
    CHECK(procedureMetrics(QueryResult{}).empty());

    // A value that isn't an integer.
    QueryResult bad;
    bad.columns = { { "metric_name", "varchar" }, { "metric_value", "varchar" } };
    bad.rows    = { { Value(K::String, "a"), Value(K::String, "abc") } };
    CHECK_THROWS(ValueError, procedureMetrics(bad));
}


static void
testVarcharMapParam()
{
    CHECK(varcharMapParam({}).literal() == "MAP(ARRAY[], ARRAY[])");
    CHECK(varcharMapParam({ { "p", "x" } }).literal() == "MAP(ARRAY['p'], ARRAY['x'])");
    CHECK(varcharMapParam({ { "b", "2" }, { "a", "1" } }).literal()
          == "MAP(ARRAY['a', 'b'], ARRAY['1', '2'])");
    CHECK(varcharMapParam({ { "it's", "o'k" } }).literal() == "MAP(ARRAY['it''s'], ARRAY['o''k'])");
    CHECK(sqlLiteral(varcharMapParam({ { "k", "" } })) == "MAP(ARRAY['k'], ARRAY[''])");
    CHECK_THROWS(std::invalid_argument, varcharMapParam({ { "k", "\xFF" } }));
}


static void
testMaintenanceClient()
{
    namespace ice = trino::iceberg;

    // Nothing listens on port 1: these must fail before a request.
    Client c("http://127.0.0.1:1", "iceberg", "default", "trino", "", noRetry());

    CHECK_THROWS(std::invalid_argument, c.executeTableProcedure({ "t" }, "a b"));
    CHECK_THROWS(std::invalid_argument, c.executeTableProcedure({ "t" }, "p", { { "x y", 1 } }));
    CHECK_THROWS(std::invalid_argument, c.executeTableProcedure({}, "optimize"));
    CHECK_THROWS(std::invalid_argument, ice::optimize(c, { "" }));
    CHECK_THROWS(std::invalid_argument, ice::addFilesFromTable(c, { "t" }, "s", "h",
                                                               { { { "p", "\xFF" } }, std::nullopt }));

    // A valid statement is sent (and fails in transport).
    CHECK_THROWS(trino::TrinoException, ice::optimizeManifests(c, { "t" }));

    // Retention properties: the client's catalog, or the one given.
    const auto & s = c.sessionProperties();

    ice::setMinRetention(c, "0s");
    CHECK(s.size() == 2);
    CHECK(s.count("iceberg.expire_snapshots_min_retention") == 1);
    CHECK(s.at("iceberg.expire_snapshots_min_retention") == "0s");
    CHECK(s.at("iceberg.remove_orphan_files_min_retention") == "0s");

    ice::setMinRetention(c, "1h", "lake");
    CHECK(s.size() == 4);
    CHECK(s.at("lake.expire_snapshots_min_retention") == "1h");
    CHECK(s.at("lake.remove_orphan_files_min_retention") == "1h");

    ice::resetMinRetention(c);
    CHECK(s.size() == 2);
    CHECK(s.count("iceberg.expire_snapshots_min_retention") == 0);
    ice::resetMinRetention(c, "lake");
    CHECK(s.empty());

    CHECK_THROWS(std::invalid_argument, ice::setMinRetention(c, "1h", "bad catalog"));
    CHECK(s.empty());

    Client nocat("http://127.0.0.1:1", "", "", "trino", "", noRetry());
    CHECK_THROWS(std::invalid_argument, ice::setMinRetention(nocat, "1h"));
    CHECK_THROWS(std::invalid_argument, ice::resetMinRetention(nocat));
    ice::setMinRetention(nocat, "1h", "iceberg");
    CHECK(nocat.sessionProperties().size() == 2);
}


// ── Transport ─────────────────────────────────────────────────────────────────────────

static void
testRetryable()
{
    using trino::detail::Failure;
    using trino::detail::Method;
    using trino::detail::retryable;

    // GET <nextUri>: proxy and back-pressure errors, timeouts, connection errors.
    for ( long code : { 502L, 503L, 504L } )
        CHECK(retryable(Method::Get, Failure::None, code, true));
    for ( long code : { 400L, 401L, 404L, 410L, 429L, 500L, 431L } )
        CHECK(! retryable(Method::Get, Failure::None, code, true));
    CHECK(retryable(Method::Get, Failure::Timeout, 0, true));
    CHECK(retryable(Method::Get, Failure::Timeout, 0, false));
    CHECK(retryable(Method::Get, Failure::Connection, 0, true));
    CHECK(retryable(Method::Get, Failure::Connection, 0, false));
    CHECK(! retryable(Method::Get, Failure::Other, 0, false));

    // POST: only when the query can't have been created.
    CHECK(retryable(Method::Post, Failure::None, 503, true));
    CHECK(! retryable(Method::Post, Failure::None, 502, true));
    CHECK(! retryable(Method::Post, Failure::None, 504, true));
    CHECK(! retryable(Method::Post, Failure::None, 500, true));
    CHECK(retryable(Method::Post, Failure::Connection, 0, false));
    CHECK(retryable(Method::Post, Failure::Timeout, 0, false));
    CHECK(! retryable(Method::Post, Failure::Connection, 0, true));
    CHECK(! retryable(Method::Post, Failure::Timeout, 0, true));
    CHECK(! retryable(Method::Post, Failure::Other, 0, false));

    // DELETE: never.
    CHECK(! retryable(Method::Delete, Failure::None, 503, true));
    CHECK(! retryable(Method::Delete, Failure::Connection, 0, false));
    CHECK(! retryable(Method::Delete, Failure::Timeout, 0, true));
}


static void
testBackoffDelay()
{
    using trino::detail::backoffDelay;

    RetryPolicy p;      // 100 ms doubling to 2 s
    CHECK(backoffDelay(p, 0) == 100ms);
    CHECK(backoffDelay(p, 1) == 200ms);
    CHECK(backoffDelay(p, 2) == 400ms);
    CHECK(backoffDelay(p, 3) == 800ms);
    CHECK(backoffDelay(p, 4) == 1600ms);
    CHECK(backoffDelay(p, 5) == 2000ms);
    CHECK(backoffDelay(p, 6) == 2000ms);
    CHECK(backoffDelay(p, 1000000) == 2000ms);     // no overflow

    RetryPolicy flat;
    flat.initialDelay = 250ms;
    flat.maxDelay     = 250ms;
    CHECK(backoffDelay(flat, 0) == 250ms);
    CHECK(backoffDelay(flat, 9) == 250ms);

    RetryPolicy odd;
    odd.initialDelay = 300ms;
    odd.maxDelay     = 1000ms;
    CHECK(backoffDelay(odd, 1) == 600ms);
    CHECK(backoffDelay(odd, 2) == 1000ms);
}


static void
testClientOptions()
{
    using trino::detail::validateOptions;

    const ClientOptions d;
    CHECK(d.connectTimeout == 10s);
    CHECK(d.requestTimeout == 60s);
    CHECK(d.retry.initialDelay == 100ms);
    CHECK(d.retry.maxDelay == 2s);
    CHECK(d.retry.maxRetryTime == 60s);
    validateOptions(d);

    auto with = [] ( auto change ) { ClientOptions o; change(o); return o; };

    // Accepted edge values.
    validateOptions(with([] ( ClientOptions & o ) { o.connectTimeout = 0ms; }));
    validateOptions(with([] ( ClientOptions & o ) { o.requestTimeout = 0ms; }));
    validateOptions(with([] ( ClientOptions & o ) { o.requestTimeout = 2s; }));
    validateOptions(with([] ( ClientOptions & o ) { o.retry.maxRetryTime = 0ms; }));
    validateOptions(with([] ( ClientOptions & o ) { o.retry.maxDelay = o.retry.initialDelay; }));

    // Rejected.
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & o ) { o.connectTimeout = -1ms; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & o ) { o.requestTimeout = -1ms; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & o ) { o.requestTimeout = 1ms; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & o ) { o.requestTimeout = 1999ms; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & o ) { o.retry.initialDelay = 0ms; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & o ) { o.retry.maxDelay = 50ms; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & o ) { o.retry.maxRetryTime = -1ms; })));

    // Through Client: the constructor and setOptions() validate; a rejected
    // setOptions() keeps the current options.
    ClientOptions bad;
    bad.requestTimeout = 500ms;
    CHECK_THROWS(std::invalid_argument, Client("http://127.0.0.1:1", "c", "s", "u", "", bad));

    Client c("http://127.0.0.1:1", "c", "s");
    CHECK(c.options().requestTimeout == 60s);

    ClientOptions mine;
    mine.requestTimeout     = 5s;
    mine.retry.maxRetryTime = 0ms;
    c.setOptions(mine);
    CHECK(c.options().requestTimeout == 5s);
    CHECK(c.options().retry.maxRetryTime == 0ms);

    CHECK_THROWS(std::invalid_argument, c.setOptions(bad));
    CHECK(c.options().requestTimeout == 5s);

    // Moving keeps the options; the moved-from client still works (it
    // gets a new handle) and fails in transport like any other.
    Client moved(std::move(c));
    CHECK(moved.options().requestTimeout == 5s);
    CHECK_THROWS(TrinoException, c.execute("SELECT 1"));      // NOLINT(bugprone-use-after-move)
    c = std::move(moved);
    CHECK(c.options().requestTimeout == 5s);
}


static void
testRequestHeaders()
{
    using trino::detail::requestHeaders;
    using trino::detail::validateOptions;

    using Headers = std::vector<std::string>;

    // Defaults: only the source.
    const ClientOptions d;
    CHECK(d.source == "trino-cpp");
    CHECK(d.clientTags.empty());
    CHECK(! d.parametricDatetime);
    CHECK(requestHeaders(d, "") == Headers({ "X-Trino-Source: trino-cpp",
                                             "X-Trino-Transaction-Id: NONE" }));

    // Inside a transaction: its id.
    CHECK(requestHeaders(d, "6b1c-42") == Headers({ "X-Trino-Source: trino-cpp",
                                                    "X-Trino-Transaction-Id: 6b1c-42" }));

    // Everything set.
    ClientOptions o;
    o.source             = "etl";
    o.clientTags         = { "nightly", "a b" };
    o.clientInfo         = "{\"job\": 7}";
    o.traceToken         = "tok-123";
    o.timeZone           = "Asia/Tokyo";
    o.language           = "de-DE";
    o.parametricDatetime = true;
    validateOptions(o);
    CHECK(requestHeaders(o, "") == Headers({
        "X-Trino-Source: etl",
        "X-Trino-Client-Tags: nightly,a b",
        "X-Trino-Client-Info: {\"job\": 7}",
        "X-Trino-Trace-Token: tok-123",
        "X-Trino-Time-Zone: Asia/Tokyo",
        "X-Trino-Language: de-DE",
        "X-Trino-Client-Capabilities: PARAMETRIC_DATETIME",
        "X-Trino-Transaction-Id: NONE" }));

    // An empty source sends no source; the transaction id is always sent.
    ClientOptions none;
    none.source = "";
    CHECK(requestHeaders(none, "") == Headers({ "X-Trino-Transaction-Id: NONE" }));

    // Values that would break the header, and bad tags, are rejected.
    auto with = [] ( auto change ) { ClientOptions x; change(x); return x; };

    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & x ) { x.source = "a\r\nX-Evil: 1"; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & x ) { x.clientInfo = "line\n"; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & x ) { x.traceToken = std::string("a\0b", 3); })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & x ) { x.timeZone = "UTC\r"; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & x ) { x.language = "en\nUS"; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & x ) { x.clientTags = { "a", "" }; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & x ) { x.clientTags = { "a,b" }; })));
    CHECK_THROWS(std::invalid_argument,
                 validateOptions(with([] ( ClientOptions & x ) { x.clientTags = { "a\nb" }; })));

    // Through Client: rejected at construction and by setOptions(), which
    // keeps the current options.
    CHECK_THROWS(std::invalid_argument,
                 Client("http://127.0.0.1:1", "c", "s", "u", "",
                        with([] ( ClientOptions & x ) { x.clientTags = { "" }; })));

    Client c("http://127.0.0.1:1", "c", "s", "u", "", o);
    CHECK(c.options().timeZone == "Asia/Tokyo");
    CHECK_THROWS(std::invalid_argument,
                 c.setOptions(with([] ( ClientOptions & x ) { x.source = "\n"; })));
    CHECK(c.options().source == "etl");
}


/** what() of the TrinoException thrown by `fn`, or "" if none. **/
template <typename Fn>
static std::string
transportError ( Fn fn )
{
    try {
        fn();
    } catch ( const TrinoException & ex ) {
        return ex.what();
    }
    return "";
}


static void
testTransportRetries()
{
    using trino::detail::Method;
    using trino::detail::Request;
    using trino::detail::Transport;
    using trino::detail::send;
    using Clock = std::chrono::steady_clock;

    // Nothing listens on port 1: every attempt is a connection error
    // before anything is sent.
    ClientOptions o;
    o.retry.initialDelay = 20ms;
    o.retry.maxDelay     = 40ms;
    o.retry.maxRetryTime = 150ms;

    Transport transport;
    Request   get;
    get.method = Method::Get;
    get.url    = "http://127.0.0.1:1/v1/statement/executing/q/y/1";

    // GET: retried with 20, 40, 40, ... ms delays until 150 ms are spent.
    Clock::time_point t0  = Clock::now();
    std::string       msg = transportError([&] { send(transport, get, o, true); });
    auto              ms  = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0);
    CHECK(contains(msg, "libcurl error fetching results (after "));
    CHECK(contains(msg, " attempts): "));
    CHECK(ms >= 100ms);
    CHECK(ms < 2s);

    // retry == false: one attempt, no count.
    msg = transportError([&] { send(transport, get, o, false); });
    CHECK(contains(msg, "libcurl error fetching results: "));

    // POST that never reached the server: retried.
    Request post = get;
    post.method  = Method::Post;
    post.url     = "http://127.0.0.1:1/v1/statement";
    post.body    = "SELECT 1";
    msg = transportError([&] { send(transport, post, o, true); });
    CHECK(contains(msg, "libcurl error submitting query (after "));

    // DELETE: never retried.
    Request del = get;
    del.method  = Method::Delete;
    msg = transportError([&] { send(transport, del, o, true); });
    CHECK(contains(msg, "libcurl error cancelling query: "));

    // maxRetryTime 0: no retries.
    o.retry.maxRetryTime = 0ms;
    msg = transportError([&] { send(transport, get, o, true); });
    CHECK(contains(msg, "libcurl error fetching results: "));

    // Through Client, with the default policy shortened.
    ClientOptions quick;
    quick.retry.initialDelay = 10ms;
    quick.retry.maxDelay     = 10ms;
    quick.retry.maxRetryTime = 50ms;
    Client c("http://127.0.0.1:1", "c", "s", "u", "", quick);
    msg = transportError([&] { c.query("SELECT 1"); });
    CHECK(contains(msg, "libcurl error submitting query (after "));
}


// ── Mock coordinator ───────────────────────────────────────────────────────────

/** A minimal Trino coordinator on 127.0.0.1, one thread per connection,
  * enough for the cancel paths (design §3.1):
  *
  *   POST /v1/statement   503 if postStatus is 503; an INSERT finishes at
  *                        once; anything else is queued, nextUri .../1
  *   GET  .../<id>/s/<n>  USER_CANCELED once cancelled; the final page
  *                        after finishAfter GETs; otherwise held for
  *                        holdMs, then nextUri .../<n+1>
  *   DELETE .../<id>/...  marks <id> cancelled, 204
  *   GET  /v1/query/<id>  FAILED/USER_CANCELED once cancelled, else RUNNING
  *
  * Transactions (design §3.6), by exact POST body: START TRANSACTION
  * returns x-trino-started-transaction-id tx-<id>; ROLLBACK and COMMIT
  * return x-trino-clear-transaction-id, unless failCommit, when COMMIT
  * fails with TRANSACTION_ALREADY_ABORTED. "SELECT bad" fails.
  *
  * With withRows, every page has one integer column and one row.
 **/
class MockTrino {
public:
    std::atomic<int>   holdMs      { 0 };
    std::atomic<int>   finishAfter { -1 };      // -1: never
    std::atomic<bool>  withRows    { false };
    std::atomic<int>   postStatus  { 200 };
    std::atomic<bool>  failCommit  { false };

    MockTrino()
    {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);

        int one = 1;
        ::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);

        sockaddr_in addr {};
        addr.sin_family      = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port        = 0;

        socklen_t len = sizeof addr;
        if ( ::bind(fd_, reinterpret_cast<sockaddr *>(&addr), sizeof addr) != 0
             || ::listen(fd_, 16) != 0
             || ::getsockname(fd_, reinterpret_cast<sockaddr *>(&addr), &len) != 0 )
            throw std::runtime_error("MockTrino: can't listen on 127.0.0.1");

        uri_      = "http://127.0.0.1:" + std::to_string(ntohs(addr.sin_port));
        acceptor_ = std::thread([this] { acceptLoop(); });
    }

    ~MockTrino()
    {
        stop_ = true;
        ::shutdown(fd_, SHUT_RDWR);
        ::close(fd_);
        acceptor_.join();

        std::lock_guard<std::mutex> lock(mutex_);
        for ( auto & t : workers_ )
            t.join();
    }

    const std::string &  uri() const { return uri_; }

    /** "METHOD /path" of every request so far. **/
    std::vector<std::string>
    requests()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return requests_;
    }

    int
    count ( const std::string & method )
    {
        int n = 0;
        for ( const auto & r : requests() )
            n += r.compare(0, method.size() + 1, method + " ") == 0;
        return n;
    }

    void
    clear()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        requests_.clear();
        transactions_.clear();
    }

    /** The X-Trino-Transaction-Id sent with each POST so far, or "(absent)". **/
    std::vector<std::string>
    transactions()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return transactions_;
    }

private:
    int                        fd_ = -1;
    std::string                uri_;
    std::atomic<bool>          stop_ { false };
    std::thread                acceptor_;
    std::mutex                 mutex_;
    std::vector<std::thread>   workers_;
    std::vector<std::string>   requests_;
    std::vector<std::string>   transactions_;
    std::set<std::string>      cancelled_;
    int                        statements_ = 0;

    bool
    isCancelled ( const std::string & id )
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return cancelled_.count(id) != 0;
    }

    void
    acceptLoop()
    {
        while ( ! stop_ )
        {
            const int conn = ::accept(fd_, nullptr, nullptr);
            if ( conn < 0 )
                return;

            std::lock_guard<std::mutex> lock(mutex_);
            workers_.emplace_back([this, conn] { serve(conn); });
        }
    }

    void
    serve ( int conn )
    {
        std::string in;
        char        buf[4096];
        size_t      end = std::string::npos;

        while ( ( end = in.find("\r\n\r\n") ) == std::string::npos )
        {
            const ssize_t n = ::recv(conn, buf, sizeof buf, 0);
            if ( n <= 0 ) { ::close(conn); return; }
            in.append(buf, static_cast<size_t>(n));
        }

        size_t      length = 0;
        const auto  cl     = in.find("Content-Length: ");
        if ( cl != std::string::npos && cl < end )
            length = std::stoul(in.substr(cl + 16));

        while ( in.size() < end + 4 + length )
        {
            const ssize_t n = ::recv(conn, buf, sizeof buf, 0);
            if ( n <= 0 ) { ::close(conn); return; }
            in.append(buf, static_cast<size_t>(n));
        }

        const std::string line   = in.substr(0, in.find("\r\n"));
        const std::string method = line.substr(0, line.find(' '));
        const std::string path   = line.substr(method.size() + 1,
                                               line.rfind(' ') - method.size() - 1);
        const std::string out    = handle(method, path, in.substr(0, end), in.substr(end + 4, length));

        ::send(conn, out.data(), out.size(), MSG_NOSIGNAL);
        ::close(conn);
    }

    static std::string
    reply ( int status, const std::string & body, const std::string & extraHeader = "" )
    {
        const char * text = status == 200 ? "OK" : status == 204 ? "No Content" : "Error";
        return "HTTP/1.1 " + std::to_string(status) + " " + text + "\r\n"
               "Content-Type: application/json\r\n"
               + ( extraHeader.empty() ? "" : extraHeader + "\r\n" ) +
               "Content-Length: " + std::to_string(body.size()) + "\r\n"
               "Connection: close\r\n\r\n" + body;
    }

    std::string
    page ( const std::string & id, int n, bool last )
    {
        std::string s = "{\"id\":\"" + id + "\"";
        if ( ! last )
            s += ",\"nextUri\":\"" + uri_ + "/v1/statement/executing/" + id + "/s/"
                 + std::to_string(n + 1) + "\"";
        if ( withRows )
            s += ",\"columns\":[{\"name\":\"n\",\"type\":\"integer\"}],\"data\":[["
                 + std::to_string(n) + "]]";
        return s + ",\"stats\":{\"state\":\"" + ( last ? "FINISHED" : "RUNNING" ) + "\"}}";
    }

    static std::string
    canceledPage ( const std::string & id )
    {
        return "{\"id\":\"" + id + "\",\"stats\":{\"state\":\"FAILED\"},\"error\":{"
               "\"message\":\"Query was canceled\",\"errorCode\":3,"
               "\"errorName\":\"USER_CANCELED\",\"errorType\":\"USER_ERROR\"}}";
    }

    static std::string
    failedPage ( const std::string & id, const std::string & errorName )
    {
        return "{\"id\":\"" + id + "\",\"stats\":{\"state\":\"FAILED\"},\"error\":{"
               "\"message\":\"failed\",\"errorCode\":1,"
               "\"errorName\":\"" + errorName + "\",\"errorType\":\"USER_ERROR\"}}";
    }

    static std::string
    finishedPage ( const std::string & id, const std::string & updateType )
    {
        return "{\"id\":\"" + id + "\",\"updateType\":\"" + updateType + "\","
               "\"stats\":{\"state\":\"FINISHED\"}}";
    }

    std::string
    handle ( const std::string & method, const std::string & path,
             const std::string & head,   const std::string & body )
    {
        std::string id;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            requests_.push_back(method + " " + path);
            if ( method == "POST" && postStatus == 200 )
                id = "q" + std::to_string(++statements_);

            const std::string txn = "\r\nX-Trino-Transaction-Id: ";
            const size_t      at  = head.find(txn);
            if ( method == "POST" )
                transactions_.push_back(at == std::string::npos ? "(absent)"
                    : head.substr(at + txn.size(), head.find("\r\n", at + 2) - at - txn.size()));
        }

        if ( method == "POST" )
        {
            if ( postStatus != 200 )
                return reply(postStatus, "busy");
            if ( body == "START TRANSACTION" )
                return reply(200, finishedPage(id, "START TRANSACTION"),
                             "x-trino-started-transaction-id: tx-" + id);
            if ( body == "ROLLBACK" || ( body == "COMMIT" && ! failCommit ) )
                return reply(200, finishedPage(id, body), "x-trino-clear-transaction-id: true");
            if ( body == "COMMIT" )
                return reply(200, failedPage(id, "TRANSACTION_ALREADY_ABORTED"));
            if ( body == "SELECT bad" )
                return reply(200, failedPage(id, "GENERIC_USER_ERROR"));
            if ( body.compare(0, 6, "INSERT") == 0 )
                return reply(200, "{\"id\":\"" + id + "\",\"updateType\":\"INSERT\","
                                  "\"stats\":{\"state\":\"FINISHED\"}}");
            return reply(200, "{\"id\":\"" + id + "\",\"nextUri\":\"" + uri_ +
                              "/v1/statement/executing/" + id + "/s/1\","
                              "\"stats\":{\"state\":\"QUEUED\"}}");
        }

        // /v1/query/<id>[?pruned=true]: QueryInfo, only state and errorCode.
        const std::string infoPrefix = "/v1/query/";
        if ( method == "GET" && path.compare(0, infoPrefix.size(), infoPrefix) == 0 )
        {
            id = path.substr(infoPrefix.size());
            id = id.substr(0, id.find('?'));
            if ( isCancelled(id) )
                return reply(200, "{\"queryId\":\"" + id + "\",\"state\":\"FAILED\","
                                  "\"errorCode\":{\"code\":3,\"name\":\"USER_CANCELED\","
                                  "\"type\":\"USER_ERROR\"}}");
            return reply(200, "{\"queryId\":\"" + id + "\",\"state\":\"RUNNING\"}");
        }

        // /v1/statement/executing/<id>/s/<n>
        const std::string prefix = "/v1/statement/executing/";
        const std::string rest   = path.substr(prefix.size());
        id = rest.substr(0, rest.find('/'));
        const int n = std::stoi(rest.substr(rest.rfind('/') + 1));

        if ( method == "DELETE" )
        {
            std::lock_guard<std::mutex> lock(mutex_);
            cancelled_.insert(id);
            return reply(204, "");
        }

        if ( isCancelled(id) )
            return reply(200, canceledPage(id));

        if ( finishAfter >= 0 && n > finishAfter )
            return reply(200, page(id, n, true));

        for ( int waited = 0; waited < holdMs; waited += 10 )
        {
            if ( isCancelled(id) )
                return reply(200, canceledPage(id));
            std::this_thread::sleep_for(10ms);
        }
        return reply(200, page(id, n, false));
    }
};


/** Run `fn` on another thread after `delay`. **/
class After {
public:
    After ( std::chrono::milliseconds delay, std::function<void ( )> fn )
        : thread_([delay, fn] { std::this_thread::sleep_for(delay); fn(); })
    {}
    ~After() { thread_.join(); }

private:
    std::thread  thread_;
};


static std::chrono::milliseconds
since ( std::chrono::steady_clock::time_point t0 )
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0);
}


static void
testOperationScope()
{
    using trino::detail::Interrupt;
    using trino::detail::OperationScope;
    using trino::detail::OperationState;
    using trino::detail::Stop;

    OperationState state;
    CHECK(state.active == 0);

    {
        OperationScope outer(state, 0ms);
        const uint64_t id = state.active;
        CHECK(id != 0);
        CHECK(state.interrupt.check() == Stop::None);
        CHECK(! state.interrupt.deadline);

        {
            // Nested: same operation; leaving it doesn't end the outer one.
            OperationScope inner(state, 5s);
            CHECK(state.active == id);
            CHECK(! state.interrupt.deadline);
        }
        CHECK(state.active == id);

        state.cancelRequested = id;
        CHECK(state.interrupt.check() == Stop::Requested);
    }
    CHECK(state.active == 0);

    // A cancel left over from an earlier operation doesn't touch the next.
    {
        OperationScope next(state, 0ms);
        CHECK(state.interrupt.check() == Stop::None);
    }

    // Deadline.
    {
        OperationScope timed(state, 1ms);
        CHECK(state.interrupt.deadline.has_value());
        std::this_thread::sleep_for(5ms);
        CHECK(state.interrupt.check() == Stop::Timeout);
    }

    // A default Interrupt never fires.
    CHECK(Interrupt{}.check() == Stop::None);
}


/** The CancelledException thrown by `fn`, if any. **/
template <typename Fn>
static std::optional<CancelledException>
cancelledBy ( Fn fn )
{
    try {
        fn();
    } catch ( const CancelledException & ex ) {
        return ex;
    } catch ( const std::exception & ex ) {
        std::cerr << "  unexpected exception: " << ex.what() << "\n";
    }
    return std::nullopt;
}


static void
testCancel()
{
    using Reason = CancelledException::Reason;
    using Clock  = std::chrono::steady_clock;

    MockTrino server;
    Client    c(server.uri(), "c", "s");

    // No operation running: no effect, now or on the next one.
    c.cancel();
    server.finishAfter = 2;
    CHECK(c.execute("SELECT 1").queryId == "q1");
    CHECK(server.count("DELETE") == 0);

    // cancel() from another thread while a GET is held (long poll).
    server.finishAfter = -1;
    server.holdMs      = 10000;
    server.clear();
    {
        auto   t0 = Clock::now();
        After  later(300ms, [&c] { c.cancel(); });
        auto   ex = cancelledBy([&] { c.execute("SELECT slow"); });

        CHECK(ex && ex->reason() == Reason::Requested);
        CHECK(ex && ex->queryId() == "q2");
        CHECK(ex && ex->confirmed());
        CHECK(ex && contains(ex->what(), "cancelled on the server"));
        CHECK(since(t0) < 3s);
        CHECK(server.count("DELETE") == 1);

        // DELETE, then one GET of the query info to confirm.
        const auto reqs = server.requests();
        CHECK(reqs.size() >= 2 && reqs[reqs.size() - 2].compare(0, 7, "DELETE ") == 0);
        CHECK(! reqs.empty() && reqs.back() == "GET /v1/query/q2?pruned=true");
    }

    // The client works normally afterwards.
    server.holdMs      = 0;
    server.finishAfter = 1;
    CHECK(c.execute("SELECT 1").queryId == "q3");

    // queryTimeout: precise, because the request timeout is cut to the
    // time left.
    ClientOptions timed;
    timed.queryTimeout = 500ms;
    c.setOptions(timed);
    server.finishAfter = -1;
    server.holdMs      = 10000;
    server.clear();
    {
        auto t0 = Clock::now();
        auto ex = cancelledBy([&] { c.query("SELECT slow"); });
        auto ms = since(t0);

        CHECK(ex && ex->reason() == Reason::Timeout);
        CHECK(ex && ex->queryId() == "q4");
        CHECK(ex && ex->confirmed());
        CHECK(ex && contains(ex->what(), "queryTimeout"));
        CHECK(ms >= 450ms);
        CHECK(ms < 2s);
        CHECK(server.count("DELETE") == 1);
    }
    c.setOptions(ClientOptions{});

    // A RowHandler returning false: normal return; cancelled on the server.
    server.holdMs      = 0;
    server.finishAfter = -1;
    server.withRows    = true;
    server.clear();
    {
        int seen = 0;
        auto r = c.query("SELECT n", [&seen] ( const std::vector<Column> &, const Row & ) {
            return ++seen < 3;
        });
        CHECK(seen == 3);
        CHECK(r.queryId == "q5");
        CHECK(server.count("DELETE") == 1);
    }

    // An exception from the handler: passed through; cancelled too.
    server.clear();
    CHECK_THROWS(std::logic_error,
                 c.query("SELECT n", [] ( const std::vector<Column> &, const Row & ) -> bool {
                     throw std::logic_error("stop");
                 }));
    CHECK(server.count("DELETE") == 1);

    // A finished statement sends no DELETE.
    server.finishAfter = 1;
    server.clear();
    c.query("SELECT n");
    CHECK(server.count("DELETE") == 0);
    server.withRows = false;

    // Cancelled during 503 retries: nothing was created or sent.
    ClientOptions patient;
    patient.retry.initialDelay = 50ms;
    patient.retry.maxDelay     = 2s;
    patient.retry.maxRetryTime = 30s;
    c.setOptions(patient);
    server.postStatus = 503;
    server.clear();
    {
        auto   t0 = Clock::now();
        After  later(400ms, [&c] { c.cancel(); });
        auto   ex = cancelledBy([&] { c.execute("SELECT 1"); });

        CHECK(ex && ex->reason() == Reason::Requested);
        CHECK(ex && ex->queryId().empty());
        CHECK(ex && ex->confirmed());
        CHECK(since(t0) < 1500ms);
        CHECK(server.count("POST") >= 2);
        CHECK(server.count("DELETE") == 0);
    }
    server.postStatus = 200;
    c.setOptions(ClientOptions{});

    // A moved-from client can still be cancelled (no-op) and used.
    Client moved(std::move(c));
    c.cancel();                                                 // NOLINT(bugprone-use-after-move)
    moved.cancel();
    c = Client(server.uri(), "c", "s");
    c.cancel();
}


/** Transactions against the mock (design §4.6): the id is sent with
  * every statement, taken from the started/clear headers, and cleared by
  * a failed COMMIT, but not by other failures.
 **/
static void
testTransactions()
{
    using Ids = std::vector<std::string>;

    MockTrino server;
    Client    c(server.uri(), "c", "s");

    CHECK(c.transactionId().empty());

    // START ... COMMIT.
    c.execute("START TRANSACTION;");
    CHECK(c.transactionId() == "tx-q1");
    c.execute("INSERT INTO t VALUES 1");
    c.execute("COMMIT");
    CHECK(c.transactionId().empty());
    c.execute("INSERT INTO t VALUES 2");
    CHECK(server.transactions() == Ids({ "NONE", "tx-q1", "tx-q1", "NONE" }));

    // A failed statement leaves the (aborted) transaction open; ROLLBACK
    // clears it.
    server.clear();
    c.execute("START TRANSACTION");
    CHECK(c.transactionId() == "tx-q5");
    CHECK_THROWS(QueryException, c.execute("SELECT bad"));
    CHECK(c.transactionId() == "tx-q5");
    c.execute("ROLLBACK");
    CHECK(c.transactionId().empty());
    CHECK(server.transactions() == Ids({ "NONE", "tx-q5", "tx-q5" }));

    // A failed COMMIT ends the transaction without a clear header.
    server.failCommit = true;
    c.execute("START TRANSACTION");
    CHECK(c.transactionId() == "tx-q8");
    CHECK_THROWS(QueryException, c.execute("COMMIT"));
    CHECK(c.transactionId().empty());

    // Any other failure outside a transaction changes nothing.
    CHECK_THROWS(QueryException, c.execute("SELECT bad"));
    CHECK(c.transactionId().empty());

    // A moved-to client keeps the transaction.
    server.failCommit = false;
    c.execute("START TRANSACTION");
    Client moved(std::move(c));
    CHECK(moved.transactionId() == "tx-q11");
    moved.execute("COMMIT");
    CHECK(moved.transactionId().empty());
}


static void
testInsertCancel()
{
    MockTrino server;
    Client    c(server.uri(), "c", "s");

    InsertOptions o;
    o.maxRows = 2;

    // The source cancels while producing row 3; rows 0-1 committed in the
    // first statement, rows 2-3 were never sent.
    int  i = 0;
    auto source = [&] ( Params & row ) {
        if ( i == 3 )
            c.cancel();
        row = { i++ };
        return i <= 10;
    };

    try {
        c.insert({ "t" }, { "a" }, source, o);
        CHECK(false);
    } catch ( const InsertException & ex ) {
        CHECK(ex.cancelled().has_value());
        CHECK(ex.cancelled() && ex.cancelled()->reason() == CancelledException::Reason::Requested);
        CHECK(ex.cancelled() && ex.cancelled()->confirmed());
        CHECK(ex.rowsInserted() == 2);
        CHECK(ex.result().statements == 1);
        CHECK(ex.failedRow() == 2);
        CHECK(ex.failedCount() == 0);
        CHECK(! ex.outcomeUnknown());
        CHECK(! ex.queryError());
        CHECK(contains(ex.what(), "Operation cancelled"));
    }
    CHECK(server.count("POST") == 1);

    // queryTimeout covers the whole insert, not each statement: rows come
    // every 100 ms, so the first statement runs at ~300 ms and the second
    // would at ~500 ms.
    ClientOptions timed;
    timed.queryTimeout = 450ms;
    c.setOptions(timed);
    i = 0;
    auto slow = [&] ( Params & row ) {
        std::this_thread::sleep_for(100ms);
        row = { i++ };
        return true;
    };

    try {
        c.insert({ "t" }, { "a" }, slow, o);
        CHECK(false);
    } catch ( const InsertException & ex ) {
        CHECK(ex.cancelled() && ex.cancelled()->reason() == CancelledException::Reason::Timeout);
        CHECK(ex.rowsInserted() == 2);
        CHECK(! ex.outcomeUnknown());
    }
}


// ----------------------------------------------------------------------

int
main()
{
    // The transport tests expect a refused connection on 127.0.0.1:1, not
    // an answer from an HTTP proxy configured in the environment.
    setenv("NO_PROXY", "127.0.0.1", 1);
    setenv("no_proxy", "127.0.0.1", 1);

    testTypesPage();
    testBigintExtremes();
    testDoubles();
    testPaging();
    testNullNextUri();
    testUpdate();
    testQueryErrors();
    testProtocolErrors();
    testWithoutRows();
    testExecutePages();
    testRowHandler();
    testValueConversions();
    testHeaderLines();
    testApplyHeader();
    testPrepareHeaders();
    testPreparedStatementHeader();
    testUrlCoding();
    testSessionNames();
    testStripSemicolon();
    testParamScalars();
    testParamStrings();
    testParamFactories();
    testQuoteIdentifier();
    testWrapExecuteImmediate();
    testMapImmediateLocation();
    testRemapImmediateError();
    testUtf16Length();
    testInsertHeader();
    testInsertBuilderSql();
    testInsertBuilderLimits();
    testInsertBuilderLines();
    testInsertException();
    testInsertValidation();
    testTableProcedureSql();
    testProcedureMetrics();
    testQueryInfoCancelled();
    testIsCommitStatement();
    testVarcharMapParam();
    testMaintenanceClient();
    testRetryable();
    testBackoffDelay();
    testClientOptions();
    testRequestHeaders();
    testTransportRetries();
    testOperationScope();
    testCancel();
    testInsertCancel();
    testTransactions();

    std::cout << (g_checks - g_failures) << "/" << g_checks << " checks passed\n";
    return g_failures == 0 ? 0 : 1;
}
