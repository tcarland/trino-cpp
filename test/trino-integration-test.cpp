/*  Integration tests against a real Trino coordinator (opt-in).
 *
 *  Covers the real-server checklists in docs/design-structured-results.md §7,
 *  docs/design-execute.md §7, docs/design-prepared-statements.md §7,
 *  docs/design-bulk-insert.md §7 and docs/design-session-control.md §7,
 *  and logs what the server sends for each statement type (the "verify"
 *  rows in design-execute.md §3).
 *
 *  Environment:
 *    TRINO_URI            coordinator base URI (required; exit 77 = skipped if unset)
 *    TRINO_USER           default: trino
 *    TRINO_PASSWORD_FILE  default: none (no password); first line is used
 *    TRINO_CATALOG        writable catalog for scratch tables. Default: iceberg
 *    TRINO_SCHEMA         writable schema. Default: default
 *
 *  Scratch tables are named trinocpp_it_<time>_<pid>_* (plus one mixed-case
 *  TrinoCpp_It_<time>_<pid>_Mixed) and dropped on exit.
 */
#include "trino-query.h"

#include <unistd.h>

#include <curl/curl.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <functional>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <thread>
#include <vector>

using trino::CancelledException;
using trino::Client;
using trino::ClientOptions;
using trino::ExecuteResult;
using trino::InsertException;
using trino::InsertOptions;
using trino::InsertResult;
using trino::Param;
using trino::Params;
using trino::ProcedureResult;
using trino::ProtocolException;
using trino::QueryException;
using trino::QueryResult;
using trino::Row;
using trino::TrinoException;
using trino::Value;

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


static std::string
envOr ( const char * name, const std::string & dflt )
{
    const char * v = ::getenv(name);
    return ( v != nullptr && *v != '\0' ) ? std::string(v) : dflt;
}


/** Logs one statement outcome: "  <label>: updateType=... updateCount=..." **/
static void
logResult ( const std::string & label, const std::optional<std::string> & type,
            const std::optional<int64_t> & count )
{
    std::cout << "  " << label << ": updateType="
              << ( type ? "\"" + *type + "\"" : std::string("(none)") )
              << " updateCount="
              << ( count ? std::to_string(*count) : std::string("(none)") ) << "\n";
}


static void
logColumns ( const QueryResult & res )
{
    std::cout << "    columns:";
    for ( const auto & c : res.columns )
        std::cout << " " << c.name << " " << c.type << ";";
    std::cout << " rows=" << res.rows.size() << "\n";
}


/** Runs fn, expecting a QueryException. Returns it (nullopt if none). **/
template <typename Fn>
static std::optional<QueryException>
catchQueryError ( const std::string & label, Fn fn )
{
    try {
        fn();
        std::cout << "  " << label << ": no exception\n";
    }
    catch ( const QueryException & ex ) {
        std::cout << "  " << label << ": QueryException " << ex.errorName()
                  << " (" << ex.errorType() << ") line=" << ex.line()
                  << " col=" << ex.column() << ": " << ex.message() << "\n";
        return ex;
    }
    catch ( const TrinoException & ex ) {
        std::cout << "  " << label << ": other TrinoException: " << ex.what() << "\n";
    }
    return std::nullopt;
}


/** Runs fn, expecting a QueryException. Returns its errorName ("" if none). **/
template <typename Fn>
static std::string
expectQueryError ( const std::string & label, Fn fn )
{
    std::optional<QueryException> ex = catchQueryError(label, fn);
    return ex ? ex->errorName() : std::string();
}


/** Value of a session property as shown by SHOW SESSION, or "" if absent. **/
static std::string
showSession ( Client & client, const std::string & name )
{
    QueryResult res = client.query("SHOW SESSION LIKE '" + name + "'");
    int nameCol  = res.columnIndex("Name");
    int valueCol = res.columnIndex("Value");

    for ( const Row & row : res.rows ) {
        if ( row[nameCol].asString() == name )
            return row[valueCol].asString();
    }
    return "";
}

// ── Item 1: structured results ──────────────────────────────────────────────

static void
testQueries ( Client & client )
{
    std::cout << "[query]\n";

    QueryResult res = client.query(
        "SELECT BIGINT '9223372036854775807' AS big, DECIMAL '12345678901234567890.12' AS dec,"
        " 'héllo' AS s, CAST(NULL AS integer) AS n, ARRAY[1,2] AS arr,"
        " MAP(ARRAY['k'], ARRAY[1]) AS m, CAST(ROW(1, 'x') AS ROW(a integer, b varchar)) AS r,"
        " DATE '2026-01-02' AS d, TIMESTAMP '2026-01-02 03:04:05.123' AS ts,"
        " DOUBLE '1.5' AS dbl, true AS b, X'CAFE' AS bin");
    logColumns(res);

    CHECK(! res.queryId.empty());
    CHECK(! res.updateType);
    CHECK(res.rows.size() == 1);
    CHECK(res.columns.size() == 12);
    if ( res.rows.size() == 1 && res.columns.size() == 12 ) {
        const Row & r = res.rows[0];
        CHECK(r[0].asInt64() == std::numeric_limits<int64_t>::max());
        CHECK(r[0].text() == "9223372036854775807");
        CHECK(r[1].asString() == "12345678901234567890.12");
        CHECK(r[2].asString() == "héllo");
        CHECK(r[3].isNull());
        CHECK(r[4].kind() == Value::Kind::Array);
        CHECK(r[5].kind() == Value::Kind::Object);
        CHECK(r[6].kind() == Value::Kind::Array);     // ROW is sent as a JSON array
        CHECK(r[7].asString() == "2026-01-02");
        CHECK(r[8].asString() == "2026-01-02 03:04:05.123");
        CHECK(r[9].asDouble() == 1.5);
        CHECK(r[10].asBool());
        CHECK(r[11].asString() == "yv4=");
        CHECK(res.columns[1].type == "decimal(22, 2)");
        CHECK(res.columns[6].type == "row(a integer, b varchar)");
        for ( size_t i = 4; i <= 6; ++i )
            std::cout << "    " << res.columns[i].name << " = " << r[i].text() << "\n";
    }

    // Multi-page result, collected and streamed with an early stop.
    const std::string big = "SELECT a * 1000 + b AS x"
                            " FROM UNNEST(sequence(0, 199)) AS s(a)"
                            " CROSS JOIN UNNEST(sequence(1, 1000)) AS u(b) ORDER BY x";
    res = client.query(big);
    CHECK(res.rows.size() == 200000);
    CHECK(! res.rows.empty() && res.rows.back()[0].asInt64() == 200000);

    size_t seen = 0;
    res = client.query(big, [&] ( const std::vector<trino::Column> &, const Row & ) {
        return ++seen < 10;
    });
    CHECK(seen == 10);
    CHECK(res.rows.empty());
    CHECK(res.columns.size() == 1);

    // A statement after an early stop still works on the same client.
    CHECK(client.query("SELECT 1").rows.size() == 1);

    std::string err = expectQueryError("syntax error", [&] { client.query("SELEC 1"); });
    CHECK(err == "SYNTAX_ERROR");

    err = expectQueryError("missing table", [&] {
        client.query("SELECT * FROM trinocpp_no_such_table");
    });
    CHECK(err == "TABLE_NOT_FOUND");

    err = expectQueryError("runtime error", [&] { client.query("SELECT 1 / 0"); });
    CHECK(err == "DIVISION_BY_ZERO");

    std::string raw = client.select("SELECT 1 AS one");
    CHECK(raw.find("\"one\"") != std::string::npos);

    // execute() drains a multi-page SELECT and reports no update.
    ExecuteResult er = client.execute(big);
    logResult("SELECT via execute()", er.updateType, er.updateCount);
    CHECK(! er.queryId.empty());
    CHECK(! er.updateType);
    CHECK(! er.updateCount);

    er = client.execute("SELECT 1;");
    logResult("SELECT 1; via execute()", er.updateType, er.updateCount);
    CHECK(! er.updateType);
}

// ── Item 2: execute() and session state ─────────────────────────────────────

static void
testExecute ( Client & client, const std::string & t )
{
    std::cout << "[execute] table " << t << "\n";

    ExecuteResult er;
    try {
        er = client.execute("CREATE TABLE " + t + " (id bigint, name varchar)");
    }
    catch ( const QueryException & ex ) {
        // Count one failure and skip the remaining write tests, which all
        // depend on the scratch table.
        ++g_checks;
        ++g_failures;
        std::cerr << "  FAILED write tests: cannot create a scratch table in "
                  << t.substr(0, t.rfind('.')) << ": " << ex.errorName() << ": "
                  << ex.message() << "\n"
                  << "  (set TRINO_CATALOG / TRINO_SCHEMA to a writable schema)\n";
        return;
    }
    logResult("CREATE TABLE", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "CREATE TABLE");
    CHECK(! er.updateCount);

    er = client.execute("INSERT INTO " + t + " VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    logResult("INSERT", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "INSERT");
    CHECK(er.updateCount && *er.updateCount == 3);

    // What query() sees for a write: the rows column the count comes from.
    QueryResult qr = client.query("INSERT INTO " + t + " VALUES (4, 'd')");
    logResult("INSERT via query()", qr.updateType, qr.updateCount);
    logColumns(qr);
    CHECK(qr.updateCount && *qr.updateCount == 1);

    er = client.execute("UPDATE " + t + " SET name = 'B' WHERE id = 2");
    logResult("UPDATE", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "UPDATE");

    er = client.execute("MERGE INTO " + t + " USING (VALUES (3, 'C'), (5, 'e')) AS s(id, name)"
                        " ON " + t + ".id = s.id"
                        " WHEN MATCHED THEN UPDATE SET name = s.name"
                        " WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.name)");
    logResult("MERGE", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "MERGE");

    er = client.execute("DELETE FROM " + t + " WHERE id = 1");
    logResult("DELETE (1 row)", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "DELETE");

    er = client.execute("DELETE FROM " + t + " WHERE id = 999");
    logResult("DELETE (0 rows)", er.updateType, er.updateCount);

    qr = client.query("SELECT id, name FROM " + t + " ORDER BY id");
    std::string rows;
    for ( const Row & r : qr.rows )
        rows += r[0].text() + "=" + r[1].asString() + " ";
    std::cout << "    table now: " << rows << "\n";
    CHECK(rows == "2=B 3=C 4=d 5=e ");

    er = client.execute("CREATE TABLE " + t + "_ctas AS SELECT * FROM " + t);
    logResult("CTAS", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "CREATE TABLE");
    CHECK(er.updateCount && *er.updateCount == 4);

    qr = client.query("ALTER TABLE " + t + "_ctas ADD COLUMN extra integer");
    logResult("ALTER TABLE via query()", qr.updateType, qr.updateCount);
    logColumns(qr);
    CHECK(qr.updateType && *qr.updateType == "ADD COLUMN");

    er = client.execute("COMMENT ON TABLE " + t + " IS 'trino-cpp integration test'");
    logResult("COMMENT", er.updateType, er.updateCount);

    std::string err = expectQueryError("INSERT type mismatch", [&] {
        client.execute("INSERT INTO " + t + " VALUES ('x', 1)");
    });
    CHECK(err == "TYPE_MISMATCH");

    er = client.execute("DROP TABLE " + t + "_ctas");
    logResult("DROP TABLE", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "DROP TABLE");
    CHECK(! er.updateCount);
}


static void
testSession ( Client & client, const std::string & catalog,
              const std::string & schema )
{
    std::cout << "[session]\n";

    // USE catalog.schema, then an unqualified name.
    ExecuteResult er = client.execute("USE " + catalog + ".information_schema");
    logResult("USE catalog.schema", er.updateType, er.updateCount);
    CHECK(client.catalog() == catalog);
    CHECK(client.schema() == "information_schema");
    CHECK(client.query("SELECT count(*) FROM tables").rows.size() == 1);

    // USE schema only: catalog stays.
    er = client.execute("USE " + schema);
    logResult("USE schema", er.updateType, er.updateCount);
    CHECK(client.catalog() == catalog);
    CHECK(client.schema() == schema);

    // A failed USE changes nothing.
    std::string err = expectQueryError("USE missing schema", [&] {
        client.execute("USE trinocpp_no_such_schema");
    });
    CHECK(! err.empty());
    CHECK(client.schema() == schema);

    // SET SESSION / RESET SESSION statements.
    er = client.execute("SET SESSION query_max_run_time = '1m'");
    logResult("SET SESSION", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "SET SESSION");
    CHECK(client.sessionProperties().count("query_max_run_time") == 1);
    if ( client.sessionProperties().count("query_max_run_time") )
        std::cout << "    client holds query_max_run_time="
                  << client.sessionProperties().at("query_max_run_time") << "\n";
    CHECK(showSession(client, "query_max_run_time") == "1m");

    er = client.execute("RESET SESSION query_max_run_time");
    logResult("RESET SESSION", er.updateType, er.updateCount);
    CHECK(client.sessionProperties().count("query_max_run_time") == 0);
    CHECK(showSession(client, "query_max_run_time") != "1m");

    // Catalog session property, through the statement.
    const std::string cprop = catalog + ".orc_bloom_filters_enabled";
    er = client.execute("SET SESSION " + cprop + " = true");
    logResult("SET SESSION catalog prop", er.updateType, er.updateCount);
    CHECK(client.sessionProperties().count(cprop) == 1);
    CHECK(showSession(client, cprop) == "true");
    client.execute("RESET SESSION " + cprop);
    CHECK(client.sessionProperties().empty());

    // setSessionProperty(): a value with a space, then one with ',' and '='
    // whose decoding is visible in the server's error message.
    client.setSessionProperty("query_max_run_time", "2 m");
    std::cout << "    SHOW SESSION after setSessionProperty(\"2 m\"): "
              << showSession(client, "query_max_run_time") << "\n";
    CHECK(showSession(client, "query_max_run_time") == "2 m");

    // No '%': Trino 484 formats this error message with String.format, so a
    // '%x' in the value turns into GENERIC_INTERNAL_ERROR on the server.
    const std::string odd = "1m, a=b c";
    client.setSessionProperty("query_max_run_time", odd);
    try {
        client.query("SELECT 1");
        std::cout << "    invalid value accepted\n";
        CHECK(false);
    }
    catch ( const QueryException & ex ) {
        std::cout << "    invalid value: " << ex.errorName() << ": " << ex.message() << "\n";
        CHECK(ex.message().find(odd) != std::string::npos);
    }
    client.resetSessionProperty("query_max_run_time");
    CHECK(client.query("SELECT 1").rows.size() == 1);

    // START TRANSACTION is accepted now that X-Trino-Transaction-Id is
    // sent; ROLLBACK ends it. (The full flow is in the transactions test.)
    try {
        client.execute("START TRANSACTION");
        CHECK(! client.transactionId().empty());
        client.execute("ROLLBACK");
        CHECK(client.transactionId().empty());
    }
    catch ( const TrinoException & ex ) {
        std::cout << "  START TRANSACTION / ROLLBACK: " << ex.what() << "\n";
        CHECK(false);
    }

    // PREPARE returns X-Trino-Added-Prepare, which the client now tracks and
    // sends back; DEALLOCATE PREPARE removes it again.
    try {
        client.execute("PREPARE trinocpp_p FROM SELECT 1");
        CHECK(client.preparedStatements().count("trinocpp_p") == 1);
        CHECK(client.query("EXECUTE trinocpp_p").rows.size() == 1);
        client.execute("DEALLOCATE PREPARE trinocpp_p");
        CHECK(client.preparedStatements().empty());
    }
    catch ( const TrinoException & ex ) {
        std::cout << "  PREPARE: unexpected exception: " << ex.what() << "\n";
        CHECK(false);
    }
    CHECK(client.query("SELECT 1").rows.size() == 1);
}

// ── Item 3: parameters and prepared statements ──────────────────────────────

static void
testParamValues ( Client & client )
{
    std::cout << "[params] values\n";

    const std::string nul("a\0b", 3);
    const std::string emoji = "\xF0\x9F\x98\x80";     // U+1F600
    const std::string dec   = "-12345678901234567890123456789.123456789";
    const std::string tz    = "2026-01-02 03:04:05.123 UTC";

    QueryResult res = client.query(
        "SELECT ? AS i, ? AS nan, ? AS q, ? AS nul, ? AS emoji, ? AS dec, ? AS tz,"
        " ? AS bin, ? AS n, ? AS dbl, ? AS r, ? AS b, length(?) AS nlen, length(?) AS elen",
        { std::numeric_limits<int64_t>::min(), std::numeric_limits<double>::quiet_NaN(),
          "it's", nul, emoji, Param::decimal(dec), Param::timestamp(tz),
          Param::varbinary(std::string("\x00\xFF", 2)), nullptr, 0.1, 0.1f, true,
          nul, emoji });
    logColumns(res);

    CHECK(res.rows.size() == 1);
    CHECK(res.columns.size() == 14);
    if ( res.rows.size() == 1 && res.columns.size() == 14 ) {
        const Row & r = res.rows[0];
        CHECK(r[0].asInt64() == std::numeric_limits<int64_t>::min());
        CHECK(std::isnan(r[1].asDouble()));
        CHECK(r[2].asString() == "it's");
        CHECK(r[3].asString() == nul);
        CHECK(r[4].asString() == emoji);
        CHECK(r[5].asString() == dec);
        CHECK(res.columns[5].type == "decimal(38, 9)");
        CHECK(r[6].asString() == tz);
        CHECK(res.columns[6].type.find("with time zone") != std::string::npos);
        CHECK(r[7].asString() == "AP8=");               // base64 of 00 FF
        CHECK(r[8].isNull());
        CHECK(r[9].asDouble() == 0.1);
        CHECK(static_cast<float>(r[10].asDouble()) == 0.1f);
        CHECK(res.columns[10].type == "real");
        CHECK(r[11].asBool());
        CHECK(r[12].asInt64() == 3);
        CHECK(r[13].asInt64() == 1);
    }

    // Trailing ';' is stripped before wrapping.
    res = client.query("SELECT ? AS a;", { 7 });
    CHECK(res.rows.size() == 1 && res.rows[0][0].asInt64() == 7);

    // A parameter in LIMIT.
    res = client.query("SELECT x FROM UNNEST(sequence(1, 10)) AS t(x) LIMIT ?", { 3 });
    CHECK(res.rows.size() == 3);

    // Without the PARAMETRIC_DATETIME client capability (not sent), Trino
    // rounds datetime values to milliseconds, bound or not.
    res = client.query("SELECT ?", { Param::timestamp("2026-01-02 03:04:05.123456 UTC") });
    logColumns(res);
    CHECK(res.rows.size() == 1 && res.rows[0][0].asString() == "2026-01-02 03:04:05.123 UTC");
}


static void
testParamErrors ( Client & client )
{
    std::cout << "[params] error positions\n";

    // Each statement runs once with '?' replaced by a literal 1 and once with
    // '?' bound to 1: the error must point at the same place in the caller's
    // text either way.
    const std::vector<std::string> stmts = {
        "SELECT 'a''b', ? FROMM x",
        "SELECT 1,\n 'q''s', ? FROMM x",
        "SELECT ?\n\n   FROMM x",
        "SELECT 'h\xC3\xA9\xE2\x98\x83', ? FROMM y",     // 'hé☃'
        "SELECT '\xF0\x9F\x98\x80', ? FROMM y",          // '😀'
        "SELECT * FROM trinocpp_no_such_t WHERE 'it''s' = ?",
        "SELECT ? FROM trinocpp_no_such_t;",
    };

    for ( const std::string & s : stmts ) {
        std::string plain = s;
        plain[plain.find('?')] = '1';

        std::optional<QueryException> a = catchQueryError("plain", [&] { client.query(plain); });
        std::optional<QueryException> b = catchQueryError("bound", [&] { client.query(s, { 1 }); });
        CHECK(a && b);
        if ( a && b ) {
            CHECK(a->line() > 0 && a->column() > 0);
            CHECK(a->errorName() == b->errorName());
            CHECK(a->line()      == b->line());
            CHECK(a->column()    == b->column());
            CHECK(a->message()   == b->message());
        }
    }

    // An error in a parameter literal has no position in the caller's text.
    std::optional<QueryException> e = catchQueryError("bad DATE parameter", [&] {
        client.query("SELECT 1,\n ?", { Param::date("2026-13-45") });
    });
    CHECK(e && e->errorName() == "INVALID_LITERAL");
    CHECK(e && e->line() == -1 && e->column() == -1);

    e = catchQueryError("wrong parameter count", [&] {
        client.query("SELECT ?, ?", { 1 });
    });
    CHECK(e && e->errorName() == "INVALID_PARAMETER_USAGE");
    CHECK(e && e->line() == 1 && e->column() == 1);

    // Parameters are values only.
    std::string err = expectQueryError("parameter as table name", [&] {
        client.query("SELECT * FROM ?", { "t" });
    });
    CHECK(err == "SYNTAX_ERROR");
}


static void
testParamWrites ( Client & client, const std::string & tp )
{
    std::cout << "[params] writes, table " << tp << "\n";

    try {
        client.execute("CREATE TABLE " + tp + " (id bigint, name varchar, d date)");
    }
    catch ( const QueryException & ex ) {
        ++g_checks;
        ++g_failures;
        std::cerr << "  FAILED parameter write tests: cannot create " << tp << ": "
                  << ex.errorName() << ": " << ex.message() << "\n";
        return;
    }

    const std::string attack = "x' OR '1'='1";

    ExecuteResult er = client.execute("INSERT INTO " + tp + " VALUES (?, ?, ?)",
                                      { 1, "it's", Param::date("2026-01-02") });
    logResult("INSERT (params)", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "INSERT");
    CHECK(er.updateCount && *er.updateCount == 1);

    er = client.execute("INSERT INTO " + tp + " VALUES (?, ?, ?), (?, ?, ?)",
                        { 2, attack, nullptr, 3, "c", Param::date("2026-03-04") });
    logResult("INSERT 2 rows (params)", er.updateType, er.updateCount);
    CHECK(er.updateCount && *er.updateCount == 2);

    // Injection: a parameter is compared as data, never parsed as SQL.
    QueryResult qr = client.query("SELECT id FROM " + tp + " WHERE name = ?",
                                  { "nobody' OR '1'='1" });
    CHECK(qr.rows.empty());
    qr = client.query("SELECT id FROM " + tp + " WHERE name = ?", { attack });
    CHECK(qr.rows.size() == 1 && qr.rows[0][0].asInt64() == 2);

    er = client.execute("UPDATE " + tp + " SET name = ? WHERE id = ?", { "b", 2 });
    logResult("UPDATE (params)", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "UPDATE");
    CHECK(er.updateCount && *er.updateCount == 1);

    er = client.execute("DELETE FROM " + tp + " WHERE d < ?", { Param::date("2026-02-01") });
    logResult("DELETE (params)", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "DELETE");
    CHECK(er.updateCount && *er.updateCount == 1);

    qr = client.query("SELECT id, name FROM " + tp + " WHERE id >= ? ORDER BY id", { 0 });
    std::string rows;
    for ( const Row & r : qr.rows )
        rows += r[0].text() + "=" + r[1].asString() + " ";
    std::cout << "    table now: " << rows << "\n";
    CHECK(rows == "2=b 3=c ");
}


static void
testPrepared ( Client & client )
{
    std::cout << "[params] prepared statements and session\n";

    ExecuteResult er = client.execute("PREPARE trinocpp_ps FROM SELECT ? + 1 AS r, 'q''s' AS s");
    logResult("PREPARE", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "PREPARE");
    CHECK(client.preparedStatements().count("trinocpp_ps") == 1);

    QueryResult qr = client.query("EXECUTE trinocpp_ps USING " + trino::sqlLiteral(41));
    CHECK(qr.rows.size() == 1);
    if ( qr.rows.size() == 1 ) {
        CHECK(qr.rows[0][0].asInt64() == 42);
        CHECK(qr.rows[0][1].asString() == "q's");
    }

    qr = client.query("DESCRIBE INPUT trinocpp_ps");
    logColumns(qr);
    CHECK(qr.rows.size() == 1);
    if ( qr.rows.size() == 1 ) {
        CHECK(qr.rows[0][0].asInt64() == 0);
        CHECK(qr.rows[0][1].asString() == "integer");
    }

    // EXECUTE name USING values can't be bound: they'd nest in EXECUTE IMMEDIATE.
    std::string err = expectQueryError("EXECUTE ... USING ? via params", [&] {
        client.query("EXECUTE trinocpp_ps USING ?", { 41 });
    });
    CHECK(err == "INVALID_PARAMETER_USAGE");

    er = client.execute("DEALLOCATE PREPARE trinocpp_ps");
    logResult("DEALLOCATE PREPARE", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "DEALLOCATE");
    CHECK(client.preparedStatements().empty());

    err = expectQueryError("EXECUTE after DEALLOCATE", [&] {
        client.query("EXECUTE trinocpp_ps USING 1");
    });
    CHECK(err == "NOT_FOUND");

    // Names are case-sensitive.
    client.execute("PREPARE TrinoCppMixed FROM SELECT 1");
    CHECK(client.preparedStatements().count("TrinoCppMixed") == 1);
    err = expectQueryError("EXECUTE with other case", [&] {
        client.query("EXECUTE trinocppmixed");
    });
    CHECK(err == "NOT_FOUND");
    CHECK(client.query("EXECUTE TrinoCppMixed").rows.size() == 1);
    client.execute("DEALLOCATE PREPARE TrinoCppMixed");
    CHECK(client.preparedStatements().empty());

    // SET SESSION with a bound value still returns X-Trino-Set-Session.
    er = client.execute("SET SESSION query_max_run_time = ?", { "1h" });
    logResult("SET SESSION (params)", er.updateType, er.updateCount);
    CHECK(er.updateType && *er.updateType == "SET SESSION");
    CHECK(client.sessionProperties().count("query_max_run_time") == 1);
    CHECK(showSession(client, "query_max_run_time") == "1h");
    client.execute("RESET SESSION query_max_run_time");
    CHECK(client.sessionProperties().empty());
}


static void
testSelectAll ( Client & client, const std::string & catalog,
                const std::string & schema, const std::string & name )
{
    const std::string q = trino::quoteIdentifier({ catalog, schema, name });
    std::cout << "[params] selectAll, table " << q << "\n";

    try {
        client.execute("CREATE TABLE " + q + " (id bigint, name varchar)");
    }
    catch ( const QueryException & ex ) {
        ++g_checks;
        ++g_failures;
        std::cerr << "  FAILED selectAll tests: cannot create " << q << ": "
                  << ex.errorName() << ": " << ex.message() << "\n";
        return;
    }
    client.execute("INSERT INTO " + q + " VALUES (?, ?)", { 1, "mixed-ok" });

    std::string raw = client.selectAll({ catalog, schema, name }, 10);
    CHECK(raw.find("\"mixed-ok\"") != std::string::npos);

    // The metastore lower-cases names, so the unquoted lower-case name works too.
    std::string lower = name;
    std::transform(lower.begin(), lower.end(), lower.begin(),
                   [] ( unsigned char c ) { return static_cast<char>(std::tolower(c)); });
    QueryResult qr = client.query("SELECT count(*) FROM " + catalog + "." + schema + "." + lower);
    CHECK(qr.rows.size() == 1 && qr.rows[0][0].asInt64() == 1);

    // A name part carrying SQL stays a (missing) table name.
    std::string err = expectQueryError("selectAll UNION part", [&] {
        client.selectAll({ catalog, schema, name + " UNION SELECT 1" });
    });
    CHECK(err == "TABLE_NOT_FOUND");
}


// ── Item 4: bulk insert and table maintenance ───────────────────────────────

using Name = std::vector<std::string>;


/** First value of the first row as an integer (e.g. SELECT count(*)); -1
  * if there is none.
 **/
static int64_t
scalar ( Client & client, const std::string & sql, const Params & params = {} )
{
    QueryResult res = client.query(sql, params);
    if ( res.rows.empty() || res.rows[0].empty() || res.rows[0][0].isNull() )
        return -1;
    return res.rows[0][0].asInt64();
}


/** The quoted name of an Iceberg metadata table: "c"."s"."t$files". **/
static std::string
metaTable ( const Name & table, const std::string & suffix )
{
    Name parts = table;
    parts.back() += suffix;
    return trino::quoteIdentifier(parts);
}


/** Runs fn, expecting an InsertException. Returns it (nullopt if none). **/
template <typename Fn>
static std::optional<InsertException>
catchInsertError ( const std::string & label, Fn fn )
{
    try {
        fn();
        std::cout << "  " << label << ": no exception\n";
    }
    catch ( const InsertException & ex ) {
        std::cout << "  " << label << ": " << ex.what() << "\n"
                  << "    rowsInserted=" << ex.rowsInserted() << " failedRow=" << ex.failedRow()
                  << " failedCount=" << ex.failedCount() << " row=" << ex.row()
                  << " outcomeUnknown=" << ex.outcomeUnknown() << "\n";
        return ex;
    }
    catch ( const std::exception & ex ) {
        std::cout << "  " << label << ": other exception: " << ex.what() << "\n";
    }
    return std::nullopt;
}


static void
logProcedure ( const std::string & label, const ProcedureResult & pr )
{
    std::cout << "  " << label << ": updateType=" << pr.result.updateType.value_or("(none)")
              << " rows=" << pr.result.rows.size();
    for ( const auto & m : pr.metrics )
        std::cout << " " << m.first << "=" << m.second;
    std::cout << "\n";
}


static int64_t
metric ( const ProcedureResult & pr, const std::string & name )
{
    auto it = pr.metrics.find(name);
    return it == pr.metrics.end() ? -1 : it->second;
}


static void
testInsertBulk ( Client & client, const Name & table )
{
    const std::string q = trino::quoteIdentifier(table);
    std::cout << "[insert] 25,000 rows, default batch size, table " << q << "\n";

    client.execute("CREATE TABLE " + q + " (id bigint, name varchar, grp integer)");

    std::vector<Params> rows;
    rows.reserve(25000);
    for ( int i = 0; i < 25000; ++i )
        rows.push_back({ i, "n" + std::to_string(i), i % 7 });

    std::vector<int64_t> progress;
    InsertOptions        opt;                 // maxRows 10,000
    opt.onBatch = [&progress] ( const InsertResult & r ) { progress.push_back(r.rows); };

    auto         start = std::chrono::steady_clock::now();
    InsertResult r     = client.insert(table, { "id", "name", "grp" }, rows, opt);
    double       secs  = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

    std::cout << "  inserted " << r.rows << " rows in " << r.statements << " statements, "
              << secs << " s (" << static_cast<int64_t>(r.rows / secs) << " rows/s)\n";
    CHECK(r.rows == 25000);
    CHECK(r.statements == 3);
    CHECK(r.queryIds.size() == 3);
    CHECK(( progress == std::vector<int64_t>{ 10000, 20000, 25000 } ));

    QueryResult qr = client.query("SELECT count(*), sum(id), count(DISTINCT name), sum(grp) FROM " + q);
    CHECK(qr.rows.size() == 1);
    if ( qr.rows.size() == 1 ) {
        CHECK(qr.rows[0][0].asInt64() == 25000);
        CHECK(qr.rows[0][1].asInt64() == 312487500);         // 0 + ... + 24999
        CHECK(qr.rows[0][2].asInt64() == 25000);
        CHECK(qr.rows[0][3].asInt64() == 74994);             // sum of i % 7
    }
}


static void
testInsertKinds ( Client & client, const Name & table )
{
    const std::string q = trino::quoteIdentifier(table);
    std::cout << "[insert] every Param kind, table " << q << "\n";

    client.execute("CREATE TABLE " + q + " (id bigint, b boolean, i integer, x double, r real, "
                   "dec decimal(12, 2), d date, t time(6), ts timestamp(6), "
                   "tz timestamp(6) with time zone, bin varbinary, u uuid, s varchar)");

    const std::string text = "it's \xC3\xA9\xE2\x98\x83\xF0\x9F\x98\x80\nline 2";
    const std::string uuid = "12151fd2-7586-11e9-8f9e-2a86e4085a59";

    std::vector<Params> rows = {
        { 1, true, 7, 1.5, 2.5f, Param::decimal("1234.56"), Param::date("2026-01-02"),
          Param::time("03:04:05.123456"), Param::timestamp("2026-01-02 03:04:05.123456"),
          Param::timestamp("2026-01-02 03:04:05.123456 UTC"),
          Param::varbinary(std::string("A\0\xFF", 3)), Param::typed("uuid", uuid), text },
        { 2, nullptr, std::optional<int>(), nullptr, nullptr, nullptr, nullptr,
          nullptr, nullptr, nullptr, nullptr, nullptr, std::nullopt },
        { 3u, false, -2147483647 - 1, std::numeric_limits<double>::quiet_NaN(),
          -std::numeric_limits<float>::infinity(), Param::decimal("-0.01"), nullptr,
          nullptr, nullptr, nullptr, Param::varbinary(""), nullptr, "" },
    };

    InsertResult r = client.insert(table, {}, rows);
    CHECK(r.rows == 3);
    CHECK(r.statements == 1);

    CHECK(scalar(client, "SELECT count(*) FROM " + q + " WHERE id = 1 AND b AND i = 7 AND x = 1.5e0 "
                 "AND r = REAL '2.5' AND dec = DECIMAL '1234.56' AND d = DATE '2026-01-02' "
                 "AND t = TIME '03:04:05.123456' AND ts = TIMESTAMP '2026-01-02 03:04:05.123456' "
                 "AND tz = TIMESTAMP '2026-01-02 03:04:05.123456 UTC' AND bin = X'4100FF' "
                 "AND u = CAST(? AS uuid) AND s = ?", { uuid, text }) == 1);
    CHECK(scalar(client, "SELECT count(*) FROM " + q + " WHERE id = 2 AND b IS NULL AND i IS NULL "
                 "AND x IS NULL AND r IS NULL AND dec IS NULL AND d IS NULL AND t IS NULL "
                 "AND ts IS NULL AND tz IS NULL AND bin IS NULL AND u IS NULL AND s IS NULL") == 1);
    CHECK(scalar(client, "SELECT count(*) FROM " + q + " WHERE id = 3 AND NOT b "
                 "AND i = -2147483648 AND is_nan(x) AND r = -infinity() "
                 "AND dec = DECIMAL '-0.01' AND length(bin) = 0 AND s = ''") == 1);
}


static void
testInsertUtf16 ( Client & client, const Name & table )
{
    const std::string q = trino::quoteIdentifier(table);
    std::cout << "[insert] RowSource, multi-byte text and statement size, table " << q << "\n";

    client.execute("CREATE TABLE " + q + " (id bigint, s varchar)");

    // Small maxChars: split by size, not row count.
    int          n = 0;
    InsertOptions small;
    small.maxChars = 500;
    InsertResult r = client.insert(table, { "id", "s" }, [&n] ( Params & row ) {
        if ( n == 50 )
            return false;
        row = { n, "\xC3\xA9\xE2\x98\x83\xF0\x9F\x98\x80 " + std::to_string(n) };
        ++n;
        return true;
    }, small);
    std::cout << "  maxChars 500: " << r.rows << " rows in " << r.statements << " statements\n";
    CHECK(r.rows == 50);
    CHECK(r.statements >= 3);
    CHECK(r.queryIds.size() == r.statements);

    // Default maxChars (Trino's 1,000,000 limit) with emoji, which count
    // as 2 UTF-16 units: ~2000 units per row, so two statements, the first
    // close to the limit. Counting code points instead would exceed it.
    std::string big;
    for ( int i = 0; i < 990; ++i )
        big += "\xF0\x9F\x98\x80";
    big += "\xC3\xA9\xE2\x98\x83";                              // 992 code points

    n = 0;
    r = client.insert(table, { "id", "s" }, [&n, &big] ( Params & row ) {
        if ( n == 600 )
            return false;
        row = { 1000 + n, big };
        ++n;
        return true;
    });
    std::cout << "  default maxChars: " << r.rows << " rows in " << r.statements << " statements\n";
    CHECK(r.rows == 600);
    CHECK(r.statements == 2);

    CHECK(scalar(client, "SELECT count(*) FROM " + q) == 650);
    CHECK(scalar(client, "SELECT sum(length(s)) FROM " + q + " WHERE id >= 1000") == 600 * 992);
    CHECK(scalar(client, "SELECT count(*) FROM " + q + " WHERE id >= 1000 AND s = ?", { big }) == 600);
    CHECK(scalar(client, "SELECT count(*) FROM " + q + " WHERE id = 7 AND s = ?",
                 { "\xC3\xA9\xE2\x98\x83\xF0\x9F\x98\x80 7" }) == 1);
}


static void
testInsertErrors ( Client & client, const Name & table, const Name & missing )
{
    const std::string q = trino::quoteIdentifier(table);
    std::cout << "[insert] failures and resume, table " << q << "\n";

    client.execute("CREATE TABLE " + q + " (id bigint, name varchar, d date)");

    // A bad literal in the second statement; names span two lines.
    std::vector<Params> rows;
    for ( int i = 0; i < 25; ++i )
        rows.push_back({ i, "n\n" + std::to_string(i),
                         Param::date(i == 13 ? "2026-13-45" : "2026-01-02") });

    InsertOptions opt;
    opt.maxRows = 10;

    auto ex = catchInsertError("bad DATE in row 13", [&] {
        client.insert(table, { "id", "name", "d" }, rows, opt);
    });
    CHECK(ex.has_value());
    if ( ex )
    {
        CHECK(ex->rowsInserted() == 10);
        CHECK(ex->result().statements == 1);
        CHECK(ex->result().queryIds.size() == 1);
        CHECK(ex->failedRow() == 10);
        CHECK(ex->failedCount() == 10);
        CHECK(ex->row() == 13);
        CHECK(! ex->outcomeUnknown());
        CHECK(ex->queryError() && ex->queryError()->errorName() == "INVALID_LITERAL");
        CHECK(scalar(client, "SELECT count(*) FROM " + q) == 10);

        // Resume from rowsInserted() after fixing the row.
        rows[13][2] = Param::date("2026-01-03");
        std::vector<Params> rest(rows.begin() + ex->rowsInserted(), rows.end());
        InsertResult r = client.insert(table, { "id", "name", "d" }, rest, opt);
        CHECK(r.rows == 15);
        CHECK(r.statements == 2);
        CHECK(scalar(client, "SELECT count(*) FROM " + q) == 25);
        CHECK(scalar(client, "SELECT sum(id) FROM " + q) == 300);
    }

    // TYPE_MISMATCH (a string into a date column) has no row.
    ex = catchInsertError("varchar into date", [&] {
        client.insert(table, { "id", "name", "d" }, { { 100, "x", "2026-01-02" } });
    });
    CHECK(ex.has_value());
    if ( ex )
    {
        CHECK(ex->queryError() && ex->queryError()->errorName() == "TYPE_MISMATCH");
        CHECK(ex->row() == -1);
        CHECK(ex->rowsInserted() == 0);
        CHECK(ex->failedCount() == 1);
    }

    // Missing table.
    ex = catchInsertError("missing table", [&] {
        client.insert(missing, { "id" }, { { 1 }, { 2 } });
    });
    CHECK(ex.has_value());
    if ( ex )
    {
        CHECK(ex->queryError() && ex->queryError()->errorName() == "TABLE_NOT_FOUND");
        CHECK(ex->rowsInserted() == 0);
        CHECK(ex->failedCount() == 2);
        CHECK(! ex->outcomeUnknown());
    }

    // A RowSource row of the wrong width: earlier batches stay committed,
    // the queued row is not sent.
    int n = 0;
    opt.maxRows = 2;
    ex = catchInsertError("RowSource width", [&] {
        client.insert(table, { "id", "name", "d" }, [&n] ( Params & row ) {
            if ( n < 5 )
                row = { 400 + n, "w", nullptr };
            else
                row = { 400 + n, "w" };
            ++n;
            return true;
        }, opt);
    });
    CHECK(ex.has_value());
    if ( ex )
    {
        CHECK(ex->rowsInserted() == 4);
        CHECK(ex->result().statements == 2);
        CHECK(ex->row() == 5);
        CHECK(ex->failedCount() == 0);
        CHECK(! ex->queryError());
    }
    CHECK(scalar(client, "SELECT count(*) FROM " + q + " WHERE id >= 400") == 4);

    // A column subset in another order; the rest get NULL.
    InsertResult r = client.insert(table, { "name", "id" }, { { "sub1", 200 }, { "sub2", 201 } });
    CHECK(r.rows == 2);
    CHECK(scalar(client, "SELECT count(*) FROM " + q + " WHERE id IN (200, 201) "
                 "AND name LIKE 'sub%' AND d IS NULL") == 2);

    // No column list: every column, in table order.
    r = client.insert(table, {}, { { 300, "all", Param::date("2026-03-04") } });
    CHECK(r.rows == 1);
    CHECK(scalar(client, "SELECT count(*) FROM " + q + " WHERE id = 300 AND name = 'all' "
                 "AND d = DATE '2026-03-04'") == 1);
}


static void
testInsertMixedCase ( Client & client, const Name & table )
{
    const std::string q = trino::quoteIdentifier(table);
    std::cout << "[insert] mixed-case name parts, table " << q << "\n";

    // Created by testSelectAll() with one row.
    InsertResult r = client.insert(table, { "id", "name" }, { { 2, "m2" }, { 3, "m3" } });
    CHECK(r.rows == 2);
    CHECK(scalar(client, "SELECT count(*) FROM " + q) == 3);
}


static void
testMaintenance ( Client & client, const Name & table, const Name & utable,
                  const Name & missing )
{
    namespace ice = trino::iceberg;

    const std::string q = trino::quoteIdentifier(table);
    std::cout << "[maintenance] Iceberg table procedures, table " << q << "\n";

    client.execute("CREATE TABLE " + q + " (id bigint, part varchar) "
                   "WITH (partitioning = ARRAY['part'])");

    // Five statements: five snapshots, two data files each.
    std::vector<Params> rows;
    for ( int i = 0; i < 50; ++i )
        rows.push_back({ i, i % 2 ? "b" : "a" });
    InsertOptions opt;
    opt.maxRows = 10;
    CHECK(client.insert(table, { "id", "part" }, rows, opt).statements == 5);

    const int64_t files = scalar(client, "SELECT count(*) FROM " + metaTable(table, "$files"));
    QueryResult   snaps = client.query("SELECT snapshot_id FROM " + metaTable(table, "$snapshots")
                                       + " ORDER BY committed_at");
    std::cout << "  after loading: " << files << " data files, " << snaps.rows.size() << " snapshots\n";
    CHECK(snaps.rows.size() == 6);          // CREATE TABLE + 5 INSERTs

    // optimize: one partition, then the rest.
    ice::OptimizeOptions oa;
    oa.where = "part = " + trino::sqlLiteral("a");
    ProcedureResult pa = ice::optimize(client, table, oa);
    logProcedure("optimize WHERE part = 'a'", pa);
    CHECK(pa.result.updateType && *pa.result.updateType == "ALTER TABLE EXECUTE");
    CHECK(! pa.queryId.empty());
    CHECK(metric(pa, "rewritten_data_files_count") > 0);

    ProcedureResult pb = ice::optimize(client, table);
    logProcedure("optimize", pb);
    CHECK(metric(pa, "rewritten_data_files_count") + metric(pb, "rewritten_data_files_count") == files);
    CHECK(metric(pb, "added_data_files_count") >= 1);
    CHECK(metric(pb, "removed_delete_files_count") == 0);
    CHECK(scalar(client, "SELECT count(*) FROM " + metaTable(table, "$files")) == 2);
    CHECK(scalar(client, "SELECT count(*) FROM " + q) == 50);

    std::string err = expectQueryError("optimize WHERE on a non-partition column", [&] {
        ice::OptimizeOptions o;
        o.where = "id > 2";
        ice::optimize(client, table, o);
    });
    CHECK(err == "GENERIC_INTERNAL_ERROR");

    err = expectQueryError("optimize file_size_threshold 'abc'", [&] {
        ice::OptimizeOptions o;
        o.fileSizeThreshold = "abc";
        ice::optimize(client, table, o);
    });
    CHECK(err == "INVALID_PROCEDURE_ARGUMENT");

    // optimize_manifests: one manifest left.
    ProcedureResult pm = ice::optimizeManifests(client, table);
    logProcedure("optimizeManifests", pm);
    CHECK(metric(pm, "rewritten_manifests_count") >= 1);
    CHECK(metric(pm, "added_manifests_count") == 1);
    CHECK(pm.metrics.count("kept_manifests_count") == 1);
    CHECK(pm.metrics.count("processed_manifest_entries_count") == 1);
    CHECK(scalar(client, "SELECT count(*) FROM " + metaTable(table, "$manifests")) == 1);

    ProcedureResult ps = ice::dropExtendedStats(client, table);
    logProcedure("dropExtendedStats", ps);
    CHECK(ps.metrics.count("removed_statistics_count") == 1);

    ProcedureResult po = ice::removeOrphanFiles(client, table);
    logProcedure("removeOrphanFiles", po);
    for ( const char * m : { "processed_manifests_count", "active_files_count",
                             "scanned_files_count", "deleted_files_count", "deleted_bytes" } )
        CHECK(po.metrics.count(m) == 1);

    // rollback_to_snapshot: back to the first INSERT (10 rows).
    if ( snaps.rows.size() >= 2 )
    {
        ProcedureResult pr = ice::rollbackToSnapshot(client, table, snaps.rows[1][0].asInt64());
        logProcedure("rollbackToSnapshot", pr);
        CHECK(pr.metrics.empty());
        CHECK(scalar(client, "SELECT count(*) FROM " + q) == 10);
    }
    err = expectQueryError("rollbackToSnapshot unknown id", [&] {
        ice::rollbackToSnapshot(client, table, 12345);
    });
    CHECK(err == "GENERIC_INTERNAL_ERROR");

    // expire_snapshots: rejected below the minimum retention until it is lowered.
    err = expectQueryError("expireSnapshots 0s", [&] {
        ice::expireSnapshots(client, table, std::string("0s"));
    });
    CHECK(err == "INVALID_PROCEDURE_ARGUMENT");

    ice::setMinRetention(client, "0s");
    ProcedureResult pe = ice::expireSnapshots(client, table, std::string("0s"));
    logProcedure("expireSnapshots 0s (min retention 0s)", pe);
    CHECK(pe.result.updateType && *pe.result.updateType == "ALTER TABLE EXECUTE");
    CHECK(scalar(client, "SELECT count(*) FROM " + metaTable(table, "$snapshots")) == 1);
    CHECK(scalar(client, "SELECT count(*) FROM " + q) == 10);

    po = ice::removeOrphanFiles(client, table, std::string("0s"));
    logProcedure("removeOrphanFiles 0s", po);
    CHECK(metric(po, "deleted_files_count") > 0);

    ice::resetMinRetention(client);
    CHECK(client.sessionProperties().count(client.catalog() + ".expire_snapshots_min_retention") == 0);
    err = expectQueryError("expireSnapshots 0s after reset", [&] {
        ice::expireSnapshots(client, table, std::string("0s"));
    });
    CHECK(err == "INVALID_PROCEDURE_ARGUMENT");

    // add_files / add_files_from_table: argument handling only (no files
    // or Hive table to import on the test server).
    err = expectQueryError("addFiles on a partitioned table", [&] {
        ice::addFiles(client, table, "s3://trinocpp-nonexistent-bucket/none", "PARQUET");
    });
    CHECK(err == "INVALID_PROCEDURE_ARGUMENT");

    client.execute("CREATE TABLE " + trino::quoteIdentifier(utable) + " (id bigint)");
    err = expectQueryError("addFiles missing location", [&] {
        ice::addFiles(client, utable, "s3://trinocpp-nonexistent-bucket/none", "PARQUET",
                      { std::string("fail") });
    });
    CHECK(err == "ICEBERG_COMMIT_ERROR");

    err = expectQueryError("addFilesFromTable missing source", [&] {
        ice::AddFilesFromTableOptions o;
        o.partitionFilter    = { { "p", "x" } };
        o.recursiveDirectory = "fail";
        ice::addFilesFromTable(client, utable, missing[1], missing[2], o);
    });
    CHECK(err == "NOT_FOUND");

    err = expectQueryError("unknown procedure", [&] {
        client.executeTableProcedure(table, "no_such_proc");
    });
    CHECK(err == "PROCEDURE_NOT_FOUND");

    err = expectQueryError("procedure on a missing table", [&] {
        ice::optimize(client, missing);
    });
    CHECK(err == "TABLE_NOT_FOUND");
}


// ── Item 5: session control, timeouts and cancellation ──────────────────────

using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

// Runs far longer than any test waits (10^4 x 10^4 x 300 rows to count).
// The client that runs it sets query_max_run_time=60s, so a missed cancel
// can't leave it running on the cluster for long.
static const char * const kSlowQuery =
    "SELECT count(*) FROM UNNEST(sequence(1, 10000)) a(x) "
    "CROSS JOIN UNNEST(sequence(1, 10000)) b(y) CROSS JOIN UNNEST(sequence(1, 300)) c(z)";

// Ten million rows: many result pages.
static const char * const kManyRows =
    "SELECT x FROM UNNEST(sequence(1, 10000)) a(x) CROSS JOIN UNNEST(sequence(1, 1000)) b(y)";


/** Connection details, for tests that need clients of their own. **/
struct Server {
    std::string  uri;
    std::string  user;
    std::string  password;
};


/** Run `fn` on another thread after `delay`; joined on destruction. **/
class After {
public:
    After ( milliseconds delay, std::function<void ( )> fn )
        : thread_([delay, fn] { std::this_thread::sleep_for(delay); fn(); })
    {}
    ~After() { thread_.join(); }

private:
    std::thread  thread_;
};


static long long
since ( Clock::time_point t0 )
{
    return std::chrono::duration_cast<milliseconds>(Clock::now() - t0).count();
}


/** "STATE[ ERROR_CODE]" of a query in system.runtime.queries, polled for
  * up to 10 s until it is FINISHED or FAILED; "" if it isn't listed.
 **/
static std::string
serverOutcome ( Client & client, const std::string & queryId )
{
    const Clock::time_point giveUp = Clock::now() + std::chrono::seconds(10);
    std::string             outcome;

    while ( true )
    {
        QueryResult r = client.query("SELECT state, error_code FROM system.runtime.queries "
                                     "WHERE query_id = ?", { queryId });
        if ( ! r.rows.empty() )
        {
            const std::string state = r.rows[0][0].asString();
            outcome = state + ( r.rows[0][1].isNull() ? "" : " " + r.rows[0][1].asString() );
            if ( state == "FINISHED" || state == "FAILED" )
                return outcome;
        }
        if ( Clock::now() > giveUp )
            return outcome;
        std::this_thread::sleep_for(milliseconds(200));
    }
}


/** Runs fn, expecting a CancelledException. Returns it (nullopt if none). **/
template <typename Fn>
static std::optional<CancelledException>
catchCancel ( const std::string & label, Fn fn )
{
    const Clock::time_point t0 = Clock::now();
    try {
        fn();
        std::cout << "  " << label << ": no exception\n";
    }
    catch ( const CancelledException & ex ) {
        std::cout << "  " << label << ": " << ex.what() << ", after " << since(t0) << " ms\n";
        return ex;
    }
    catch ( const std::exception & ex ) {
        std::cout << "  " << label << ": other exception: " << ex.what() << "\n";
    }
    return std::nullopt;
}


/** Check a cancelled statement: confirmed, and USER_CANCELED on the server. **/
static void
checkCancelled ( Client & client, const std::optional<CancelledException> & ex,
                 CancelledException::Reason reason )
{
    CHECK(ex && ex->reason() == reason);
    CHECK(ex && ! ex->queryId().empty());
    CHECK(ex && ex->confirmed());

    if ( ex && ! ex->queryId().empty() )
    {
        const std::string outcome = serverOutcome(client, ex->queryId());
        std::cout << "    server: " << outcome << "\n";
        CHECK(outcome == "FAILED USER_CANCELED");
    }
}


/** `slow` has query_max_run_time=60s. **/
static void
testCancel ( Client & slow )
{
    using Reason = CancelledException::Reason;
    using Cols   = std::vector<trino::Column>;

    std::cout << "[session control] cancel(), queryTimeout, early stop\n";

    // From another thread, during a long query.
    {
        After later(milliseconds(1500), [&slow] { slow.cancel(); });
        const Clock::time_point t0 = Clock::now();

        auto ex = catchCancel("cancel() at 1.5 s", [&] { slow.execute(kSlowQuery); });
        CHECK(since(t0) < 1500 + 5000);
        checkCancelled(slow, ex, Reason::Requested);
    }

    // Right after the POST, while queued. There is no hook for "the POST
    // has completed", so a slow POST may still be in flight at 150 ms; then
    // no query id has arrived and the outcome can't be confirmed.
    {
        After later(milliseconds(150), [&slow] { slow.cancel(); });

        auto ex = catchCancel("cancel() at 150 ms", [&] { slow.execute(kSlowQuery); });
        CHECK(ex && ex->reason() == Reason::Requested);
        if ( ex && ex->queryId().empty() )
            std::cout << "    (the cancel interrupted the POST itself)\n";
        else
            checkCancelled(slow, ex, Reason::Requested);
    }

    // From inside a RowHandler: noticed before the next page.
    {
        int  seen = 0;
        auto ex   = catchCancel("cancel() in a RowHandler", [&] {
            slow.query(kManyRows, [&] ( const Cols &, const Row & ) {
                if ( ++seen == 1 )
                    slow.cancel();
                return true;
            });
        });
        std::cout << "    rows seen: " << seen << "\n";
        CHECK(seen >= 1);
        checkCancelled(slow, ex, Reason::Requested);
    }

    // queryTimeout: thrown about 2 s in, plus the cancel round trip.
    {
        ClientOptions o = slow.options();
        o.queryTimeout = milliseconds(2000);
        slow.setOptions(o);

        const Clock::time_point t0 = Clock::now();
        auto ex   = catchCancel("queryTimeout 2 s", [&] { slow.execute(kSlowQuery); });
        auto took = since(t0);

        o.queryTimeout = milliseconds(0);
        slow.setOptions(o);

        CHECK(took >= 2000 && took < 2000 + 5000);
        checkCancelled(slow, ex, Reason::Timeout);
    }

    // A RowHandler returning false: a normal return, and the statement is
    // cancelled on the server (best effort, so checked there).
    {
        int         seen = 0;
        QueryResult r    = slow.query(kManyRows, [&seen] ( const Cols &, const Row & ) {
            return ++seen < 3;
        });
        const std::string outcome = serverOutcome(slow, r.queryId);
        std::cout << "  RowHandler returns false: " << r.rows.size() << " rows, server: "
                  << outcome << "\n";
        CHECK(seen == 3);
        CHECK(! r.queryId.empty());
        CHECK(outcome == "FAILED USER_CANCELED");
    }

    // cancel() with nothing running is a no-op.
    slow.cancel();
    CHECK(slow.query("SELECT 1").rows.size() == 1);
}


static void
testInsertCancel ( Client & slow, const Name & table )
{
    const std::string q = trino::quoteIdentifier(table);
    std::cout << "[session control] insert() cancelled, table " << q << "\n";

    slow.execute("CREATE TABLE " + q + " (id bigint, name varchar)");

    // Between statements: the source cancels while producing row 2500, so
    // two statements of 1000 rows committed and the third was never sent.
    {
        InsertOptions o;
        o.maxRows = 1000;

        int  n  = 0;
        auto ex = catchInsertError("cancel() from the RowSource", [&] {
            slow.insert(table, { "id", "name" }, [&] ( Params & row ) {
                if ( n == 5000 )
                    return false;
                if ( n == 2500 )
                    slow.cancel();
                row = { n, "name-" + std::to_string(n) };
                ++n;
                return true;
            }, o);
        });
        CHECK(ex && ex->cancelled().has_value());
        CHECK(ex && ex->rowsInserted() == 2000);
        CHECK(ex && ex->failedCount() == 0);
        CHECK(ex && ! ex->outcomeUnknown());
        CHECK(scalar(slow, "SELECT count(*) FROM " + q) == 2000);
    }

    // From another thread, most likely during the second of five 10,000-row
    // statements (each takes about 1 s). Whichever way it lands, the
    // exception must match what the server committed.
    {
        const int64_t before = scalar(slow, "SELECT count(*) FROM " + q);
        int           n      = 0;

        std::optional<InsertException> ex;
        {
            After later(milliseconds(1500), [&slow] { slow.cancel(); });
            ex = catchInsertError("cancel() at 1.5 s", [&] {
                slow.insert(table, { "id", "name" }, [&] ( Params & row ) {
                    if ( n == 50000 )
                        return false;
                    row = { n, "name-" + std::to_string(n) };
                    ++n;
                    return true;
                });
            });
        }
        CHECK(ex && ex->cancelled().has_value());

        if ( ex )
        {
            const int64_t added = scalar(slow, "SELECT count(*) FROM " + q) - before;
            std::cout << "    server count +" << added << " ("
                      << ( ex->failedCount() == 0 ? "between statements" : "during a statement" ) << ")\n";

            // A write is never confirmed cancelled: Iceberg can commit it
            // and Trino still reports USER_CANCELED (design §3.1).
            if ( ex->failedCount() > 0 )
                CHECK(ex->outcomeUnknown());

            if ( ex->outcomeUnknown() )
                CHECK(added == ex->rowsInserted() || added == ex->rowsInserted() + ex->failedCount());
            else
                CHECK(added == ex->rowsInserted());
        }
    }
}


static size_t
appendBody ( char * data, size_t size, size_t count, void * out )
{
    static_cast<std::string *>(out)->append(data, size * count);
    return size * count;
}


/** GET /v1/query/<id>?pruned=true, the QueryInfo JSON; "" on failure.
  * The library doesn't expose it, so this uses libcurl directly.
 **/
static std::string
fetchQueryInfo ( const Server & server, const std::string & queryId )
{
    std::string body;
    CURL *      curl = curl_easy_init();
    if ( curl == nullptr )
        return body;

    const std::string url  = server.uri + "/v1/query/" + queryId + "?pruned=true";
    const std::string user = "X-Trino-User: " + server.user;
    curl_slist *      hdrs = curl_slist_append(nullptr, user.c_str());

    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, hdrs);
    curl_easy_setopt(curl, CURLOPT_HTTPAUTH, CURLAUTH_BASIC);
    curl_easy_setopt(curl, CURLOPT_USERNAME, server.user.c_str());
    curl_easy_setopt(curl, CURLOPT_PASSWORD, server.password.c_str());
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, appendBody);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &body);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, 30000L);

    const CURLcode rc   = curl_easy_perform(curl);
    long           code = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &code);

    curl_slist_free_all(hdrs);
    curl_easy_cleanup(curl);

    if ( rc != CURLE_OK || code != 200 )
    {
        std::cout << "    GET /v1/query/" << queryId << " failed: " << curl_easy_strerror(rc)
                  << ", HTTP " << code << "\n";
        return "";
    }
    return body;
}


static void
testClientHeaders ( const Server & server, const std::string & tag )
{
    std::cout << "[session control] client headers\n";

    ClientOptions o;
    o.source     = "trinocpp-it";
    o.clientTags = { "it-a", "it-b" };
    o.clientInfo = "info " + tag;
    o.traceToken = "tok-" + tag;

    Client c(server.uri, "system", "runtime", server.user, server.password, o);

    // Source: in system.runtime.queries. Tags, client info and trace token
    // only in the query info.
    const std::string id = c.query("SELECT 1").queryId;
    QueryResult       r  = c.query("SELECT source FROM system.runtime.queries WHERE query_id = ?", { id });
    CHECK(r.rows.size() == 1 && r.rows[0][0].asString() == "trinocpp-it");

    const std::string info = fetchQueryInfo(server, id);
    auto has = [&info] ( const std::string & s ) { return info.find(s) != std::string::npos; };

    std::cout << "  query info: " << info.size() << " bytes; tags " << has("\"it-a\"") << has("\"it-b\"")
              << ", client info " << has("\"info " + tag + "\"")
              << ", trace token " << has("\"tok-" + tag + "\"") << "\n";
    CHECK(has("\"clientTags\"") && has("\"it-a\"") && has("\"it-b\""));
    CHECK(has("\"clientInfo\"") && has("\"info " + tag + "\""));
    CHECK(has("\"traceToken\"") && has("\"tok-" + tag + "\""));

    // Time zone.
    ClientOptions tz;
    tz.timeZone = "Asia/Tokyo";
    c.setOptions(tz);
    r = c.query("SELECT current_timezone()");
    CHECK(r.rows.size() == 1 && r.rows[0][0].asString() == "Asia/Tokyo");

    tz.timeZone = "Not/AZone";
    c.setOptions(tz);
    CHECK(expectQueryError("invalid time zone", [&] { c.query("SELECT 1"); }) == "NOT_SUPPORTED");

    // PARAMETRIC_DATETIME off and on (design §3.4).
    const std::string dt = "SELECT TIMESTAMP '2026-01-02 03:04:05.123456789', TIME '01:02:03.123456', "
                           "TIMESTAMP '2026-01-02 03:04:05.123456 UTC', TIMESTAMP '2026-01-02 03:04:05', "
                           "CAST(TIMESTAMP '2026-01-02 03:04:05.1' AS timestamp(3))";

    using Strings = std::vector<std::string>;
    auto run = [&] ( bool parametric, Strings & types, Strings & values ) {
        ClientOptions p;
        p.parametricDatetime = parametric;
        c.setOptions(p);

        QueryResult res = c.query(dt);
        for ( size_t i = 0; i < res.columns.size(); ++i )
        {
            types.push_back(res.columns[i].type);
            values.push_back(res.rows.at(0).at(i).text());
        }
    };

    Strings types, values;
    run(false, types, values);
    CHECK(types == Strings({ "timestamp", "time", "timestamp with time zone", "timestamp", "timestamp" }));
    CHECK(values == Strings({ "2026-01-02 03:04:05.123", "01:02:03.123", "2026-01-02 03:04:05.123 UTC",
                              "2026-01-02 03:04:05.000", "2026-01-02 03:04:05.100" }));

    types.clear();
    values.clear();
    run(true, types, values);
    CHECK(types == Strings({ "timestamp(9)", "time(6)", "timestamp(6) with time zone",
                             "timestamp(0)", "timestamp(3)" }));
    CHECK(values == Strings({ "2026-01-02 03:04:05.123456789", "01:02:03.123456",
                              "2026-01-02 03:04:05.123456 UTC", "2026-01-02 03:04:05",
                              "2026-01-02 03:04:05.100" }));

    // Connection reuse: logged, not asserted.
    c.setOptions(ClientOptions{});
    Clock::time_point t0 = Clock::now();
    for ( int i = 0; i < 20; ++i )
        c.query("SELECT 1");
    const long long reused = since(t0);

    t0 = Clock::now();
    for ( int i = 0; i < 20; ++i )
    {
        Client fresh(server.uri, "system", "runtime", server.user, server.password);
        fresh.query("SELECT 1");
    }
    std::cout << "  20 x SELECT 1: " << reused << " ms on one client, " << since(t0)
              << " ms with a new client each\n";
}


static void
testTransactions ( Client & client, const Name & table )
{
    const std::string q = trino::quoteIdentifier(table);
    std::cout << "[session control] transactions, table " << q << "\n";

    client.execute("CREATE TABLE " + q + " (id bigint)");
    CHECK(client.transactionId().empty());

    // START / SELECT / COMMIT.
    client.execute("START TRANSACTION");
    std::cout << "  started " << client.transactionId() << "\n";
    CHECK(! client.transactionId().empty());
    CHECK(scalar(client, "SELECT count(*) FROM " + q) == 0);
    client.execute("COMMIT");
    CHECK(client.transactionId().empty());

    // Iceberg only writes in auto-commit: the INSERT aborts the
    // transaction, the COMMIT then fails and ends it.
    client.execute("START TRANSACTION");
    std::string err = expectQueryError("INSERT in a transaction", [&] {
        client.execute("INSERT INTO " + q + " VALUES 1");
    });
    CHECK(err == "AUTOCOMMIT_WRITE_CONFLICT");
    CHECK(! client.transactionId().empty());

    err = expectQueryError("COMMIT after the conflict", [&] { client.execute("COMMIT"); });
    CHECK(err == "TRANSACTION_ALREADY_ABORTED");
    CHECK(client.transactionId().empty());

    // Back in auto-commit: writes work again.
    client.execute("INSERT INTO " + q + " VALUES 1");
    CHECK(scalar(client, "SELECT count(*) FROM " + q) == 1);

    // START / ROLLBACK.
    client.execute("START TRANSACTION");
    CHECK(! client.transactionId().empty());
    client.execute("ROLLBACK");
    CHECK(client.transactionId().empty());
}


/** The server-side limit, for comparison with queryTimeout. **/
static void
testServerTimeLimit ( const Server & server )
{
    std::cout << "[session control] server-side query_max_run_time\n";

    Client c(server.uri, "system", "runtime", server.user, server.password);
    c.setSessionProperty("query_max_run_time", "2s");

    const Clock::time_point t0 = Clock::now();
    const std::string err = expectQueryError("query_max_run_time 2s", [&] { c.execute(kSlowQuery); });
    std::cout << "    after " << since(t0) << " ms\n";
    CHECK(err == "EXCEEDED_TIME_LIMIT");
}


int
main ( )
{
    const std::string uri = envOr("TRINO_URI", "");
    if ( uri.empty() ) {
        std::cout << "TRINO_URI not set; skipping integration tests\n";
        return 77;
    }

    const std::string user    = envOr("TRINO_USER", "trino");
    const std::string pwfile  = envOr("TRINO_PASSWORD_FILE", "");
    const std::string catalog = envOr("TRINO_CATALOG", "iceberg");
    const std::string schema  = envOr("TRINO_SCHEMA", "default");

    std::string password;
    if ( ! pwfile.empty() ) {
        std::ifstream ifs(pwfile);
        if ( ! ifs || ! std::getline(ifs, password) ) {
            std::cerr << "cannot read password file '" << pwfile << "'\n";
            return 1;
        }
    }

    const std::string base = "trinocpp_it_" + std::to_string(::time(nullptr)) + "_"
                           + std::to_string(::getpid());
    const std::string t     = catalog + "." + schema + "." + base;
    const std::string mixed = "TrinoCpp_It_" + base.substr(12) + "_Mixed";

    std::cout << "trino-query " << Client::Version << " against " << uri
              << " as " << user << "\n";

    // Before any thread exists; fetchQueryInfo() uses libcurl directly.
    curl_global_init(CURL_GLOBAL_DEFAULT);

    try {
        Client client(uri, catalog, schema, user, password);
        testQueries(client);
        testExecute(client, t);

        Client sclient(uri, "system", "runtime", user, password);
        testSession(sclient, catalog, schema);

        testParamValues(client);
        testParamErrors(client);
        testParamWrites(client, t + "_p");
        testPrepared(client);
        testSelectAll(client, catalog, schema, mixed);

        auto name = [&] ( const std::string & suffix ) {
            return Name{ catalog, schema, base + suffix };
        };
        testInsertBulk(client, name("_ins"));
        testInsertKinds(client, name("_kinds"));
        testInsertUtf16(client, name("_utf"));
        testInsertErrors(client, name("_f"), name("_nosuch"));
        testInsertMixedCase(client, { catalog, schema, mixed });
        testMaintenance(client, name("_m"), name("_u"), name("_nosuch"));

        // Every slow statement runs here, bounded by the server too.
        Client slow(uri, catalog, schema, user, password);
        slow.setSessionProperty("query_max_run_time", "60s");

        const Server server { uri, user, password };
        testCancel(slow);
        testInsertCancel(slow, name("_ic"));
        testClientHeaders(server, base);
        testTransactions(client, name("_tx"));
        testServerTimeLimit(server);
    }
    catch ( const std::exception & ex ) {
        ++g_failures;
        std::cerr << "unexpected exception: " << ex.what() << "\n";
    }

    // Cleanup on a fresh client, whatever state the tests left behind.
    try {
        Client cleanup(uri, catalog, schema, user, password);
        cleanup.execute("DROP TABLE IF EXISTS " + t + "_ctas");
        cleanup.execute("DROP TABLE IF EXISTS " + t);
        cleanup.execute("DROP TABLE IF EXISTS " + t + "_p");
        for ( const char * suffix : { "_ins", "_kinds", "_utf", "_f", "_m", "_u", "_ic", "_tx" } )
            cleanup.execute("DROP TABLE IF EXISTS " + t + suffix);
        cleanup.execute("DROP TABLE IF EXISTS "
                        + trino::quoteIdentifier({ catalog, schema, mixed }));
    }
    catch ( const std::exception & ex ) {
        std::cerr << "cleanup failed: " << ex.what() << "\n";
    }

    curl_global_cleanup();

    std::cout << ( g_checks - g_failures ) << "/" << g_checks << " checks passed\n";
    return g_failures == 0 ? 0 : 1;
}
