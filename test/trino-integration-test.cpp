/*  Integration tests against a real Trino coordinator (opt-in).
 *
 *  Covers the real-server checklists in docs/design-structured-results.md §7,
 *  docs/design-execute.md §7 and docs/design-prepared-statements.md §7, and
 *  logs what the server sends for each statement type (the "verify" rows in
 *  design-execute.md §3).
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

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <vector>

using trino::Client;
using trino::ExecuteResult;
using trino::Param;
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

    // Unsupported state change: must fail, never be silently ignored. Trino
    // rejects it up front (INCOMPATIBLE_CLIENT) because we don't send
    // X-Trino-Transaction-Id; the ProtocolException path is the fallback.
    try {
        client.execute("START TRANSACTION");
        std::cout << "  START TRANSACTION: no exception\n";
        CHECK(false);
    }
    catch ( const QueryException & ex ) {
        std::cout << "  START TRANSACTION: QueryException " << ex.errorName()
                  << ": " << ex.message() << "\n";
    }
    catch ( const ProtocolException & ex ) {
        std::cout << "  START TRANSACTION: ProtocolException: " << ex.what() << "\n";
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
        cleanup.execute("DROP TABLE IF EXISTS "
                        + trino::quoteIdentifier({ catalog, schema, mixed }));
    }
    catch ( const std::exception & ex ) {
        std::cerr << "cleanup failed: " << ex.what() << "\n";
    }

    std::cout << ( g_checks - g_failures ) << "/" << g_checks << " checks passed\n";
    return g_failures == 0 ? 0 : 1;
}
