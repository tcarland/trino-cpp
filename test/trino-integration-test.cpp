/*  Integration tests against a real Trino coordinator (opt-in).
 *
 *  Covers the real-server checklists in docs/design-structured-results.md §7
 *  and docs/design-execute.md §7, and logs what the server sends for each
 *  statement type (the "verify" rows in design-execute.md §3).
 *
 *  Environment:
 *    TRINO_URI            coordinator base URI (required; exit 77 = skipped if unset)
 *    TRINO_USER           default: trino
 *    TRINO_PASSWORD_FILE  default: none (no password); first line is used
 *    TRINO_CATALOG        writable catalog for scratch tables. Default: iceberg
 *    TRINO_SCHEMA         writable schema. Default: default
 *
 *  Scratch tables are named trinocpp_it_<time>_<pid>_* and dropped on exit.
 */
#include "trino-query.h"

#include <unistd.h>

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


/** Runs fn, expecting a QueryException. Returns it (empty errorName if none). **/
template <typename Fn>
static std::string
expectQueryError ( const std::string & label, Fn fn )
{
    try {
        fn();
        std::cout << "  " << label << ": no exception\n";
    }
    catch ( const QueryException & ex ) {
        std::cout << "  " << label << ": QueryException " << ex.errorName()
                  << " (" << ex.errorType() << ") line=" << ex.line()
                  << " col=" << ex.column() << ": " << ex.message() << "\n";
        return ex.errorName();
    }
    catch ( const TrinoException & ex ) {
        std::cout << "  " << label << ": other TrinoException: " << ex.what() << "\n";
    }
    return "";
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

    const std::string t = catalog + "." + schema + ".trinocpp_it_"
                        + std::to_string(::time(nullptr)) + "_"
                        + std::to_string(::getpid());

    std::cout << "trino-query " << Client::Version << " against " << uri
              << " as " << user << "\n";

    try {
        Client client(uri, catalog, schema, user, password);
        testQueries(client);
        testExecute(client, t);

        Client sclient(uri, "system", "runtime", user, password);
        testSession(sclient, catalog, schema);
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
    }
    catch ( const std::exception & ex ) {
        std::cerr << "cleanup failed: " << ex.what() << "\n";
    }

    std::cout << ( g_checks - g_failures ) << "/" << g_checks << " checks passed\n";
    return g_failures == 0 ? 0 : 1;
}
