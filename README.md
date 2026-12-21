# trino-cpp

A C++ library for querying [Trino](https://trino.io) via its HTTP REST
API using **libcurl** for transport.

There is no official C++ driver for Trino; this project implements 
the Trino REST protocol directly for embedding Trino queries into 
a C++ application.

---

## Requirements

| Dependency | Version | Notes |
|---|---|---|
| C++ compiler | GCC 9 / Clang 9 / MSVC 2019+ | |
| CMake | 3.14+ | |
| libcurl | any recent | `libcurl-dev` (Debian/Ubuntu) or `libcurl-devel` (RHEL/Fedora) |
| tcajson | 2.8.0+ | Installed under `$TCMAKE_PREFIX` (`include/tcajson/`, `lib/`), or a built sibling checkout `../tcajson` |
| tcmake | | Expected at `../tcmake` (or set `TCMAKE_HOME`) |
| tcanetpp | | `trinoquery` CLI only (`StringUtils`): a built sibling checkout `../tcanetpp`, or `/usr/include/tcanetpp`. Its static library also needs OpenSSL. The `trino-query` library doesn't use it. |
| Trino server | 418+ for parameters | Query parameters use `EXECUTE IMMEDIATE`; everything else works with older servers |

`CMakeLists.txt` looks for `tcajson/JSON.h` and `libtcajson` under
`TCMAKE_PREFIX` (CMake cache variable or environment variable), then in the
system paths, then in a built sibling source checkout (`../tcajson`, after
`make arlib` there). Configure fails if tcajson is missing or older than
2.8.0. tcajson 2.8.0 is required for lossless `BIGINT` handling. The
`ghcr.io/tcarland/tcalibcore` container image already provides it under
`/usr`.

---

## Build

```bash
export TCMAKE_PREFIX=/usr/local     # where tcajson is installed (optional with ../tcajson)

# use the tcmake wrapper
make            # configure and build
make test       # build and run the unit tests
make install    # install to $TCMAKE_PREFIX

# or via cmake directly
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
(cd build && ctest --output-on-failure)
```

The integration test (`trino-integration-test`) runs against a live
coordinator and is skipped unless `TRINO_URI` is set. It creates and drops
scratch tables named `trinocpp_it_*` (and one mixed-case
`TrinoCpp_It_*_Mixed`) in `TRINO_CATALOG`.`TRINO_SCHEMA` (default
`iceberg.default`), which must be writable:

```bash
export TRINO_URI=https://trino.example.com:443
export TRINO_USER=myuser
export TRINO_PASSWORD_FILE=.trino_password      # optional; first line is used
make test        # or: build/bin/trino-integration-test for the detailed log
```

The library is written to `build/lib/libtrino-query`.
The binary is written to  `build/bin/trinoquery`.

`make install` copies the binary to `$TCMAKE_PREFIX/bin`, the library to
`$TCMAKE_PREFIX/lib`, and the public headers to
`$TCMAKE_PREFIX/include/trinoquery/`. The library links tcajson privately,
but because `libtrino-query` is a static library, applications that link
it must also link `-ltcajson` and `-lcurl`.

---

## Usage

```sh
Usage: ./build/bin/trinoquery [-u:U:P:t:j] <catalog> <schema> <table> [limit]
       ./build/bin/trinoquery [-u:U:P:t:j] -q <query> <catalog> <schema>
  -h | --help              :  Show usage info and exit.
  -u | --uri     <uri>     :  Trino coordinator base URI  (e.g. http://localhost:8080)
                              Default: https://$TRINO_DOMAINNAME
  -U | --user    <name>    :  Username for basic authentication. Default: $TRINO_USER, else trino
  -P | --pwfile  <file>    :  Path to file containing the password. Default: .trino_password
  -q | --query   <stmt>    :  Execute custom SQL query instead of SELECT * FROM <table>
  -t | --timeout <seconds> :  Cancel the query if it runs longer than this. Default: none
  -j | --json              :  Print the raw Trino response pages instead of a table
   catalog                 :  Trino catalog name
   schema                  :  Trino schema / database name
   table                   :  Table to query (SELECT * FROM <table>)
   limit                   :  Optional maximum number of rows to return
  Ctrl-C cancels the running query on the server (exit status 130).
```

### Examples

A coordinator is required: pass `-u`, or set `TRINO_DOMAINNAME`. The
password file must exist and be non-empty.

| Variable | Used when | Value |
|---|---|---|
| `TRINO_DOMAINNAME` | `-u` isn't given | The coordinator's host, optionally with a port (`trino.example.com`, `trino.example.com:8443`); the CLI adds `https://`. A value already starting with `http://` or `https://` (any case) is used as-is. Surrounding whitespace is ignored; any other scheme is an error. |
| `TRINO_USER` | `-U` isn't given | The user name; default `trino`. |

Empty variables are ignored, and options always win:

```bash
export TRINO_DOMAINNAME=trino.example.com
export TRINO_USER=myuser
./build/bin/trinoquery tpch tiny nation 5                 # https://trino.example.com as myuser
./build/bin/trinoquery -U admin tpch tiny nation 5        # same server, as admin
```

First, create a password file:

```bash
echo "your_password" > ~/.trino_password
chmod 600 ~/.trino_password
```

Query all rows from the TPCH `orders` table with authentication:
```bash
./build/bin/trinoquery -u http://localhost:8080 -U myuser -P ~/.trino_password tpch sf1 orders
```

Limit to the first 20 rows:
```bash
./build/bin/trinoquery -u http://localhost:8080 -U myuser -P ~/.trino_password tpch sf1 orders 20
```

Run a custom query:
```bash
./build/bin/trinoquery -u http://localhost:8080 -U myuser -P ~/.trino_password \
    -q "SELECT name, regionkey FROM nation WHERE regionkey = 1" tpch tiny
```

Print the raw JSON response pages instead of a table:
```bash
./build/bin/trinoquery -u http://localhost:8080 -P ~/.trino_password -j tpch tiny nation 5
```

Sample output:
```
+----------+---------+-------------+------------+...
| orderkey | custkey | orderstatus | totalprice |...
+----------+---------+-------------+------------+...
| 1        | 370     | O           | 172799.49  |...
| 2        | 781     | O           | 38426.09   |...
...
+----------+---------+-------------+------------+...
20 row(s)
```

SQL NULLs print as `NULL`. Statements that change data or schema print
their update type and, when Trino reports one, the row count, e.g.
`INSERT: 3 row(s)` or `CREATE TABLE`. A trailing `;` is accepted. If
Trino reports a query error, the CLI prints it and exits with status 1:
```
Query failed: TABLE_NOT_FOUND: line 1:15: Table 'tpch.tiny.nope' does not exist (query 20261218_000000_00001_abcde, line 1:15)
```

`-t` limits the whole query, including queueing and fetching results; it
accepts fractions (`-t 2.5`). When it passes, or on Ctrl-C, the CLI
cancels the query on the server and prints why:
```
Query timed out (query 20261220_063918_01752_7ftns)          # exit status 1
Query cancelled (query 20261220_063915_01746_7ftns)          # Ctrl-C, exit status 130
```
For a statement that changes data, the message ends with `; it may have
completed on the server`: Trino can commit a write and still report it
cancelled. Queries from the CLI show source `trinoquery` in the Trino UI.

---

## How it works

The Trino REST API is stateless and page-based:

```mermaid
sequenceDiagram
    participant App
    participant Trino

    App->>Trino: POST /v1/statement\n(SQL in body, catalog/schema headers)
    Trino-->>App: 200 OK  {id, nextUri, columns?, data?}

    loop while nextUri present
        App->>Trino: GET nextUri
        alt server busy or connection error
            Trino-->>App: 502 / 503 / 504, or no response
            Note over App: back off (100 ms doubling to 2 s, up to 60 s), retry same URI
        else data available
            Trino-->>App: 200 OK  {columns?, data?, nextUri?}
        end
    end

    opt cancel(), queryTimeout, or RowHandler returns false
        App->>Trino: DELETE nextUri
        App->>Trino: GET /v1/query/{id} (until the state is final)
    end
```

One `Client` keeps a libcurl handle, so requests reuse its connection
(20 `SELECT 1` took about 0.5 s on one client against 1.9 s with a new
client each). Submitting a statement (`POST`) is retried only after a 503
or a failure before anything was sent, so a statement never runs twice.

### Request headers

| Header | Purpose |
|---|---|
| `X-Trino-User` | User identity (required) |
| `X-Trino-Catalog` | Current catalog (constructor value, updated by `USE`) |
| `X-Trino-Schema` | Current schema (constructor value, updated by `USE`) |
| `X-Trino-Session` | One per session property, `name=value` with the value URL-encoded |
| `X-Trino-Prepared-Statement` | Named prepared statements, `name=sql` URL-encoded and comma-joined (only sent when there are any) |
| `X-Trino-Transaction-Id` | The open transaction, or `NONE` in auto-commit mode |
| `X-Trino-Source` | `ClientOptions::source`, default `trino-cpp` |
| `X-Trino-Client-Tags`, `X-Trino-Client-Info`, `X-Trino-Trace-Token`, `X-Trino-Time-Zone`, `X-Trino-Language` | From `ClientOptions`, only when set |
| `X-Trino-Client-Capabilities: PARAMETRIC_DATETIME` | When `ClientOptions::parametricDatetime` is set |
| `User-Agent` | `trino-cpp/<version>` |
| `Content-Type: text/plain` | Marks the POST body as a raw SQL string |
| `Accept: application/json` | Requests JSON responses |

### Response headers used

Trino keeps no session state between requests. Statements such as `USE`
and `SET SESSION` reply with headers asking the client to change what it
sends on later requests. The client applies these once the statement
finishes successfully:

| Header | Statement | Effect |
|---|---|---|
| `X-Trino-Set-Catalog`, `X-Trino-Set-Schema` | `USE` | Updates `catalog()` / `schema()` |
| `X-Trino-Set-Session`, `X-Trino-Clear-Session` | `SET SESSION`, `RESET SESSION` | Updates `sessionProperties()` |
| `X-Trino-Added-Prepare`, `X-Trino-Deallocated-Prepare` | `PREPARE`, `DEALLOCATE PREPARE` | Updates `preparedStatements()`, sent back as `X-Trino-Prepared-Statement` |
| `X-Trino-Started-Transaction-Id`, `X-Trino-Clear-Transaction-Id` | `START TRANSACTION`, `COMMIT`, `ROLLBACK` | Updates `transactionId()` |
| `X-Trino-Set-Role`, `X-Trino-Set-Path`, ... | `SET ROLE`, `SET PATH`, ... | Not supported yet: throws `ProtocolException` |

### Response fields used

| Field | Description |
|---|---|
| `columns` | Array of `{name, type}` objects; present once the query is analysed |
| `data` | 2-D array of row values; present while the query is executing |
| `id` | Query ID |
| `nextUri` | URL to GET for the next page; absent when the query is complete |
| `updateType`, `updateCount` | Present for DML/DDL statements |
| `error` | Present on query failure (Trino still returns HTTP 200); contains `message`, `errorName`, `errorCode`, `errorType`, and optionally `errorLocation` |

Responses are parsed with tcajson. Numbers keep their exact text, so
`BIGINT` values above 2^53 are not rounded.

---

## Project layout
```
trino-cpp/
├── CMakeLists.txt
├── Makefile                   # tcmake wrapper (build, test, install)
├── include/
│   └── trino-query.h          # Public API: Client, QueryResult, Value, exceptions
├── src/
│   ├── trino-query.cpp        # REST transport, paging, public API implementation
│   ├── trino-protocol.h       # Internal: page and header parsing (not installed)
│   ├── trino-protocol.cpp     # Internal: tcajson-based parser, session headers, URL coding
│   ├── trino-param.cpp        # Param literals, sqlLiteral(), quoteIdentifier()
│   ├── trino-insert.h         # Internal: multi-row INSERT builder (not installed)
│   ├── trino-insert.cpp       # Client::insert(), InsertException, INSERT batching
│   ├── trino-maintenance.h    # Internal: table procedure SQL and metrics (not installed)
│   ├── trino-maintenance.cpp  # executeTableProcedure(), trino::iceberg maintenance
│   ├── trino-transport.h      # Internal: reused libcurl handle, retry policy (not installed)
│   ├── trino-transport.cpp    # Internal: HTTP requests, timeouts, retries
│   └── main.cpp               # trinoquery CLI / table printer
└── test/
    ├── trino-protocol-test.cpp     # Unit tests on recorded responses (make test)
    └── trino-integration-test.cpp  # Live-server tests (opt-in via TRINO_URI)
```


### Public API

Call `curl_global_init()` once at program start (and
`curl_global_cleanup()` at exit) before using `trino::Client`. A `Client`
runs one operation at a time and isn't thread-safe: use one per thread.
The exception is `cancel()`, which any thread may call.

```cpp
#include <trino-query.h>

// Construct a client bound to a coordinator, catalog, and schema.
trino::Client client("http://localhost:8080", "tpch", "sf1", "myuser", password);

try {
    trino::QueryResult result = client.query("SELECT nationkey, name FROM nation");

    // result.queryId                -> Trino query ID
    // result.columns                -> vector of {name, type}, e.g. {"name", "varchar(25)"}
    // result.rows                   -> vector of rows; each row is a vector of trino::Value
    // result.updateType/updateCount -> set for DML/DDL statements

    int nameCol = result.columnIndex("name");
    for ( const trino::Row & row : result.rows ) {
        int64_t key = row[0].asInt64();
        std::string name = row[nameCol].isNull() ? "(null)" : row[nameCol].asString();
    }
}
catch ( const trino::QueryException & ex ) {
    // Trino reported a failure: ex.errorName(), ex.errorCode(), ex.errorType(),
    // ex.message(), ex.queryId(), ex.line(), ex.column()
}
catch ( const trino::TrinoException & ex ) {
    // transport/HTTP failure, or ProtocolException for an unreadable response
}
```

#### Values

Each cell is a `trino::Value` holding the JSON kind sent by Trino
(`Null`, `Boolean`, `Number`, `String`, `Array`, `Object`) and its exact
text:

| Method | Behavior |
|---|---|
| `isNull()` | True for SQL NULL. NULL is never confused with the string `'NULL'`. |
| `text()` | Exact text: numeric literal as sent, unescaped string contents, or single-line JSON for `ARRAY` / `MAP` / `ROW` (e.g. `[ "a", "b" ]`). Empty for NULL. |
| `asInt64()` | Exact integer from an integer-literal `Number` (full `BIGINT` range). |
| `asDouble()` | `Number`, or the strings `"NaN"`, `"Infinity"`, `"-Infinity"` used for `REAL` / `DOUBLE`. |
| `asBool()` | `Boolean` only. |
| `asString()` | `String` only. |

The typed accessors throw `trino::ValueError` on NULL, on the wrong kind,
or on out-of-range values. Strings are never coerced: `DECIMAL`, `DATE`,
`TIMESTAMP`, and similar types arrive as strings, so read them with
`asString()` / `text()` and use the column's Trino type to interpret them.

#### Streaming

To avoid holding a large result in memory, pass a `trino::RowHandler`.
Rows are delivered in order; return `false` to stop fetching more pages.

```cpp
int64_t count = 0;
trino::QueryResult meta = client.query("SELECT * FROM lineitem",
    [&count] ( const std::vector<trino::Column> & cols, const trino::Row & row ) {
        ++count;
        return count < 1000000;     // stop after one million rows
    });
// meta has queryId and columns; meta.rows is empty.
```

Stopping early cancels the query on the server, so it stops using
resources there.

#### DML and DDL

Use `execute()` for statements that change data or schema (`INSERT`,
`UPDATE`, `DELETE`, `MERGE`, `CREATE`, `DROP`, `ALTER`, ...). It always
runs the statement to completion and returns its outcome instead of a
result set:

```cpp
trino::ExecuteResult r = client.execute("INSERT INTO memory.default.t VALUES (1, 'a'), (2, 'b')");

// r.queryId     -> Trino query ID
// r.updateType  -> "INSERT", "DELETE", "CREATE TABLE", ... (nullopt for a SELECT)
// r.updateCount -> rows affected, when the connector reports it
if ( r.updateCount )
    std::cout << *r.updateCount << " row(s) inserted\n";
```

`updateCount` is optional and never defaults to 0. DDL never reports a
count, and some connectors don't report one for `DELETE` / `UPDATE`.

#### Parameters

Pass values for `?` placeholders instead of building SQL by string
concatenation. `query()` (with or without a `RowHandler`) and `execute()`
accept a `trino::Params` vector or a braced list:

```cpp
trino::QueryResult r = client.query(
    "SELECT orderkey FROM orders WHERE custkey = ? AND orderstatus = ? LIMIT ?",
    { custkey, status, 10 });

client.execute("INSERT INTO t (id, name, born) VALUES (?, ?, ?)",
    { 42, name, trino::Param::date("1990-04-01") });

std::optional<std::string> note;      // empty -> NULL
client.execute("UPDATE t SET note = ? WHERE id = ?", { note, 42 });
```

The statement is sent as one `EXECUTE IMMEDIATE '<sql>' USING <values>`
request (Trino 418 or later), so Trino's own parser finds the placeholders
and a value can never become SQL: `name = ?` with `x' OR '1'='1` matches
only that exact string. Parameters are values only; table and column names
can't be bound (use `quoteIdentifier()` below). An empty list sends the SQL
unchanged.

Each value is rendered as a Trino literal when the `Param` is created:

| `trino::Param` from | Literal |
|---|---|
| `nullptr`, `std::nullopt`, empty `std::optional<T>` | `NULL` |
| `bool` | `true` / `false` |
| integer types (not `char`) | digits; Trino types it `integer` or `bigint` by magnitude |
| `double` / `float` | `DOUBLE '...'` / `REAL '...'` (exact round trip; `NaN`, `Infinity`, `-Infinity`) |
| `const char *`, `std::string`, `std::string_view` | `'...'` with `'` doubled; NUL, `\` and newlines kept as-is |
| `Param::decimal("12.34")` | `DECIMAL '12.34'` |
| `Param::date("2026-01-02")` | `DATE '2026-01-02'` |
| `Param::time("01:02:03.5")` | `TIME '01:02:03.5'` |
| `Param::timestamp("2026-01-02 03:04:05 UTC")` | `TIMESTAMP '...'` (include a zone for `WITH TIME ZONE`) |
| `Param::varbinary(bytes)` | `X'<hex>'` |
| `Param::typed("uuid", "...")` | `UUID '...'` (type name must be `[A-Za-z][A-Za-z0-9_]*`) |

Invalid input throws where the `Param` is created: `std::out_of_range` for
an unsigned value above `INT64_MAX`, and `std::invalid_argument` for a
string that isn't valid UTF-8 or a bad `typed()` type name. Other pointer
types don't compile (they would silently become `bool`). The text given to
`decimal()`, `date()` etc. is checked by Trino, e.g. `INVALID_LITERAL`.

Error positions refer to your SQL, not the `EXECUTE IMMEDIATE` wrapper:
`ex.line()` / `ex.column()` and the `line L:C:` prefix in `ex.message()`
are the same as for the statement without parameters. An error in a
parameter value (e.g. `Param::date("2026-13-45")`) has no position in your
SQL and reports -1 / -1. A wrong parameter count fails with
`INVALID_PARAMETER_USAGE` at 1:1.

`time` and `timestamp` results are returned rounded to milliseconds
(the client doesn't announce Trino's `PARAMETRIC_DATETIME` capability yet),
whether the value was bound or written as a literal.

**Escaping helpers.** For SQL you assemble yourself:

```cpp
trino::sqlLiteral("it's");                      // 'it''s'
trino::sqlLiteral(trino::Param::date("2026-01-02")); // DATE '2026-01-02'
trino::quoteIdentifier("we\"ird");                // "we""ird"
trino::quoteIdentifier({ "hive", "web", table }); // "hive"."web"."<table>"
```

`quoteIdentifier()` throws `std::invalid_argument` for an empty name, a
name containing NUL, or an empty list. Quoting is for safety only: most
connectors still match names case-insensitively.

#### Session state

Every method (`query()`, `execute()`, `select()`) applies `USE`,
`SET SESSION`, `RESET SESSION`, `PREPARE` and `DEALLOCATE PREPARE` to the
client once the statement succeeds, and sends the state with later
statements:

```cpp
client.execute("USE tpch.tiny");
client.execute("SET SESSION query_max_run_time = '10m'");
client.execute("SET SESSION query_max_run_time = ?", { timeout });  // same, bound

client.catalog();             // "tpch"
client.schema();              // "tiny"
client.sessionProperties();   // { "query_max_run_time": "10m" }

// The same without a round trip. Names must be [A-Za-z0-9_.]; Trino
// validates the property when the next statement is submitted.
client.setSessionProperty("hive.compression_codec", "ZSTD");
client.resetSessionProperty("query_max_run_time");
```

Statements that need client state this library doesn't carry yet
(`SET ROLE`, `SET PATH`, `SET SESSION AUTHORIZATION`) throw
`trino::ProtocolException` after they
complete, rather than appearing to succeed while having no effect. Any
`USE` or session change returned by the same statement is still applied.

A single trailing `;` (plus surrounding whitespace) is stripped from every
statement before it is sent, since Trino rejects it.

#### Transactions

`START TRANSACTION`, `COMMIT` and `ROLLBACK` work through `execute()`.
The client keeps the transaction id and sends it with every statement
until the transaction ends:

```cpp
client.execute("START TRANSACTION");
client.transactionId();       // e.g. "b51f8168-ce9a-4f61-8124-84a61644b9b9"
auto a = client.query("SELECT count(*) FROM orders");
auto b = client.query("SELECT count(*) FROM lineitem");
client.execute("COMMIT");     // transactionId() is empty again
```

- Any failure inside a transaction aborts it on the server; it stays open
  until `ROLLBACK` (a `COMMIT` then fails with
  `TRANSACTION_ALREADY_ABORTED` and also ends it).
- Connectors decide what may run inside one. Iceberg and Hive allow
  reads but reject writes with `AUTOCOMMIT_WRITE_CONFLICT`, so on them a
  transaction gives a consistent multi-statement read, not an atomic
  write.
- `insert()` and the maintenance procedures each commit on their own;
  don't call them inside a transaction.

#### Prepared statements

SQL-level `PREPARE`, `EXECUTE ... USING`, `DESCRIBE INPUT` and
`DEALLOCATE PREPARE` work. The client keeps each prepared statement (as
reformatted by the server) and sends it back with every later request,
since Trino keeps no state between requests:

```cpp
client.execute("PREPARE by_cust FROM SELECT * FROM orders WHERE custkey = ?");
client.preparedStatements();      // { "by_cust": "SELECT ..." }

trino::QueryResult r = client.query("EXECUTE by_cust USING " + trino::sqlLiteral(custkey));

client.execute("DEALLOCATE PREPARE by_cust");
```

- Write `EXECUTE name USING` values with `sqlLiteral()`. Passing them as
  parameters (`query("EXECUTE by_cust USING ?", { custkey })`) nests the
  `EXECUTE` inside `EXECUTE IMMEDIATE`, which Trino rejects with
  `INVALID_PARAMETER_USAGE`.
- Names are case-sensitive: after `PREPARE MyStmt`, `EXECUTE mystmt` fails
  with `NOT_FOUND`.
- All prepared statements travel in one request header. On Trino 484 a
  16 KB header worked and 64 KB failed with HTTP 431 (Request Header
  Fields Too Large, thrown as `trino::TrinoException`), so deallocate
  statements you no longer need.
- Trino gains nothing from preparing: the text is re-parsed on every
  `EXECUTE`. For one-off values, `query(sql, params)` is simpler and needs
  no client state.

#### Inserting rows

`insert()` loads rows with multi-row `INSERT INTO ... VALUES` statements.
The table and column names are given as parts and quoted for you; values
are `trino::Param`s, written as literals exactly as for parameters above:

```cpp
std::vector<trino::Params> rows = {
    { 1, "a", trino::Param::date("2026-01-02") },
    { 2, "b", nullptr },
};
trino::InsertResult r = client.insert({ "iceberg", "web", "events" },
                                      { "id", "name", "day" }, rows);

// r.rows       -> rows inserted
// r.statements -> INSERT statements run
// r.queryIds   -> one per statement
```

- `table` is `{ "t" }`, `{ "schema", "t" }` or `{ "catalog", "schema", "t" }`;
  shorter names use the client's current catalog and schema.
- An empty column list omits it, so each row gives every table column in
  table order.
- Trino checks the value types: use `Param::date()`, `timestamp()`,
  `decimal()` etc. for those columns. A plain string into a `date` column
  fails with `TYPE_MISMATCH`.
- Rows of the wrong width, bad names and bad options throw
  `std::invalid_argument` before anything is sent. No rows sends nothing.

For input that doesn't fit in memory, pass a `trino::RowSource` instead
of a vector. It fills one row per call and returns `false` at the end;
only one statement's rows are held at a time:

```cpp
int64_t     n = 0;
std::string line;
client.insert({ "t" }, { "id", "line" }, [&] ( trino::Params & row ) {
    if ( ! std::getline(in, line) )
        return false;
    row = { n++, line };
    return true;
});
```

**Batching and tuning.** Rows are packed into statements of at most
`InsertOptions::maxRows` rows (default 10,000) and `maxChars` UTF-16
units (default 1,000,000, Trino's `query.max-length`), run one at a time
in input order through `execute()`. `onBatch` reports progress after each
statement commits:

```cpp
trino::InsertOptions opts;
opts.maxRows = 5000;
opts.onBatch = [] ( const trino::InsertResult & r ) {
    std::cerr << r.rows << " rows in " << r.statements << " statements\n";
};
client.insert(table, columns, rows, opts);
```

On Iceberg, each `INSERT` is a separate commit with a fixed cost of about
0.4 s on our test server, so larger batches are faster: 25,000 rows took 3
statements and about 4.4 s (roughly 5,700 rows/s). `maxRows` is the
tuning knob; `maxChars` only needs lowering if the server's
`query.max-length` is lower than the default. Each statement also adds a
snapshot and new data files, which is what table maintenance (below)
cleans up.

**Failures and resuming.** Each statement commits on its own, so a
failure part-way leaves the earlier statements committed. `insert()` then
throws `trino::InsertException`:

| Method | Meaning |
|---|---|
| `rowsInserted()` | Rows committed; resume from this input index. |
| `failedRow()`, `failedCount()` | The rows of the statement that failed. `failedCount()` is 0 for a problem found before sending. |
| `row()` | The input row at fault when known (a bad literal such as `Param::date("2026-13-45")`, a `RowSource` row of the wrong width, a row larger than `maxChars`); otherwise -1. |
| `outcomeUnknown()` | The connection failed, or the insert was cancelled, while a statement ran, so it may have committed. Check the table before resuming. |
| `queryError()` | The server's `QueryException`, if any. Its line and column refer to the generated `INSERT`. |
| `cancelled()` | The `CancelledException`, when `cancel()` or `queryTimeout` stopped the insert. `failedCount()` is 0 if it stopped between statements. |
| `result()` | The committed statements' `InsertResult`. |

```cpp
try {
    client.insert(table, columns, rows);
}
catch ( const trino::InsertException & ex ) {
    // e.g. "insert failed at rows 10-19 (10 rows committed): INVALID_LITERAL: ... (row 13)"
    if ( ! ex.outcomeUnknown() ) {
        // fix or drop rows[ex.row()], then send rows from ex.rowsInserted() on
    }
}
```

**Very large loads.** `INSERT ... VALUES` goes through the coordinator, so
at the rate above a million rows takes about 3 minutes. For much larger
loads, write files (e.g. Parquet) to object storage and load them with
`INSERT ... SELECT` or `CREATE TABLE ... AS SELECT` from an external
table, or register them with `iceberg::addFiles()`.

#### Table maintenance

`executeTableProcedure()` runs `ALTER TABLE <table> EXECUTE
<procedure>(<name> => <value>, ...) [WHERE ...]` and returns its metrics.
Table procedures can't take bound parameters, so the arguments are written
as `Param` literals; the table is quoted and the procedure name must be
`[A-Za-z_][A-Za-z0-9_]*`. `where` is put in the SQL unquoted, so it must be
trusted.

```cpp
trino::ProcedureResult p = client.executeTableProcedure(
    { "web", "events" }, "optimize", { { "file_size_threshold", "128MB" } });

// p.queryId -> Trino query ID
// p.metrics -> metric_name -> metric_value, e.g. { "rewritten_data_files_count": 10, ... }
// p.result  -> the full QueryResult
```

The `trino::iceberg` namespace wraps all eight Iceberg procedures. None of
them runs automatically; call them after loading, e.g. once a batch job
finishes:

| Function | Procedure | Metrics (Trino 484) |
|---|---|---|
| `optimize(client, table, { threshold, where })` | Compact small data files; `where` must filter on partition columns. | `rewritten_data_files_count`, `added_data_files_count`, `removed_delete_files_count` |
| `optimizeManifests(client, table)` | Rewrite the manifests into fewer files. | `rewritten_manifests_count`, `added_manifests_count`, ... |
| `expireSnapshots(client, table, "7d")` | Remove snapshots older than the threshold. | none |
| `removeOrphanFiles(client, table, "7d")` | Delete files no snapshot references. | `deleted_files_count`, `deleted_bytes`, ... |
| `dropExtendedStats(client, table)` | Drop the table's extended statistics. | `removed_statistics_count` |
| `rollbackToSnapshot(client, table, id)` | Make an earlier snapshot current. | none |
| `addFiles(client, table, location, format)` | Register existing data files (unpartitioned tables only). | |
| `addFilesFromTable(client, table, schema, source)` | Register a Hive table's files. | |

A typical sequence after a large load:

```cpp
namespace ice = trino::iceberg;

ice::optimize(client, table);              // compact the files each INSERT wrote
ice::optimizeManifests(client, table);
ice::expireSnapshots(client, table);       // server default retention, 7 days
ice::removeOrphanFiles(client, table);
```

**Retention.** `expireSnapshots()` and `removeOrphanFiles()` reject a
threshold below the catalog's minimum (7 days by default) with
`INVALID_PROCEDURE_ARGUMENT`. To use a shorter one, lower the minimum on
the client's session first; it stays in effect for later statements on
that client until reset:

```cpp
ice::setMinRetention(client, "1h");        // the client's catalog, or pass one
ice::expireSnapshots(client, table, "1h");
ice::removeOrphanFiles(client, table, "1h");
ice::resetMinRetention(client);
```

`setMinRetention()` sets `<catalog>.expire_snapshots_min_retention` and
`<catalog>.remove_orphan_files_min_retention` with `setSessionProperty()`.
Expiring snapshots limits how far back `rollbackToSnapshot()` and time
travel can go.

#### Client options

The last constructor argument, `trino::ClientOptions`, sets the transport
limits and how the client identifies itself. `setOptions()` changes them
later, from the next request on. Invalid values throw
`std::invalid_argument`.

```cpp
trino::ClientOptions opts;
opts.connectTimeout = std::chrono::seconds(5);
opts.queryTimeout   = std::chrono::minutes(10);
opts.source         = "nightly-load";               // shown in the Trino UI
opts.clientTags     = { "etl", "team-a" };          // for resource-group selectors
opts.timeZone       = "Asia/Tokyo";

trino::Client client(uri, "iceberg", "web", user, password, opts);
```

| Field | Default | Meaning |
|---|---|---|
| `connectTimeout` | 10 s | Connecting to the coordinator; 0 is libcurl's default (300 s). |
| `requestTimeout` | 60 s | One HTTP request; 0 for none, otherwise at least 2 s. |
| `queryTimeout` | none | One whole operation (`query()`, `execute()`, `insert()`, ...), including queueing, paging and retries. |
| `retry` | 100 ms to 2 s, 60 s | `RetryPolicy`: the first and largest delay between retries, and the time spent retrying one request (0 disables retries). |
| `source` | `trino-cpp` | `X-Trino-Source`; resource-group selectors may match on it. |
| `clientTags`, `clientInfo`, `traceToken` | none | Sent as headers; visible in the query info. A tag may not be empty or contain `,`. |
| `timeZone`, `language` | none | The session time zone (`current_timezone()`) and language. An unknown zone fails the next statement with `NOT_SUPPORTED`. |
| `parametricDatetime` | off | Return `time` and `timestamp` text at the column's precision (`2026-01-02 03:04:05.123456` for `timestamp(6)`) instead of rounded to milliseconds. Column types then carry their precision. |

No value may contain CR, LF or NUL.

#### Timeouts and cancellation

`cancel()` stops the running operation. It may be called from another
thread or from a signal handler; with nothing running it does nothing.
The operation cancels its statement on the server and throws
`trino::CancelledException`. `ClientOptions::queryTimeout` does the same
when the time runs out:

```cpp
std::thread watchdog([&] {
    std::this_thread::sleep_for(std::chrono::seconds(30));
    client.cancel();
});

try {
    client.query(sql, handler);
}
catch ( const trino::CancelledException & ex ) {
    // ex.reason()    -> Requested (cancel()) or Timeout (queryTimeout)
    // ex.queryId()   -> the statement stopped; empty if none was created yet
    // ex.confirmed() -> true: it didn't complete
}
```

- Cancelling takes about 0.1–1 s: the client waits for the request in
  flight, sends `DELETE`, then reads the query's final state.
- `confirmed()` is false when the statement may have completed: it
  finished before the cancel arrived, the cancel interrupted its
  submission, or it was a write. Trino can commit a write (e.g. an
  Iceberg `INSERT`) and still report it cancelled, so a cancelled write
  is never confirmed; check the table instead.
- A cancelled `insert()` throws `InsertException` with `cancelled()` set;
  stopped between statements, everything before `rowsInserted()` is
  committed and nothing after it.
- `queryTimeout` is measured on the client. For a limit the server
  enforces, set the `query_max_run_time` session property; exceeding it
  fails with `EXCEEDED_TIME_LIMIT`.

#### Exceptions

| Exception | Raised when |
|---|---|
| `trino::TrinoException` | Base class; thrown directly on libcurl or HTTP failure. |
| `trino::QueryException` | Trino reported the query failed (syntax error, missing table, permission denied, ...). |
| `trino::ProtocolException` | A response couldn't be understood (invalid JSON, bad field, row/column mismatch), or a statement changed client state that isn't supported yet. |
| `trino::ValueError` | A `Value` couldn't be converted to the requested type. |
| `trino::InsertException` | `insert()` stopped part-way; reports what was committed (derives from `TrinoException`). |
| `trino::CancelledException` | `cancel()` or `queryTimeout` stopped an operation (derives from `TrinoException`). |

#### Raw JSON

`selectAll(table, limit)` and `select(sql)` are still available. They
return every response page joined into one JSON array string, and now
throw `QueryException` when the query fails.

`selectAll(table, limit)` puts `table` into the SQL unquoted, so only pass
trusted names. For names from user input, pass the parts instead; each is
quoted with `trino::quoteIdentifier()`:

```cpp
std::string json = client.selectAll({ "hive", "web", tableName }, 100);
```
