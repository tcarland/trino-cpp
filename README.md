# trino-cpp

A C++ library for querying [Trino](https://trino.io) via its HTTP REST
API using **libcurl** for transport.

There is no official C++ driver for Trino; this project demonstrates how to
speak the Trino REST protocol directly and can serve as a starting point for
embedding Trino queries in a C++ application.

---

## Requirements

| Dependency | Version | Notes |
|---|---|---|
| C++ compiler | GCC 9 / Clang 9 / MSVC 2019+ | |
| CMake | 3.14+ | |
| libcurl | any recent | `libcurl-dev` (Debian/Ubuntu) or `libcurl-devel` (RHEL/Fedora) |
| tcajson | 2.8.0+ | Installed under `$TCMAKE_PREFIX` (`include/tcajson/`, `lib/`) |
| tcmake | | Expected at `../tcmake` (or set `TCMAKE_HOME`) |

`CMakeLists.txt` looks for `tcajson/JSON.h` and `libtcajson` under
`TCMAKE_PREFIX` (CMake cache variable or environment variable) and fails at
configure time if tcajson is missing or older than 2.8.0. tcajson 2.8.0 is
required for lossless `BIGINT` handling. The `ghcr.io/tcarland/tcalibcore`
container image already provides it under `/usr`.

---

## Build

```bash
export TCMAKE_PREFIX=/usr/local     # where tcajson is installed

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
scratch tables named `trinocpp_it_*` in `TRINO_CATALOG`.`TRINO_SCHEMA`
(default `iceberg.default`), which must be writable:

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
Usage: ./build/bin/trinoquery [-u:U:P:j] <catalog> <schema> <table> [limit]
       ./build/bin/trinoquery [-u:U:P:j] -q <query> <catalog> <schema>
  -h | --help           :  Show usage info and exit.
  -u | --uri    <uri>   :  Trino coordinator base URI  (e.g. http://localhost:8080)
  -U | --user   <name>  :  Username for basic authentication. Default: trino
  -P | --pwfile <file>  :  Path to file containing the password. Default: .trino_password
  -q | --query  <stmt>  :  Execute custom SQL query instead of SELECT * FROM <table>
  -j | --json           :  Print the raw Trino response pages instead of a table
   catalog              :  Trino catalog name
   schema               :  Trino schema / database name
   table                :  Table to query (SELECT * FROM <table>)
   limit                :  Optional maximum number of rows to return
```

### Examples

`-u` is required. The password file must exist and be non-empty.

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
        alt server busy
            Trino-->>App: 503 Service Unavailable
            Note over App: wait 100 ms, retry same URI
        else data available
            Trino-->>App: 200 OK  {columns?, data?, nextUri?}
        end
    end
```

### Request headers

| Header | Purpose |
|---|---|
| `X-Trino-User` | User identity (required) |
| `X-Trino-Catalog` | Current catalog (constructor value, updated by `USE`) |
| `X-Trino-Schema` | Current schema (constructor value, updated by `USE`) |
| `X-Trino-Session` | One per session property, `name=value` with the value URL-encoded |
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
│   └── main.cpp               # trinoquery CLI / table printer
└── test/
    ├── trino-protocol-test.cpp     # Unit tests on recorded responses (make test)
    └── trino-integration-test.cpp  # Live-server tests (opt-in via TRINO_URI)
```


### Public API

Call `curl_global_init()` once at program start (and
`curl_global_cleanup()` at exit) before using `trino::Client`.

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

Stopping early does not cancel the query on the server; Trino abandons it
once the client stops polling.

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

#### Session state

Every method (`query()`, `execute()`, `select()`) applies `USE`,
`SET SESSION` and `RESET SESSION` to the client once the statement
succeeds, and sends the state with later statements:

```cpp
client.execute("USE tpch.tiny");
client.execute("SET SESSION query_max_run_time = '10m'");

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

Transactions aren't supported yet either. Because the client doesn't
announce transaction support, Trino itself rejects `START TRANSACTION`
with a `trino::QueryException` (`INCOMPATIBLE_CLIENT`) and never opens
one. Each statement runs in its own auto-commit transaction.

A single trailing `;` (plus surrounding whitespace) is stripped from every
statement before it is sent, since Trino rejects it.

#### Exceptions

| Exception | Raised when |
|---|---|
| `trino::TrinoException` | Base class; thrown directly on libcurl or HTTP failure. |
| `trino::QueryException` | Trino reported the query failed (syntax error, missing table, permission denied, ...). |
| `trino::ProtocolException` | A response couldn't be understood (invalid JSON, bad field, row/column mismatch), or a statement changed client state that isn't supported yet. |
| `trino::ValueError` | A `Value` couldn't be converted to the requested type. |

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
