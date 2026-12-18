# trino-cpp Roadmap

Planning document for the next round of usability features in the
`trino-query` library. Each item will get its own design doc before
implementation.

---

## Current State

`trino::Client` (`include/trino-query.h`, `src/trino-query.cpp`) provides:

| API | Behavior |
|---|---|
| `Client::Version` | Static library version string (`"0.1.4"`, hand-synced with `CMakeLists.txt`). |
| `selectAll(table, limit)` | Builds `SELECT * FROM <table> [LIMIT n]` and calls `Select()`. |
| `Select(sql)` | POSTs to `/v1/statement`, follows every `nextUri`, and returns all raw response pages joined into one JSON array string. |

Transport details:
- A new CURL handle is created for every request.
- HTTP 503 is retried in `fetchNext()` up to 60 times at 100 ms intervals (about 6 s), then the query fails.
- No connect or request timeouts are set.
- Basic auth is used when a password is provided.

Not supported yet: result parsing, Trino query-error detection, parameter
binding, DML/DDL helpers, bulk writes, cancellation, and session properties.

---

## Roadmap

Items are listed in suggested implementation order.

```mermaid
graph TD
    A[1. Structured results and errors] --> B[2. execute for DML/DDL]
    A --> C[3. Prepared statements and escaping]
    B --> D[4. Bulk insert]
    C --> D
    E[5. Session, timeouts, cancel]
```

Item 5 doesn't depend on the others and can be scheduled at any point.

### 1. Structured results and query error detection

**Goal:** return parsed, typed results instead of raw JSON, and fail loudly
when a query fails.

- Add a `QueryResult` with `columns` (name, Trino type) and `rows`, with
  explicit NULL handling.
- Add a streaming mode: a per-page or per-row callback (or an iterator) so
  large results don't have to be held in memory.
- Detect the `error` object in responses and throw a richer exception that
  includes `errorName`, `errorCode`, `message`, and `queryId`.
- Keep the raw-JSON `Select()` for callers that want it, or deprecate it.

**Why first:** Trino reports query failures (syntax errors, missing tables,
permission errors) with HTTP 200 and an `error` object in the body. Today
`Select()` returns those responses as if the query succeeded. Every later
item also depends on parsing responses.

**Design doc:** [`design-structured-results.md`](design-structured-results.md)

**JSON library:** use our own `tcajson` (`../tcajson`; memory file
`~/.agents/memory/tcajson.md`). It replaces the hand-rolled
`extractStringField()` helper. Decided:
- **Integer precision:** `tcajson` parses every number as a `double`, so
  integers above 2^53 lose precision (tcajson known limitation #1). Trino
  sends `BIGINT` as a JSON number. **Decision:** fix this upstream in
  `tcajson` first. Item 1 is blocked on that release.
- **Build integration:** **Decision:** find `tcajson` under
  `$TCAMAKE_PREFIX` (headers in `include/tcajson/`, library in `lib/`).
  tcmake's built-in `tcmake_require(TCAJSON)` only searches sibling folders
  and `/usr/include/tcajson`, so `CMakeLists.txt` needs its own lookup.
- **Container image:** **Decision:** build on
  `ghcr.io/tcarland/tcalibcore` (based on `tcanetpp`, includes `tcajson`).
  The `Containerfile` now uses `tcalibcore:v26.12.05`. It needs a newer tag
  once the `tcajson` fix is released.
- **Type handling:** `DECIMAL`, `DATE`, `TIMESTAMP` and similar types arrive
  as JSON strings, so `QueryResult` carries the Trino type name for each
  column.
- **Header standard:** `tcajson` public headers are C++11-compatible, so they
  work under our C++17 build.

### 2. `execute()` for DML and DDL

**Goal:** a method for `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE`, and
`DROP` that returns `updateType` and `updateCount` from the final response
instead of a result set. Bulk insert (item 4) builds on this.

### 3. Prepared statements and parameter binding

**Goal:** safe, reusable parameterized queries.

- Support `PREPARE name FROM ...` and `EXECUTE name USING ...`.
- Track prepared statements client-side and send them on each request via
  the `X-Trino-Prepared-Statement` header. Trino's REST protocol is
  stateless, and the server returns `X-Trino-Added-Prepare` /
  `X-Trino-Deallocated-Prepare` response headers that the client must apply.
- Add a value-to-SQL-literal helper that escapes strings, dates/timestamps,
  decimals, booleans and NULL.
- Quote identifiers safely.

**Why:** this removes SQL-injection risk. `selectAll()` currently
concatenates the table name straight into the SQL. The escaping helper is
also needed for bulk insert.

### 4. Bulk insert

**Goal:** something like
`insertBatch(table, columns, rows, batchSize = 1000)`.

- Split rows into multi-row
  `INSERT INTO t (cols) VALUES (...), (...)` statements, using item 3's
  escaping.
- Return the total `updateCount`, and report which batch failed.
- Optional: a `std::function` row source for streaming input, plus
  `insertSelect()` / CTAS (`CREATE TABLE ... AS SELECT`) helpers.

**Caveat:** `INSERT ... VALUES` through the coordinator is slow for very
large loads. Document batch size as the tuning knob, and recommend the usual
approach for millions of rows: write files to object storage, then run
`INSERT ... SELECT` or CTAS from an external table.

### 5. Session control, timeouts, and cancellation

- **Cancellation:** `cancel()` sends an HTTP DELETE to the current
  `nextUri`. Add a destructor or RAII guard so abandoned queries stop
  running on the cluster.
- **Timeouts and retry policy:** configurable connect/request timeouts and
  503 retry settings, replacing the hard-coded 60 × 100 ms.
- **Session settings:** session properties (`X-Trino-Session`), client tags
  and source (`X-Trino-Client-Tags`, `X-Trino-Source`), and switching
  catalog/schema at runtime.
- **Connection reuse:** keep one CURL handle per `Client` instead of
  creating one per request.
- **Transactions (optional, lower priority):** via
  `X-Trino-Transaction-Id`. Support depends on the connector.

---

## Other Issues Found

These are outside the roadmap but worth fixing along the way:

- **`make install` can delete another library's headers (fix first):**
  in `Makefile`, the `install` target mixes `TCMAKE_PREFIX` and
  `TCAMAKE_PREFIX`, and runs
  `rsync --delete include/ $(TCAMAKE_PREFIX)/include/tcanetpp/`. With
  `TCAMAKE_PREFIX` set, this replaces the installed tcanetpp headers with
  ours. It also creates `include/trinoquery` but never copies anything
  into it. **This is now urgent:** the `tcalibcore` image sets
  `TCAMAKE_PREFIX=/usr`, and the `Containerfile` runs `make install`, so
  building the image deletes `/usr/include/tcanetpp/` inside it.

- **README is out of date:**
  - The binary is `build/bin/trinoquery`, not `trino-query`.
  - The examples use the old positional URI/user/password-file arguments
    instead of `-u`, `-U`, `-P`.
  - The Public API section shows `selectAll()` returning
    `trino::QueryResult`, which doesn't exist yet (item 1).
- **Unimplemented `-q` option:** the README documents `-q/--query`, but
  `src/main.cpp` doesn't implement it.
- **Hand-synced version:** `Client::Version` is hard-coded and must be kept
  in sync with `project(... VERSION ...)` in `CMakeLists.txt`. Consider
  generating it from CMake.
