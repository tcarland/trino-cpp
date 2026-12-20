# trino-cpp Roadmap

Planning document for the next round of usability features in the
`trino-query` library. Each item will get its own design doc before
implementation.

---

## Current State

`trino::Client` (`include/trino-query.h`, `src/trino-query.cpp`) provides:

| API | Behavior |
|---|---|
| `Client::Version` | Static library version string, hand-synced with `CMakeLists.txt` and sent in the `User-Agent`. |
| `query(sql)` | Runs a statement and returns a parsed `QueryResult` (columns, rows of `Value`, update type/count). |
| `query(sql, handler)` | Same, but streams rows to a `RowHandler` instead of holding them in memory. |
| `execute(sql)` | Runs a DML/DDL statement to completion and returns an `ExecuteResult` (queryId, update type, optional count). |
| `query(sql, params [, handler])`, `execute(sql, params)` | Bind `?` parameters (`trino::Param`) via `EXECUTE IMMEDIATE` (Trino 418+). |
| `sqlLiteral()`, `quoteIdentifier()` | Escaping helpers for values and identifiers. |
| `selectAll(table, limit)` | Builds `SELECT * FROM <table> [LIMIT n]` and calls `select()`. `table` must be trusted; the name-parts overload quotes each part. |
| `select(sql)` | Returns all raw response pages joined into one JSON array string (renamed from `Select()`). |
| `catalog()`, `schema()`, `sessionProperties()`, `preparedStatements()` | Current session state, updated by `USE` / `SET SESSION` / `RESET SESSION` / `PREPARE` / `DEALLOCATE PREPARE`. |
| `setSessionProperty()`, `resetSessionProperty()` | Change session properties without running SQL. |
| `insert(table, columns, rows or RowSource, options)` | Multi-row `INSERT ... VALUES` in batches bounded by `maxRows` / `maxChars`; `InsertException` reports what was committed. |
| `executeTableProcedure()`, `trino::iceberg::*` | `ALTER TABLE ... EXECUTE` with metrics; wrappers for the eight Iceberg procedures and `setMinRetention()`. |
| `ClientOptions`, `options()`, `setOptions()` | Timeouts, retry policy, and identification headers (source, tags, client info, trace token, time zone, language, `parametricDatetime`). |
| `cancel()`, `CancelledException` | Stop the running operation from any thread or a signal handler; `queryTimeout` does the same on a deadline. |
| `transactionId()` | The open transaction after `START TRANSACTION`, until `COMMIT` / `ROLLBACK`. |

All methods throw `QueryException` when Trino reports a query error,
strip a trailing `;`, and apply `USE`, session, prepared-statement and
transaction changes. Other state-changing statements (`SET ROLE`,
`SET PATH`, ...) throw `ProtocolException`.

Transport details:
- One libcurl handle per `Client`, so connections are reused.
- Connect timeout 10 s and request timeout 60 s by default; an optional
  `queryTimeout` for a whole operation.
- Retries with backoff (100 ms doubling to 2 s, up to 60 s per request):
  `GET` on 502/503/504 and connection errors, `POST` only on 503 or
  before anything was sent.
- Cancelling sends `DELETE <nextUri>` and confirms through
  `/v1/query/<id>`; a `RowHandler` stopping early also cancels.
- Basic auth is used when a password is provided; `User-Agent` is
  `trino-cpp/<version>`.

Not supported yet: `SET ROLE`, `SET PATH`, `SET SESSION AUTHORIZATION`,
and the `X-Presto-*` headers (not planned).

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

**Status: implemented** in 0.3.0 (tagged `v0.3.0`). See
[design §10 "As Built"](docs/design-structured-results.md#10-as-built).
Remaining: none. The real-server run was completed with item 2 (Trino
484), and the tcmake / tcamake registrations now pull in `tcajson`.

**Goal:** return parsed, typed results instead of raw JSON, and fail loudly
when a query fails.

- Add a `QueryResult` with `columns` (name, Trino type) and `rows`, with
  explicit NULL handling.
- Add a streaming mode: a per-page or per-row callback (or an iterator) so
  large results don't have to be held in memory.
- Detect the `error` object in responses and throw a richer exception that
  includes `errorName`, `errorCode`, `message`, and `queryId`.
- Keep the raw-JSON `Select()` for callers that want it, or deprecate it.
  (Kept, renamed to `select()`.)

**Why first:** Trino reports query failures (syntax errors, missing tables,
permission errors) with HTTP 200 and an `error` object in the body. Today
`Select()` returns those responses as if the query succeeded. Every later
item also depends on parsing responses.

**Design doc:** [`design-structured-results.md`](docs/design-structured-results.md)

**JSON library:** use our own `tcajson` (`../tcajson`; memory file
`~/.agents/memory/tcajson.md`). It replaced the hand-rolled
`extractStringField()` helper. Decided:
- **Integer precision:** fixed upstream in `tcajson` 2.8.0. `JsonNumber`
  keeps the exact number text, so `BIGINT` values above 2^53 round-trip
  exactly. `CMakeLists.txt` requires tcajson >= 2.8.0.
- **Build integration:** find `tcajson` under `$TCMAKE_PREFIX` (headers in
  `include/tcajson/`, library in `lib/`). The tca projects use the
  `TCMAKE_` variable names throughout. tcmake's built-in
  `tcmake_require(TCAJSON)` only searches sibling folders and
  `/usr/include/tcajson`, so `CMakeLists.txt` does its own lookup.
- **Container image:** `ghcr.io/tcarland/tcalibcore:v26.12.18` (based on
  `tcanetpp`, includes `tcajson` 2.8.0 under `/usr`). The `Containerfile`
  sets `TCMAKE_PREFIX=/usr`, and CI runs `make && make test`.
- **Type handling:** `DECIMAL`, `DATE`, `TIMESTAMP` and similar types arrive
  as JSON strings, so `QueryResult` carries the Trino type name for each
  column.
- **Header standard:** `tcajson` public headers are C++11-compatible, so they
  work under our C++17 build.

### 2. `execute()` for DML and DDL

**Goal:** a method for `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE`, and
`DROP` that returns `updateType` and `updateCount` from the final response
instead of a result set. Bulk insert (item 4) builds on this. `QueryResult`
already captures `updateType` and `updateCount` (item 1).

**Status: implemented and verified** in 0.4.0 / 0.4.1 (tagged `v0.4.1`). The integration checklist
([design §7](docs/design-execute.md#7-testing)) passed against Trino 484
using the opt-in `test/trino-integration-test.cpp`, which also covered
item 1's real-server run. Findings are in design §8 step 6.

**Design doc:** [`design-execute.md`](docs/design-execute.md). It also covers
capturing response headers so that `USE` and `SET SESSION` / `RESET
SESSION` take effect, stripping a trailing `;`, and failing loudly on the
session statements (`PREPARE`, `START TRANSACTION`, ...) that items 3
and 5 will implement.

### 3. Prepared statements and parameter binding

**Goal:** safe, reusable parameterized queries.

**Status: implemented and verified** in 0.5.0 (tagged `v0.5.0`). **Design doc:**
[`design-prepared-statements.md`](docs/design-prepared-statements.md).
Probing Trino 484 changed the plan: `query(sql, params)` binds `?`
parameters with a single `EXECUTE IMMEDIATE ... USING` request (Trino 418
and later), so the server finds the placeholders and no client state is
needed. The prepared-statement headers below are still implemented, so
SQL-level `PREPARE` / `EXECUTE` work. The integration checklist
([design §7](docs/design-prepared-statements.md#7-testing)) passed against
Trino 484 (172/172 checks, also under ASan/UBSan).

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

### 4. Bulk insert and table maintenance

**Status: implemented and verified** in 0.5.1 (tagged `v0.5.1`). The integration checklist
([design §7](docs/design-bulk-insert.md#7-testing)) passed against Trino
484 (270/270 checks, also under ASan/UBSan). The success path of
`addFiles` / `addFilesFromTable` is untested: the test server has no
importable files or Hive table.
**Design doc:** [`design-bulk-insert.md`](docs/design-bulk-insert.md).
Probing Trino 484 showed a fixed cost of about 0.4 s per `INSERT` on
Iceberg (one commit each), so batches should be as large as Trino's
1,000,000-character statement limit allows; the design uses 10,000 rows
per statement rather than 1,000.

**Goal:** `insert(table, columns, rows, options)`.

- Split rows into multi-row
  `INSERT INTO t (cols) VALUES (...), (...)` statements, using item 3's
  escaping, bounded by `maxRows` and `maxChars`.
- Accept a vector of rows or a `std::function` row source for streaming
  input, with an optional `onBatch` progress callback.
- Return the total row count; on failure, throw `InsertException` reporting
  the rows already committed and the failing row where Trino gives one.
- `insertSelect()` / CTAS helpers are left out for now.
- Table maintenance, run manually after loads: a generic
  `ALTER TABLE ... EXECUTE` method plus helpers for all eight Iceberg
  table procedures, and `iceberg::setMinRetention()` for short
  retention thresholds.

**Caveat:** `INSERT ... VALUES` through the coordinator is slow for very
large loads (about 5,700 rows/s on the test server). The README documents
batch size as the tuning knob, and recommends the usual
approach for millions of rows: write files to object storage, then run
`INSERT ... SELECT` or CTAS from an external table.

### 5. Session control, timeouts, and cancellation

**Status: implemented and verified** on branch `tca060`, for 0.6.0
(version bump pending). The integration checklist
([design §7](docs/design-session-control.md#7-testing)) passed against
Trino 484 (326/326 checks under ASan/UBSan; unit tests also under TSan).
**Design doc:** [`design-session-control.md`](docs/design-session-control.md).
Probing Trino 484 showed that a cancel is `DELETE <nextUri>` and that
reusing one connection is about 4–5× faster for short queries over HTTPS.
Transactions work once the client sends `X-Trino-Transaction-Id`, but the
Iceberg catalog rejects writes inside them. The integration run also
found that Trino can commit an Iceberg `INSERT` and still report it
`USER_CANCELED`, so a cancelled write is never reported as confirmed
([design §3.1](docs/design-session-control.md#31-cancellation)).

- **Cancellation:** `cancel()` sends an HTTP DELETE to the current
  `nextUri`. A scope guard cancels the statement on every early exit
  (exception, timeout, `RowHandler` returning `false`).
- **Timeouts and retry policy:** configurable connect/request timeouts and
  503 retry settings, replacing the hard-coded 60 × 100 ms.
- **Session settings:** client tags and source (`X-Trino-Client-Tags`,
  `X-Trino-Source`). Session properties (`SET SESSION`,
  `X-Trino-Session`) and `USE` catalog/schema switching moved to item 2.
- **Connection reuse:** keep one CURL handle per `Client` instead of
  creating one per request.
- **Transactions:** via `X-Trino-Transaction-Id`, tracked in
  `transactionId()`. Support depends on the connector.
- **Datetime precision:** send `X-Trino-Client-Capabilities:
  PARAMETRIC_DATETIME` so `time` / `timestamp` results keep their full
  precision instead of being rounded to milliseconds (found in item 3's
  integration run). Opt-in (`ClientOptions::parametricDatetime`), so
  existing result text is unchanged.
- **CLI:** `trinoquery -t <seconds>` and Ctrl-C cancel the query on the
  server.

---

## Other Issues Found

These are outside the roadmap but worth fixing along the way:

- ~~**`make install` can delete another library's headers.**~~ Fixed: the
  `install` target now uses only `TCMAKE_PREFIX` and installs our headers
  to `$(TCMAKE_PREFIX)/include/trinoquery/`.
- ~~**`make install` with the default prefix.**~~ Fixed: there's no
  default `TCMAKE_PREFIX`; `make install` stops with a message when it's
  unset or points at the source tree, and `make help` describes
  `TCMAKE_PREFIX`.
- ~~**README is out of date.**~~ Updated with item 1.
- ~~**Unimplemented `-q` option.**~~ `src/main.cpp` implements `-q/--query`.
- ~~**`getopt_long` result stored in `char`.**~~ Fixed: `optChar` is an
  `int`, compared with `-1`.
- ~~**Downstream link failure.**~~ Fixed in tcmake (`DEPENDS TCAJSON
  LIBCURL` on the `trinocpp` registration) and tcamake (`NEED_TRINOCPP`
  links `-ltrino-query -ltcajson -lcurl` and uses `include/trinoquery`).
- ~~**Command-line `make` fails after a failed configure.**~~ Fixed:
  `tcmake_build.sh` re-configures when the build directory has no
  generated build system, and no longer uses `TCMAKE_PROJECT` (the
  workspace root) as the source directory. `CMakeLists.txt` falls back to
  a built sibling `../tcajson` when it isn't installed.
- **Hand-synced version:** `Client::Version` is hard-coded and must be kept
  in sync with `project(... VERSION ...)` in `CMakeLists.txt`. Consider
  generating it from CMake.
