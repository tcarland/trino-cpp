# Design: `execute()` for DML and DDL

Roadmap item 2 ([`roadmap.md`](../roadmap.md)). Builds on item 1
([`design-structured-results.md`](design-structured-results.md)).

| | |
|---|---|
| Status | Implemented and verified against Trino 484 (rollout steps 1-7 done) |
| Target version | 0.4.0 (branch `tca040`; `CMakeLists.txt` and `Client::Version` bumped) |
| Requires | Item 1 (`runQuery()`, `detail::parsePage()`, `QueryResult::updateType` / `updateCount`) |

---

## 1. Problem

`query()` runs any statement, but for statements that change data or
schema it returns the wrong shape of result:

1. **The outcome is hidden in a result set.** `INSERT`, `UPDATE`,
   `DELETE`, `MERGE`, and CTAS return a one-row result with a single
   `rows bigint` column. DDL (`CREATE`, `DROP`, `ALTER`, ...) returns an
   `updateType` with no columns, or on older servers a placeholder
   `result boolean` column holding `true` (see §3). Callers have to know
   this to find the affected-row count, and our CLI printed these results
   as tables.
2. **No intent in the API.** There's no single call that means "run this
   statement, wait until it finishes, and tell me what changed". Item 4
   (bulk insert) needs exactly that call.
3. **Session-changing statements silently do nothing.** `USE`,
   `SET SESSION`, `PREPARE`, `START TRANSACTION` and similar statements
   work by having the server send response headers (e.g.
   `X-Trino-Set-Schema`). The client is expected to apply these and send
   them back on later requests. The transport currently ignores all
   response headers, so `query("USE hive.web")` succeeds but later queries
   still run against the old schema. This already affects `query()`, and
   `execute()` would make it more likely, because users will naturally
   run `USE` through it.

## 2. Goals and Non-Goals

**Goals**
- Add `Client::execute(sql)`, returning the update type and affected-row
  count of a single statement.
- Always run the statement to completion. Never stop polling early (see
  §5.2).
- Capture response headers in the transport. Apply `USE` (catalog and
  schema) and `SET SESSION` / `RESET SESSION` for every method, not just
  `execute()`.
- Never silently ignore a session-changing statement we can't apply yet
  (see §5.5).
- Strip a trailing `;` from statement text (§5.7).
- Print update results properly in the CLI.

**Non-goals** (other roadmap items)
- Parameter binding and `PREPARE` / `EXECUTE ... USING` (item 3).
- Batching and multi-row `INSERT` generation (item 4).
- Transactions, roles, `SET PATH`, session authorization, cancellation
  and timeouts (item 5). This design only detects these statements.
- Multi-statement scripts. Trino accepts one statement per request.

## 3. Trino Behavior

What the coordinator sends for non-query statements. The draft of this
table came from Trino's `Query.java` result handling. It has since been
confirmed against Trino 484 with the Iceberg connector
(`test/trino-integration-test.cpp`, §7); the DDL and session-statement rows
were corrected as a result.

| Statement | `updateType` | `columns` / `data` | `updateCount` |
|---|---|---|---|
| `INSERT`, CTAS | `"INSERT"`, `"CREATE TABLE"` | `rows bigint` / `[[N]]` | `N` |
| `UPDATE`, `DELETE`, `MERGE` | `"UPDATE"`, `"DELETE"`, `"MERGE"` | `rows bigint` / `[[N]]`, or `[[null]]` | `N` (Iceberg reports it, including 0), or absent if the connector can't count |
| `CREATE` / `DROP` / `ALTER` / `COMMENT` / `GRANT` ... | e.g. `"CREATE TABLE"`, `"DROP TABLE"`, `"ADD COLUMN"`, `"COMMENT"` | none: `"columns": []`, no `data` | absent |
| `USE`, `SET SESSION`, `PREPARE` ... | e.g. `"USE"`, `"SET SESSION"`, `"RESET SESSION"` | none, as above | absent, plus state headers (§5.3) |
| `START TRANSACTION` | n/a | n/a | Rejected by the server (`INCOMPATIBLE_CLIENT`, §5.5) |
| `SELECT`, `SHOW`, `DESCRIBE`, `EXPLAIN` | absent | real result | absent |

Notes:
- The coordinator derives `updateCount` from the first row of the single
  `rows bigint` column, on the page that carries that data. Our
  `parsePage()` already reads it from any page, and `applyPage()` keeps
  the last value it saw.
- `updateCount` is optional. Some connectors report no count for row-level
  `DELETE` / `UPDATE`, and DDL never has one.
- `ALTER TABLE` reports the specific operation (`"ADD COLUMN"`), not
  `"ALTER TABLE"`.
- The `result boolean` placeholder column that older Trino versions sent
  for DDL was not seen on 484. Both forms are handled: neither has an
  `updateCount`, and `execute()` ignores columns.
- Trino rejects a trailing `;` in the statement text. We strip it (§5.7).

## 4. Public API

### 4.1 ExecuteResult

```cpp
/** The outcome of a statement run with Client::execute(). **/
struct ExecuteResult {
    std::string                  queryId;
    std::optional<std::string>   updateType;   // e.g. "INSERT", "CREATE TABLE"; nullopt for queries
    std::optional<int64_t>       updateCount;  // rows affected, when the connector reports it
};
```

- `updateType` is `std::optional` to match `QueryResult`.
- `updateCount` stays optional and is never defaulted to 0. "Zero rows
  affected" and "count unknown" are different answers.

**Alternative considered:** returning `QueryResult` with `rows` left
empty. That's less code, but the placeholder `columns` would leak into
the result and callers couldn't tell from the type which fields matter. A
three-field struct documents the intent. `QueryResult` keeps its own
`updateType` / `updateCount` for callers that use `query()` for
everything.

### 4.2 Client::execute

```cpp
/**
 * Execute a statement that doesn't return rows (INSERT, UPDATE, DELETE,
 * MERGE, CREATE, DROP, ALTER, USE, ...) and wait for it to finish.
 *
 * Every response page is consumed so the statement runs to completion.
 * Rows returned by the statement are discarded without being converted,
 * so use query() for SELECT, SHOW, and similar statements.
 *
 * @param sql    One SQL statement. A trailing ';' is stripped.
 * @return       Query ID, update type, and affected-row count when reported.
 * @throws QueryException    if Trino reports that the statement failed.
 * @throws ProtocolException if a response can't be understood, or the
 *                           statement changes session state that this
 *                           client can't apply yet (see §5.5).
 * @throws TrinoException    on transport or HTTP failure.
 */
ExecuteResult  execute ( const std::string & sql );
```

**`execute()` on a SELECT is allowed.** It drains the rows and returns a
result with `updateType == nullopt`. We can't reject it up front without
parsing SQL, and Trino only reports the statement kind after it has
started. Callers who care can check `updateType`.

### 4.3 Session accessors

`USE`, `SET SESSION` and `RESET SESSION` now change client state (§5.3,
§5.4), so add access to it:

```cpp
const std::string &  catalog() const { return catalog_; }
const std::string &  schema()  const { return schema_; }

/** Session properties sent with every statement (X-Trino-Session). **/
const std::map<std::string, std::string> &  sessionProperties() const;

/** Same effect as SET SESSION name = 'value', without a round trip. The
  * property isn't validated until the next statement is submitted; Trino
  * then fails that statement if the name or value is invalid.
  * @throws std::invalid_argument if `name` isn't [A-Za-z0-9_.]+
 **/
void  setSessionProperty   ( const std::string & name, const std::string & value );

/** Same effect as RESET SESSION name. No-op if the property isn't set. **/
void  resetSessionProperty ( const std::string & name );
```

The setters are pulled forward from item 5. They cost almost nothing once
the map exists, and let callers configure a client without running SQL.

## 5. Internal Design

### 5.1 execute() on top of runQuery()

No new paging code. `execute()` reuses the item 1 loop and skips row
conversion:

```cpp
ExecuteResult
Client::execute ( const std::string & sql )
{
    QueryResult meta;

    runQuery(sql, false, [&meta] ( const std::string &, detail::Page & page ) {
        return detail::applyPage(meta, page, nullptr);
    });

    return ExecuteResult{ meta.queryId, meta.updateType, meta.updateCount };
}
```

With `withRows = false`, `parsePage()` still reads `id`, `error`,
`nextUri`, `updateType` and `updateCount`, which is everything
`execute()` needs.

### 5.2 Always drain

The `onPage` callback never returns `false`. If a client stops polling,
Trino abandons the query after `query.client.timeout`. For a write, that
can mean a failed or partially applied statement. Item 5 adds a real
cancel. Until then, `execute()` only stops early when an exception is
thrown, and the doc comment says so.

### 5.3 Response header capture

**Transport.** `submitQuery()` and `fetchNext()` install a
`CURLOPT_HEADERFUNCTION` that collects header lines into a
`std::vector<std::string>`:
- The vector is cleared whenever a new status line (`HTTP/...`) arrives,
  so only headers from the final response are kept (e.g. not those from a
  `100 Continue`).
- It is also cleared on each 503 retry.
- The line handling (strip CRLF, reset on a status line, skip the blank
  terminator, join obsolete folded lines) is a pure function,
  `detail::collectHeaderLine()`, so it can be unit-tested without a
  server.
- Both functions return `detail::HttpResponse` instead of a bare string.
  It's defined in `src/trino-protocol.h` and forward-declared in the
  public header, like `detail::Page`, because the private method
  declarations name it:

```cpp
// src/trino-protocol.h
struct HttpResponse {
    std::string               body;
    std::vector<std::string>  headers;   // "Name: value" lines of the final response, CRLF stripped
};
```

**Parsing (testable, in `src/trino-protocol.*`).**

```cpp
namespace detail {

/** Client-state changes requested by the server via response headers. **/
struct SessionUpdate {
    std::optional<std::string>          setCatalog;      // X-Trino-Set-Catalog
    std::optional<std::string>          setSchema;       // X-Trino-Set-Schema
    std::map<std::string, std::string>  setSession;      // X-Trino-Set-Session (values decoded)
    std::vector<std::string>            clearSession;    // X-Trino-Clear-Session
    std::vector<std::string>            unsupported;     // names of other state headers seen
};

/** Fold one raw header line into `update`. Header names are matched
  * case-insensitively; values are trimmed. Unrelated headers are ignored.
 **/
void  applyHeader ( SessionUpdate & update, const std::string & line );

}
```

The state headers Trino can send:

| Header | Statement | Handled in |
|---|---|---|
| `X-Trino-Set-Catalog`, `X-Trino-Set-Schema` | `USE` | **item 2 (this design)** |
| `X-Trino-Set-Session`, `X-Trino-Clear-Session` | `SET SESSION`, `RESET SESSION` | **item 2 (this design, §5.4)** |
| `X-Trino-Started-Transaction-Id`, `X-Trino-Clear-Transaction-Id` | `START TRANSACTION`, `COMMIT`, `ROLLBACK` | item 5 |
| `X-Trino-Set-Role` | `SET ROLE` | item 5 |
| `X-Trino-Set-Path` | `SET PATH` | item 5 |
| `X-Trino-Set-Authorization-User`, `X-Trino-Reset-Authorization-User` | `SET` / `RESET SESSION AUTHORIZATION` | item 5 |
| `X-Trino-Added-Prepare`, `X-Trino-Deallocated-Prepare` | `PREPARE`, `DEALLOCATE PREPARE` | item 3 |

**Applying.**
- `runQuery()` accumulates one `SessionUpdate` across all pages of a
  statement.
- When the statement finishes successfully, it applies `setCatalog` /
  `setSchema` to `catalog_` / `schema_`, and `setSession` /
  `clearSession` to `session_`.
- Nothing is applied if the statement fails, or if a `RowHandler` stops it
  early.
- `runQuery()` becomes non-`const`.

This lives in `runQuery()`, so `query()`, `select()` and `execute()` all
handle `USE` and `SET SESSION` the same way.

### 5.4 Session properties

The client keeps `std::map<std::string, std::string> session_` (name to
raw value).

**Request.** `submitQuery()` sends one header per property:

```
X-Trino-Session: query_max_run_time=1m
X-Trino-Session: hive.compression_codec=ZSTD
```

- Values are URL-encoded. The server URL-decodes them, so a `,`, `=`,
  `+`, `%` or space in a value must be escaped.
- Names are restricted to `[A-Za-z0-9_.]` (catalog properties are
  `catalog.name`), so they need no encoding and can't inject headers.
- Only the POST carries session headers. Trino binds the session when the
  query is created, so `nextUri` GETs don't need them.

**Response.**
- `X-Trino-Set-Session: name=value`: split on the first `=`, then
  URL-decode the value (`+` means space).
- `X-Trino-Clear-Session: name`: remove the property.
- A malformed `%` escape in a server value throws `ProtocolException`.

The encoding helpers are internal and unit-tested:

```cpp
namespace detail {
std::string  urlEncode ( const std::string & s );   // keeps A-Z a-z 0-9 - _ . * ; everything else %XX
std::string  urlDecode ( const std::string & s );   // %XX and '+'; throws ProtocolException on bad escapes
}
```

The kept set matches Java's `URLEncoder`, which is what the Trino server
and JDBC driver use.

### 5.5 Unsupported state changes

If `SessionUpdate::unsupported` isn't empty when the statement finishes,
`runQuery()` throws `ProtocolException`, e.g.:

> `START TRANSACTION` succeeded on the server, but this client can't apply
> `X-Trino-Started-Transaction-Id` yet (roadmap item 5); the change has no
> effect.

Reasoning:
- Today these statements report success while having no effect.
- Failing loudly matches item 1's "failed queries must not look
  successful" principle.
- For most of these statements, the server keeps no state of its own. The
  client was supposed to carry it, so nothing is left behind.
- The exception was expected to be `START TRANSACTION`, with Trino opening
  a transaction that would be left to time out. **Verified otherwise:**
  because we don't send `X-Trino-Transaction-Id`, Trino rejects
  `START TRANSACTION` up front with `QueryException`
  (`INCOMPATIBLE_CLIENT: Client does not support transactions`) and opens
  nothing. The `X-Trino-Started-Transaction-Id` handling stays as a
  fallback.

Items 3 and 5 move each header from `unsupported` into handled state.

### 5.6 CLI (`src/main.cpp`)

- `printTable()` checks `res.updateType` first. If it's set, it prints
  `INSERT: 3 row(s)` or `CREATE TABLE` instead of an empty table.
  This replaces the `columns.empty()` check alone, which doesn't match on
  servers that send the `result` placeholder column (kept as a fallback;
  Trino 484 sends no columns, see §3).
- No new flag. `-q` already accepts any statement, and the CLI keeps
  calling `query()`, so `SELECT` output doesn't change.

### 5.7 Trailing semicolon

`runQuery()` strips trailing whitespace, then at most one trailing `;`,
then trailing whitespace again, before submitting. This applies to every
method. Only one `;` is removed, so `SELECT 1;;` still reaches Trino and
fails there. We don't try to detect `;` inside a trailing comment or
string literal; that would need a SQL lexer.

## 6. Compatibility

- **Additive API:** `ExecuteResult`, `execute()`, `catalog()`, `schema()`,
  `sessionProperties()`, `setSessionProperty()`, and
  `resetSessionProperty()`.
- **Behavior change 1:** `USE` and `SET SESSION` / `RESET SESSION`
  through any method now change the client's state for later statements.
  This is a fix, but a program that relied on them having no effect will
  behave differently.
- **Behavior change 2:** statements in the "item 3" and "item 5" rows of
  §5.3 now throw instead of silently succeeding.
- **Behavior change 3:** a trailing `;` no longer causes a Trino syntax
  error.
- **No ABI promise:** `Client` gains a `session_` member. The library is
  static, so this isn't a concern.

## 7. Testing

**Unit tests** (`test/trino-protocol-test.cpp`, no server):
- `execute()`-style processing (`parsePage(withRows=false)` +
  `applyPage`) on recorded pages:
  - `INSERT` with `updateCount` on a later page than the first;
  - `DELETE` with no `updateCount`;
  - `CREATE TABLE` with the `result` placeholder, and `DROP TABLE` with
    `"columns": []` as Trino 484 sends it;
  - a `SELECT` (`updateType` stays empty);
  - `BIGINT`-max `updateCount`.
- `collectHeaderLine()`: CRLF stripping, reset on `HTTP/1.1 100` then
  `HTTP/1.1 200`, the blank terminator, and folded continuation lines.
- `applyHeader()`:
  - `USE catalog.schema` and `USE schema`;
  - `X-Trino-Set-Session` with an encoded value (`a%2Cb+c` -> `a,b c`),
    a value containing `=`, and an empty value;
  - `X-Trino-Clear-Session`;
  - header names in mixed case;
  - surrounding whitespace and a stray `\r`;
  - unrelated headers are ignored;
  - each unsupported header is recorded by name;
  - a header line without a colon.
- `urlEncode()` / `urlDecode()`: round trips, reserved characters, UTF-8
  bytes, and bad escapes (`%`, `%G1`).
- Trailing `;` stripping.

**Integration** (`test/trino-integration-test.cpp`, opt-in: skipped unless
`TRINO_URI` is set). The planned checklist assumed a local Trino with the
`memory` and `tpch` catalogs; the test was adapted to need only one
writable catalog (`TRINO_CATALOG` / `TRINO_SCHEMA`, default
`iceberg.default`) and generated data. It logs what the server returns for
each statement and covers:
- `CREATE TABLE`, `INSERT ... VALUES` (count 3), `INSERT` through
  `query()` (the `rows bigint` column), `UPDATE`, `MERGE`, `DELETE` with 1
  and 0 rows, CTAS (count 4), `ALTER TABLE ... ADD COLUMN`, `COMMENT`,
  `DROP TABLE`;
- a failing `INSERT` (type mismatch) throws `QueryException TYPE_MISMATCH`;
- `execute()` on a multi-page `SELECT` and on `SELECT 1;`;
- `USE catalog.schema`, `USE schema`, then an unqualified name; a failed
  `USE` changes nothing;
- `SET SESSION query_max_run_time = '1m'`, confirmed with `SHOW SESSION`,
  then `RESET SESSION`; the same for a catalog property;
- `setSessionProperty()` with a space, and with `,` and `=` (checked in
  the server's error message for the invalid value);
- `START TRANSACTION` fails; `PREPARE` throws `ProtocolException`
  (`X-Trino-Added-Prepare`);
- item 1's checklist: every value type, a 200,000-row multi-page result,
  a streamed early stop, and syntax / missing-table / runtime errors.

Scratch tables are named `trinocpp_it_<time>_<pid>` and dropped at the end.

**Hygiene:** warning-free with `-Wall -Wextra`; unit tests under
ASan/UBSan.

## 8. Rollout

1. ~~Add `HttpResponse`, `detail::collectHeaderLine()` and header capture
   to `submitQuery()` / `fetchNext()`.~~ Done. The header callback
   returns 0 (aborting the transfer) instead of letting an exception
   cross libcurl's C frames.
2. ~~Add `detail::SessionUpdate` / `applyHeader()` and
   `urlEncode()` / `urlDecode()`, with unit tests.~~ Done. Details beyond
   §5.3/§5.4:
   - `SessionUpdate::empty()` lets `runQuery()` skip work when nothing
     changed.
   - Within one statement, a later set or clear of the same property wins.
   - Unsupported headers are recorded once each, by canonical name.
   - `X-Trino-Set-Session` without `=` sets an empty value (same as the
     JDBC driver). An empty property name throws `ProtocolException`.
   - Only `X-Trino-*` headers are looked at. The `X-Presto-*` names sent
     by servers configured with an alternate header name aren't
     supported.
3. ~~In `runQuery()`: apply `USE` and session changes, send
   `X-Trino-Session`, throw on unsupported headers, and strip the
   trailing `;`. Add the session accessors and setters.~~ Done. Details:
   - Supported changes from a statement are applied before the
     `ProtocolException` for unsupported ones is thrown.
   - `applyHeader()` rejects any server-sent property name that fails
     `isValidSessionName()`, not just empty ones, because those names are
     sent back in our request headers.
   - `stripTrailingSemicolon()` and `isValidSessionName()` are `detail::`
     functions with unit tests.
   - Verified end to end against a throwaway fake coordinator:
     - `USE` and `SET` / `RESET SESSION` are applied, and the encoded
       `X-Trino-Session` headers reach the server;
     - no change is applied after a failure or an early stop;
     - a header on a later page is applied, including through `select()`;
     - `START TRANSACTION` throws;
     - a trailing `;` is stripped.
4. ~~Add `ExecuteResult` and `execute()`, plus the unit tests on recorded
   pages.~~ Done, as in §4.1, §4.2 and §5.1. `testExecutePages()` covers:
   - `INSERT` with the count on a later page;
   - `DELETE` with no count, and with a real 0;
   - DDL with the placeholder column;
   - a drained `SELECT`;
   - a `BIGINT`-max count;
   - a failed write.

   Verified against a throwaway fake coordinator: every `nextUri` page
   was fetched, and `USE` through `execute()` was applied.
5. ~~Update the CLI's `printTable()` (§5.6).~~ Done. It checks
   `updateType` first and keeps the `columns.empty()` check as a
   fallback. Checked against a fake coordinator: `INSERT: 3 row(s)`,
   `CREATE TABLE`, `DELETE` (no count), a normal `SELECT` table, and `-j`
   unchanged.
6. ~~Run the integration checklist (§7) against a real Trino, which also
   covers item 1's outstanding integration run.~~ Done against Trino 484
   (5 nodes, HTTPS + basic auth, Iceberg): 67/67 checks, also clean under
   ASan/UBSan. The CLI's `printTable()` was checked against the same
   server (`CREATE TABLE`, `INSERT: 2 row(s)`, `DELETE: 1 row(s)`, `USE`,
   `SET SESSION`). Findings:
   - DDL and session statements return no columns at all, not the
     `result boolean` placeholder (§3 corrected). No code change needed.
   - `START TRANSACTION` is rejected by the server, so no transaction is
     left open (§5.5 corrected).
   - `ALTER TABLE` reports e.g. `"ADD COLUMN"` as its `updateType`.
   - Iceberg reports `updateCount` for `UPDATE`, `MERGE` and `DELETE`,
     including 0.
   - Trino 484 bug, not ours: an invalid session value containing `%x`
     makes the server fail with `GENERIC_INTERNAL_ERROR` while formatting
     its own error message. The value itself arrives correctly decoded.
7. ~~Update the README (an `execute()` example, `USE` / `SET SESSION`
   behavior, and the unsupported-statement note), the roadmap, and bump
   the version to 0.4.0.~~ Done.

## 9. Decisions

The open questions from the draft, as resolved:

1. **Session statements:** implement `SET SESSION` / `RESET SESSION` now
   (§5.4). The remaining state statements throw (§5.5).
2. **Release:** 0.3.0 is tagged. Item 2 targets 0.4.0.
3. **Trailing semicolon:** strip it (§5.7).
4. **`executeUpdate()`:** skipped for now. Use
   `execute(sql).updateCount`.
