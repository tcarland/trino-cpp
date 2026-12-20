# Design: Session Control, Timeouts and Cancellation

Roadmap item 5 ([`roadmap.md`](../roadmap.md)). Builds on item 2
([`design-execute.md`](design-execute.md)), which added the response-header
handling and the list of state changes the client rejects (transactions
among them). It also touches item 4's `insert()`
([`design-bulk-insert.md`](design-bulk-insert.md)): a cancelled or timed-out
`INSERT` must still report exactly what was committed.

| | |
|---|---|
| Status | Implemented (decisions in §10; test results in §7.1), for 0.6.0 |
| Target version | 0.6.0, branch `tca060`; the version is bumped by the maintainer after step 7 |
| Requires | Items 2 and 4 |
| Verified against | Trino 484 behind an HTTPS proxy, Iceberg and Hive catalogs (probe results in §3) |

---

## 1. Problem

1. **A query can't be stopped.** There is no way to cancel a running
   statement, from the same thread or another. A `RowHandler` that
   returns `false`, or an exception thrown mid-query, just stops polling.
   The query keeps running on the cluster until Trino notices that the
   client has gone (`query.client.timeout`, 5 minutes by default).
2. **Nothing times out.** No connect or request timeout is set, so a
   coordinator that accepts a connection and never answers hangs the caller
   forever. There is no limit on a whole statement either.
3. **The retry policy is fixed and narrow.** `fetchNext()` retries HTTP 503
   60 times at 100 ms (about 6 s), then gives up. Errors that are just as
   safe to retry (a reset connection, or a 502/504 from a proxy in front of
   the coordinator) fail the query at once, although fetching the same
   `nextUri` again is harmless (§3.2).
4. **Every request opens a new connection.** A new CURL handle per request
   means a new TCP and TLS handshake for every page. Against an HTTPS
   coordinator, short queries spend most of their time on handshakes
   (§3.5).
5. **The client can't identify itself.** Queries show no source, tags or
   trace token in the Trino UI or `system.runtime.queries`, so they can't
   be attributed, routed by resource-group selectors, or correlated with
   application logs. The session time zone and language can't be set.
6. **Timestamps lose precision.** `time` and `timestamp` values are
   rounded to milliseconds, because the client doesn't announce
   `PARAMETRIC_DATETIME` (found in item 3).
7. **Transactions are refused.** `START TRANSACTION` fails with
   `INCOMPATIBLE_CLIENT`, because the client doesn't announce transaction
   support.

## 2. Goals and Non-Goals

**Goals**
- `Client::cancel()`, callable from any thread (or a signal handler),
  stopping the statement on the server and in the caller.
- A per-statement time limit enforced by the client (`queryTimeout`), using
  the same cancellation path.
- Connect and per-request timeouts.
- A configurable retry policy with backoff, retrying only what is safe to
  repeat.
- The server-side query is always cancelled when the client stops early
  (handler returns `false`, an exception, cancel, or timeout).
- One reused CURL handle per `Client`.
- Client identification and session headers: source, tags, client info,
  trace token, time zone, language, and the `PARAMETRIC_DATETIME`
  capability.
- `insert()` keeps reporting exactly what was committed when cancelled.

**Non-Goals**
- Asynchronous or non-blocking queries. Calls stay synchronous; `cancel()`
  from another thread is the way to interrupt one.
- Thread safety beyond `cancel()`. A `Client` is still used by one thread
  at a time.
- Other authentication methods (JWT, Kerberos, OAuth2) and TLS options
  (custom CA, client certificates). Possible later items.
- Spooled results (the newer Trino protocol extension).
- `SET ROLE`, `SET PATH` and `SET SESSION AUTHORIZATION` stay rejected.

## 3. Trino Behavior (probed on Trino 484)

All probes used raw libcurl against the test coordinator. Slow statements
used a cross join of `UNNEST(sequence(...))` that runs for minutes, with
`query_max_run_time=60s` as a safety net.

### 3.1 Cancellation

| Action | Result |
|---|---|
| `DELETE <nextUri>` while `RUNNING` | 204 in about 30 ms, empty body |
| `GET` of the same `nextUri` afterwards | 200, `stats.state` `FAILED`, no `nextUri`, `error`: `USER_CANCELED` (`errorCode` 3, `USER_ERROR`), message `Query was canceled` |
| `system.runtime.queries` afterwards | `FAILED`, `USER_ERROR`, `USER_CANCELED` |
| `DELETE` of the first (queued) `nextUri` right after the `POST` | same: 204, then `USER_CANCELED` |
| `DELETE` while result pages are being returned | same |
| `DELETE /v1/query/<id>` | same |
| `DELETE` of the same URI again | 204 |
| `DELETE /v1/query/<unknown id>` | 204, so a `DELETE` alone doesn't confirm anything |
| Response field `partialCancelUri` | present while running; cancels a stage, not the query (not used) |

So cancelling is `DELETE <current nextUri>`. Confirming it needs one more
request, and it can't be a `GET` of the statement URI (found in live
testing of step 3):

| Action | Result |
|---|---|
| `GET` of a `nextUri` after the client aborted an in-flight `GET` of it | 500 `Expected token to equal next token`: the server had already answered, advanced its token, and rejects the repeat |
| `GET /v1/query/<id>?pruned=true` | 200, about 50 KB of `QueryInfo`; top-level `state` (`FAILED`, `FINISHED`, `RUNNING`, ...) and `errorCode` `{"code":3,"name":"USER_CANCELED","type":"USER_ERROR"}` |
| `GET /v1/query/<unknown id>` | 410 |

So the cancel is confirmed through query info: poll
`/v1/query/<id>?pruned=true` until the state is final. `FAILED` with
`USER_CANCELED` means the cancel won; `FINISHED` or another failure is the
statement's real outcome.

**Except for writes** (found in step 6). Trino can commit an Iceberg
`INSERT` and still end the query `FAILED` / `USER_CANCELED`: the commit
runs while the query is `FINISHING`, and a cancel that lands then doesn't
undo it. One 10,000-row `INSERT` (about 1 s), cancelled after various
delays:

| Cancel after | Committed | State | `outputPositions` | `physicalWrittenDataSize` |
|---|---|---|---|---|
| 300 ms | no | `FAILED USER_CANCELED` | 0 | `0B` |
| 600 ms | yes | `FAILED USER_CANCELED` | 1 | `88885B` |
| 800 ms | no | `FAILED USER_CANCELED` | 0 | `0B` |
| 900 ms | no | `FAILED USER_CANCELED` | 0 | `0B` |
| 1000 ms | yes | `FAILED USER_CANCELED` | 1 | `88885B` |
| 1100 ms | yes | `FAILED USER_CANCELED` | 1 | `88885B` |

The statistics matched the outcome every time, but they're undocumented,
and a cancel during the commit itself could still be misreported. Query
info has a top-level `updateType` (`"INSERT"`, `"CREATE TABLE"`,
`"ALTER TABLE EXECUTE"`, ...; `null` for a read), so a cancelled
statement with an `updateType` is treated as possibly completed.

### 3.2 Timeouts and long polling

| Action | Result |
|---|---|
| `GET <nextUri>` while running | held by the server for up to about 1 s (long poll), then answered |
| The same `GET` with `CURLOPT_TIMEOUT_MS` 200 | `CURLE_OPERATION_TIMEDOUT` after 0.20 s |
| `GET` of the same `nextUri` again | 200, `RUNNING`; the query continues normally |
| `query_max_run_time=3s` (session property) | `EXCEEDED_TIME_LIMIT` (`INSUFFICIENT_RESOURCES`) after 3.75 s: `Query exceeded maximum time limit of 3.00s` |

A `nextUri` `GET` can be aborted and repeated safely, so a timed-out or
dropped `GET` is retryable. The `POST` is not: if it times out, the query
may or may not have been created.

### 3.3 Client identification and session headers

Sent with `SELECT current_timezone(), 1`, then read back from
`/v1/query/<id>` and `system.runtime.queries`:

| Header | Result |
|---|---|
| `X-Trino-Source: trinocpp-probe` | `source` `trinocpp-probe` (also in `system.runtime.queries.source`) |
| `X-Trino-Client-Tags: tagA,tagB` | `clientTags` `["tagA","tagB"]` |
| `X-Trino-Client-Info: info one` | `clientInfo` `info one` |
| `X-Trino-Trace-Token: tok-123` | `traceToken` `tok-123` |
| `X-Trino-Time-Zone: Asia/Tokyo` | `current_timezone()` returns `Asia/Tokyo` |
| `X-Trino-Language: de-DE` | `locale` `de_DE` |
| `X-Trino-Time-Zone: Not/AZone` | the statement fails: `NOT_SUPPORTED: Time zone not supported: Not/AZone` |
| `X-Trino-Client-Tags: a b,c` | accepted; tags are split on `,` only |

### 3.4 `PARAMETRIC_DATETIME`

`SELECT TIMESTAMP '2026-01-02 03:04:05.123456789', TIME '01:02:03.123456',
TIMESTAMP '2026-01-02 03:04:05.123456 UTC', TIMESTAMP '2026-01-02 03:04:05',
CAST(TIMESTAMP '2026-01-02 03:04:05.1' AS timestamp(3))`:

| Header | Values |
|---|---|
| none | `2026-01-02 03:04:05.123`, `01:02:03.123`, `2026-01-02 03:04:05.123 UTC`, `2026-01-02 03:04:05.000`, `2026-01-02 03:04:05.100` |
| `X-Trino-Client-Capabilities: PARAMETRIC_DATETIME` | `2026-01-02 03:04:05.123456789`, `01:02:03.123456`, `2026-01-02 03:04:05.123456 UTC`, `2026-01-02 03:04:05`, `2026-01-02 03:04:05.100` |

Without the capability, column types are reported without precision
(`timestamp`, `time`, `timestamp with time zone`) and every value has
exactly 3 fraction digits. With it, values keep their declared precision,
so a `timestamp(0)` value has no fraction at all. Column types with the
capability weren't captured; rollout step 3 checks them.

### 3.5 Connection reuse

Ten `SELECT 1` statements, run to completion over HTTPS:

| Handle | Requests | Time |
|---|---|---|
| New CURL handle per request (today) | 54 | 1.36 s |
| One handle reused (`curl_easy_reset()` between requests) | 61 | 0.28 s |

`curl_easy_reset()` keeps the handle's connection cache, so later requests
skip the TCP and TLS handshake.

### 3.6 Transactions

| Action | Result |
|---|---|
| `START TRANSACTION` without `X-Trino-Transaction-Id` | `INCOMPATIBLE_CLIENT` (today's behavior) |
| Any statement with `X-Trino-Transaction-Id: NONE` | runs normally in auto-commit |
| `START TRANSACTION` with `NONE` | succeeds; response header `x-trino-started-transaction-id: <uuid>` |
| `INSERT` into an Iceberg table inside the transaction | `AUTOCOMMIT_WRITE_CONFLICT: Catalog only supports writes using autocommit: iceberg`, and the transaction is aborted |
| Any statement after that, including `COMMIT` | `TRANSACTION_ALREADY_ABORTED` |
| A statement after the failed `COMMIT` | `UNKNOWN_TRANSACTION ... Possibly expired?`; the failed `COMMIT` ended the transaction but sent no clear header |
| `ROLLBACK` (aborted, or even unknown, transaction) | succeeds; header `x-trino-clear-transaction-id: true` |
| `COMMIT` of a working transaction | succeeds; `x-trino-clear-transaction-id: true` |
| Nested `START TRANSACTION` | `NOT_SUPPORTED: Nested transactions not supported`, and the transaction is aborted |
| A failing `SELECT` inside a transaction | the transaction is aborted |
| `COMMIT` / `ROLLBACK` with `NONE` | `NOT_IN_TRANSACTION` |
| A stale or unknown id | `UNKNOWN_TRANSACTION` |

Response header names arrive in lowercase. Only read-only statements are
useful in a transaction on this server: neither of its writable catalogs
accepts writes outside auto-commit. Connectors that do (e.g. JDBC-based
ones) would.

## 4. Approach

### 4.1 One transport function

`submitQuery()` and `fetchNext()` are folded into one private
`Client::request(method, url, body)` that:
- uses the client's persistent CURL handle (`curl_easy_reset()`, then the
  options), created on first use;
- sets connect and request timeouts, and a progress callback that aborts
  the transfer when the statement is cancelled or its deadline passes;
- applies the retry policy (§4.4);
- throws `TrinoException` for transport and HTTP errors, as today.

A `DELETE` goes through the same function with retries disabled.

### 4.2 Cancellation

`Client::cancel()` is the only member that may be called from another
thread, and it is async-signal-safe: it stores the id of the running
operation into a lock-free `std::atomic` and does nothing else. The
thread running the statement notices the request:
- in the progress callback of an in-flight request (libcurl calls it
  frequently during a transfer, including while waiting on a long poll), which
  aborts the transfer with `CURLE_ABORTED_BY_CALLBACK`;
- between pages;
- during a retry delay, which sleeps in short slices.

It then cancels on the server (§4.3) and throws `CancelledException`.

**What `cancel()` applies to.** An *operation* is one public call:
`query()`, `execute()`, `select()`, `insert()`, `executeTableProcedure()`
or an `iceberg::` function. `cancel()` cancels the operation running when it
is called; with none running, it has no effect, so it can't cancel a
later one by accident. One `insert()` is one operation, so `cancel()`
also stops it between statements. Nested calls (e.g. `insert()` calling
`execute()`) belong to the outermost operation.

### 4.3 Stopping a statement

Whenever `runQuery()` leaves while the statement may still be running (it
still has a `nextUri`), it cancels it on the server. This is a scope guard,
so every early exit is covered:

| Exit | Server side | Caller sees |
|---|---|---|
| `RowHandler` returns `false` | `DELETE <nextUri>`, best effort | normal return, as today |
| Exception from the handler, `onBatch`, or a parse error | `DELETE`, best effort | the original exception |
| `cancel()` | `DELETE`, then poll query info to confirm (§3.1) | `CancelledException` |
| `queryTimeout` passed | same | `CancelledException`, reason `Timeout` |
| Transport error after the retries | none (the server can't be reached) | `TrinoException`, as today |

A best-effort `DELETE` uses a short timeout (the smaller of 5 s and
`requestTimeout`) and ignores errors. Confirming polls
`GET /v1/query/<id>?pruned=true` every 100 ms within the same limit, until
the state is final. If it reports `USER_CANCELED` for a read, the
exception is `confirmed()`: the statement didn't complete. If it reports
anything else (it had already finished), the statement is a write
(§3.1), the poll fails, or it runs out of time, `confirmed()` is false:
the statement may have completed.

Measured on the live server, `cancel()` from another thread returns from
the blocked call in about 0.4–1.0 s, including the confirmation;
`queryTimeout` 2 s threw after about 2010 ms. All were confirmed, and
`system.runtime.queries` showed `FAILED USER_CANCELED`.

### 4.4 Retry policy

| Request | Retried on | Not retried |
|---|---|---|
| `GET <nextUri>` | HTTP 502, 503, 504; timeouts; connect, send and receive errors | other HTTP errors |
| `POST /v1/statement` | HTTP 503 (Trino rejected it before creating the query), and failures to resolve or connect (nothing was sent) | timeouts and errors after the request was sent, and 502/504 (a proxy may have forwarded it): the query may exist, so it is not resubmitted |
| `DELETE` | never | |

Delays grow exponentially from `initialDelay` (100 ms) to `maxDelay`
(2 s). Retrying one request stops once `maxRetryTime` (default 60 s) has
been spent on it, and never goes past the statement's deadline. The
final error names the number of attempts and the last failure.

Today's policy is 6 s of 503 retries; the new default waits up to 60 s,
which suits a coordinator that is restarting or under load.

### 4.5 Client headers

Built once per request from `ClientOptions` (§5.1), next to the existing
user, catalog, schema, session and prepared-statement headers:

| Option | Header | Default |
|---|---|---|
| `source` | `X-Trino-Source` | `trino-cpp` |
| `clientTags` | `X-Trino-Client-Tags` (joined with `,`) | none |
| `clientInfo` | `X-Trino-Client-Info` | none |
| `traceToken` | `X-Trino-Trace-Token` | none |
| `timeZone` | `X-Trino-Time-Zone` | none (the server's zone) |
| `language` | `X-Trino-Language` | none |
| `parametricDatetime` | `X-Trino-Client-Capabilities: PARAMETRIC_DATETIME` | see §10 |
| (always) | `User-Agent: trino-cpp/<Version>` | |

Values are checked when the options are set: a value containing CR, LF or
NUL (which would break the header), or a tag that is empty or contains `,`,
throws `std::invalid_argument`. The server checks the rest (an unknown
time zone fails the next statement, §3.3).

As built: `detail::validateHeaderOptions()` (called from
`validateOptions()`) and `detail::requestHeaders()` live in
`trino-protocol.cpp`. The headers go on the statement `POST` only, since
Trino reads them when the query is created; an empty option sends no
header, so `source = ""` turns off `X-Trino-Source`. Verified on Trino 484:
every value appears in `/v1/query/<id>`, `user-agent` is
`trino-cpp/<Version>`, and the defaults give source `trino-cpp` with
millisecond timestamps.

### 4.6 Transactions

The client always sends `X-Trino-Transaction-Id`, as `NONE` or the current
id, so `START TRANSACTION` is accepted. It tracks the id from
`x-trino-started-transaction-id` / `x-trino-clear-transaction-id`, and
exposes it as `transactionId()`. Because a failed `COMMIT` ends the
transaction without a clear header (§3.6), a failed `COMMIT` also clears it.
After any other failure the transaction stays open but aborted, as on the
server: only `ROLLBACK` works. The header handling moves the two
transaction headers out of item 2's "unsupported" list.

As built (step 4):
- `detail::requestHeaders(options, transactionId)` adds
  `X-Trino-Transaction-Id` last, on the `POST` only.
- `SessionUpdate` gains `startedTransaction` and `clearTransaction`; the
  later header wins. A started id that is empty or has control characters
  is a `ProtocolException`, since it is sent back as a header value.
- Like the other state changes, the id changes only when the statement
  succeeds. A failed `COMMIT` is recognized from the SQL by
  `detail::isCommitStatement()`: its first word, after whitespace and
  comments, is `COMMIT`. A `COMMIT` that is cancelled or hits a transport
  error keeps the id, since its outcome is unknown.
- Live check: START / SELECT / COMMIT; a failing SELECT, then
  `TRANSACTION_ALREADY_ABORTED` for the next statements and the
  `COMMIT`, after which the id is cleared and the next statement runs in
  auto-commit; START / ROLLBACK.

## 5. Internal Design

### 5.1 Options

```cpp
struct RetryPolicy {
    std::chrono::milliseconds  initialDelay { 100 };
    std::chrono::milliseconds  maxDelay     { 2000 };
    std::chrono::milliseconds  maxRetryTime { 60000 };    // per request; 0: no retries
};

struct ClientOptions {
    std::chrono::milliseconds  connectTimeout { 10000 };  // 0: libcurl default
    std::chrono::milliseconds  requestTimeout { 60000 };  // one HTTP request; 0: none
    std::chrono::milliseconds  queryTimeout   { 0 };      // one operation, client side; 0: none
    RetryPolicy                retry;

    std::string                source = "trino-cpp";
    std::vector<std::string>   clientTags;
    std::string                clientInfo;
    std::string                traceToken;
    std::string                timeZone;                  // e.g. "UTC", "Asia/Tokyo"
    std::string                language;                  // e.g. "en-US"
    bool                       parametricDatetime = false;   // §10
};
```

```cpp
Client ( std::string uri, std::string catalog, std::string schema,
         std::string user = "trino", std::string password = "",
         ClientOptions options = {} );

const ClientOptions &  options() const;
void                   setOptions ( ClientOptions options );   // validates; next operation on
```

`requestTimeout` must be longer than Trino's long poll (about 1 s, §3.2);
values under 2 s are rejected. `queryTimeout` covers the whole operation,
including queueing, paging and retries; a caller who wants the server to
enforce a limit sets `query_max_run_time` instead (§3.2), which fails with
`EXCEEDED_TIME_LIMIT` as a `QueryException`.

### 5.2 Cancellation

```cpp
void  cancel();     // thread-safe and async-signal-safe

class CancelledException : public TrinoException {
public:
    enum class Reason { Requested, Timeout };

    Reason               reason()    const;
    const std::string &  queryId()   const;   // empty if cancelled before a query existed
    bool                 confirmed() const;   // the query didn't complete (never true for a started write)
};
```

State, held behind a `std::unique_ptr` so `Client` stays movable:
- `std::atomic<uint64_t> active` (0: no operation), set by the outermost
  operation;
- `std::atomic<uint64_t> cancelRequested`, set by `cancel()` to the current
  `active`;
- the operation's deadline (from `queryTimeout`).

`static_assert(std::atomic<uint64_t>::is_always_lock_free)` guards the
signal-safety claim; on a platform where it fails, the claim is dropped
from the docs instead.

A cancel before the `POST` completes (e.g. during a 503 retry) sends
nothing and throws with an empty `queryId()` and `confirmed() == true`
(no query was created). A cancel that aborts the `POST` itself can't know
whether a query was created; it throws with `confirmed() == false`.

A cancel after the `POST` is confirmed with
`detail::queryInfoCancelled(body)` (in `trino-protocol.cpp`, unit-tested):
`true` for `FAILED`/`USER_CANCELED` with no `updateType`, `false` for
`FINISHED`, another failure, or a cancelled write, `nullopt` while the
state isn't final.

The cancel paths are tested against a local mock coordinator in
`trino-protocol-test`, also under ThreadSanitizer. TSan needs address
randomization off on this kernel: run it as
`setarch -R build/bin/trino-protocol-test`.

### 5.3 `insert()`

`runInsert()` already maps a `QueryException` to "not committed" and a
`TrinoException` to `outcomeUnknown()`. `CancelledException` adds:

| Cancelled | `InsertException` |
|---|---|
| between statements | `rowsInserted()` is the committed rows, `failedCount()` 0, `outcomeUnknown()` false |
| during a statement | `outcomeUnknown()` true: an `INSERT` is a write, so a cancel is never `confirmed()` (§3.1) |

A statement cancelled before its `POST` was sent counts as "between
statements"; one whose `POST` was interrupted is "during".

The `InsertException` keeps the `CancelledException` reachable (a new
`cancelled()` accessor returning `std::optional<CancelledException>`,
alongside `queryError()`), so callers can tell a cancel from a failure.

### 5.4 Transport

```cpp
// src/trino-query.cpp, private
detail::HttpResponse  request ( Method method, const std::string & url,
                                const std::string & body, Retry retry );
```

- Headers for `POST` are built by `detail::requestHeaders(...)` in
  `trino-protocol.cpp`, so they are unit-testable without a server.
- The transport is its own internal file, `src/trino-transport.h/.cpp`
  (step 1): `detail::Transport` (the reused handle, `perform()` for one
  try), `detail::send()` (the retry loop) and the pure functions
  `retryable(method, failure, httpCode, requestSent)`,
  `backoffDelay(policy, retry)` and `validateOptions()`, all unit-tested.
  libcurl's codes are reduced to `Failure::Timeout`, `Connection` and
  `Other` so `curl.h` stays out of the header; "request sent" is
  `CURLINFO_REQUEST_SIZE > 0`.
- Error messages name the request and the attempts:
  `libcurl error submitting query (after 4 attempts): Couldn't connect to server`,
  `HTTP 502 fetching results: <body>`.
- `CURLOPT_NOSIGNAL` is set, so timeouts don't use `SIGALRM`.
- The unit tests point clients at `127.0.0.1:1` and set `NO_PROXY` for
  it: with an HTTP proxy in the environment, the proxy answers (HTTP 511
  in the sandbox) instead of the connection being refused.
- The CURL handle and the cancel state live in a private
  `std::unique_ptr<Transport>`; `curl_global_init()` stays the caller's job.

### 5.5 CLI (`src/main.cpp`)

- `-t | --timeout <seconds>` sets `queryTimeout`.
- `SIGINT` (Ctrl-C) calls `client.cancel()`. The CLI prints `Query
  cancelled` and exits with status 130 instead of leaving the query running
  on the server.
- The source is `trinoquery`.

As built (step 5):
- `--timeout` takes seconds, fractions allowed (`1.5`), rounded up to
  whole milliseconds. Zero, negative, non-numeric, `inf`/`nan` and more
  than 10^6 s are rejected with exit status 1.
- The `SIGINT` handler is installed only while the `Client` exists
  (`CancelOnInterrupt`), and it reaches the client through a lock-free
  `std::atomic<Client*>`. It is one-shot (`SA_RESETHAND`), so a second
  Ctrl-C ends the process at once if the cancel itself is slow.
- `Query cancelled (query <id>)` exits 130. A timeout prints
  `Query timed out (query <id>)` and exits 1. Either one adds
  `; it may have completed on the server` when `confirmed()` is false.
- Live check: Ctrl-C at 0.3, 1 and 3 s exited 130 within about 50 ms;
  `-t 1.5` stopped at 1531 ms; `system.runtime.queries` showed source
  `trinoquery` and `FAILED USER_CANCELED` for each.

## 6. Compatibility

- **Source compatible.** The constructor gains a defaulted parameter;
  everything else is additive.
- **Behavior changes:**
  - Stopping early (`RowHandler` returns `false`) now cancels the query on
    the server. A caller relying on it finishing in the background
    (unlikely: Trino abandoned it after a few minutes anyway) must read
    all rows instead.
  - Requests time out: a single request that takes over 60 s fails, after
    retries for `GET`. Raise `requestTimeout`, or set it to 0, for very slow
    proxies.
  - 503 retries last up to 60 s instead of 6 s, with backoff; 502, 504 and
    dropped connections are also retried for `GET`.
  - Queries show source `trino-cpp` in the Trino UI and
    `system.runtime.queries`, which resource-group selectors may match on.
  - `START TRANSACTION` works instead of failing with
    `INCOMPATIBLE_CLIENT`, and `X-Trino-Transaction-Id` is sent with
    every statement.
  - `parametricDatetime` is off by default, so `time` and `timestamp`
    text is unchanged unless a caller enables it.
- **ABI:** `Client` gains members; this is a minor version with no ABI
  promise.

## 7. Testing

**Unit** (`test/trino-protocol-test.cpp`, no server):
- `ClientOptions` validation: tags with `,` or empty, CR/LF/NUL in any
  header value, `requestTimeout` under 2 s.
- `requestHeaders()`: each option present or absent, tags joined, the
  capability header, `X-Trino-Transaction-Id` (`NONE` or the id), the
  user agent.
- `retryable()`: the §4.4 table, cell by cell.
- `backoffDelay()`: the sequence, the cap, and `maxRetryTime` 0.
- `applyHeader()`: started and clear transaction headers, any case.
- `cancel()` with no running operation is a no-op (the next `query()` against an
  unreachable URI fails with the transport error, not a cancel).

**Integration** (`test/trino-integration-test.cpp`; every slow statement
carries `query_max_run_time=60s`):
- `cancel()` from another thread during a long query: `CancelledException`,
  `confirmed()`, and `system.runtime.queries` shows `USER_CANCELED`.
- `cancel()` while the statement is queued (right after the `POST`), and
  during a `RowHandler`.
- `queryTimeout` 2 s on a long query: reason `Timeout`, thrown within
  about 2 s plus the cancel round trip, and the query is cancelled.
- `RowHandler` returning `false`: normal return, and the query shows
  `USER_CANCELED`.
- `cancel()` with nothing running, then a normal query succeeds.
- `insert()` cancelled from another thread between and during
  statements: `rowsInserted()` matches `count(*)` on the server, or
  `rowsInserted() + failedCount()` when `outcomeUnknown()`, which a
  cancel during a statement always sets.
- Headers: source, tags, client info and trace token in
  `system.runtime.queries` / `/v1/query`; `timeZone` changes
  `current_timezone()`; an invalid zone gives `NOT_SUPPORTED`.
- `parametricDatetime` on and off: values as in §3.4, and the column
  types reported with it.
- Connection reuse: 20 `SELECT 1` well under the time of the same with a
  new handle (logged, not asserted).
- Transactions: `START` / `SELECT` / `COMMIT`, then
  `transactionId()` is empty; an Iceberg `INSERT` inside gives
  `AUTOCOMMIT_WRITE_CONFLICT`, then `COMMIT` fails and the id is cleared;
  `ROLLBACK` clears it.
- Server-side limit: `query_max_run_time` gives `EXCEEDED_TIME_LIMIT`.

**Hygiene:** warning-free with `-Wall -Wextra`; unit and integration tests
under ASan/UBSan, plus a TSan build of the cancel tests.

### 7.1 Results (step 6, Trino 484)

Unit 834/834 (ASan/UBSan and TSan), integration 326/326 (ASan/UBSan).

- The first run failed the `insert()` invariant: a statement cancelled
  during its Iceberg commit was confirmed `USER_CANCELED` yet committed
  (server count +20,000 against `rowsInserted()` 10,000). This led to
  the write rule in §3.1; afterwards the same case reports
  `outcomeUnknown()` and the invariant holds.
- `cancel()` at 1.5 s returned after about 2.1 s; at 150 ms after about
  1.0–1.1 s (the cancel waits for the `POST` response); from a
  `RowHandler` after 40–110 ms. `queryTimeout` 2 s threw after about
  2010–2050 ms. All confirmed, all `FAILED USER_CANCELED` on the server.
- `system.runtime.queries` has `source` but not tags or the trace token;
  `/v1/query/<id>?pruned=true` has `clientTags`, `clientInfo` and
  `traceToken`.
- An Iceberg `SELECT` works inside a transaction; writes give
  `AUTOCOMMIT_WRITE_CONFLICT`, and the following `COMMIT` gives
  `TRANSACTION_ALREADY_ABORTED`.
- Connection reuse: 20 `SELECT 1` in about 495 ms on one client, against
  1894 ms with a new client each.

## 8. Rollout

1. Transport: persistent handle, `request()`, `User-Agent`, connect and
   request timeouts, `retryable()` / `backoffDelay()` and the retry loop,
   `ClientOptions` timeouts and `RetryPolicy`, `setOptions()`; unit tests.
2. Client headers: the identification and session options,
   `requestHeaders()`, validation, `parametricDatetime`; unit tests.
3. Cancellation: `cancel()`, `queryTimeout`, `CancelledException`, the
   scope guard that cancels on every early exit, and `insert()` mapping;
   unit tests.
4. Transactions: header handling, `transactionId()`; unit tests.
5. CLI: `--timeout`, Ctrl-C, source.
6. Integration tests (§7) against Trino 484, including the TSan run.
7. README and roadmap. The maintainer bumps the version to 0.6.0.

## 9. Alternatives Not Taken

- **A cancel token passed to each call** (like `std::stop_token`): more
  flexible, but every overload would need one more parameter, while one
  operation per client at a time makes `Client::cancel()` unambiguous.
- **Cancelling in the destructor:** calls are synchronous, so a `Client`
  never owns a running query after a call returns; the scope guard in
  `runQuery()` covers every case a destructor would.
- **Mapping `queryTimeout` to `query_max_run_time`:** server-side only,
  doesn't count queueing on the client or a hung connection, and changes
  the session the caller sees. Left to the caller (§5.1).
- **`curl_multi` for cancellation:** the progress callback interrupts an
  in-flight request well enough without restructuring the transport.
- **Retrying a `POST` that may have been sent:** risks running a statement
  twice (an `INSERT` would insert twice).

## 10. Decisions

1. **Cancellation exception:** a new `CancelledException` (§5.2), not a
   `QueryException`: a timeout and an unconfirmed cancel don't fit it.
2. **Transactions:** the minimal tracking of §4.6 is implemented now
   (`transactionId()`), although Iceberg and Hive writes can't run in a
   transaction on the test server.
3. **`parametricDatetime`:** off by default.
4. **Default timeouts:** 10 s connect, 60 s per request, no
   `queryTimeout`, 60 s of retries per request.
5. **Default source:** `trino-cpp` for the library, `trinoquery` for the
   CLI.
6. **CLI:** `--timeout` and Ctrl-C cancellation (§5.5) are included.
7. **Version:** bumped to 0.6.0 by the maintainer after step 7.
