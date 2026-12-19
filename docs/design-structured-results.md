# Design: Structured Results and Query Error Detection

Roadmap item 1 ([`roadmap.md`](../roadmap.md)).

| | |
|---|---|
| Status | Implemented (see [§10 As built](#10-as-built)) |
| Target version | 0.3.0 (0.2.0 was already released) |
| Requires | `tcajson` >= 2.8.0 (lossless `JsonNumber`) |

---

## 1. Problem

`Client::Select()` returns every raw Trino response page joined into one
JSON array string. This causes three problems:

1. **Failed queries look successful.** Trino reports query failures (syntax
   errors, missing tables, permission errors) with HTTP 200 and an `error`
   object in the response body. `Select()` only checks HTTP status, so it
   returns these as normal results.
2. **Every caller has to parse Trino's protocol.** To get rows, callers must
   understand the page format, find `columns`, and merge `data` arrays
   across pages.
3. **The whole result is buffered as text.** Large results are held in
   memory as one string, with no way to process rows as they arrive.

Response parsing also relies on `extractStringField()`, a hand-rolled
lookup that only handles single string fields.

## 2. Goals and Non-Goals

**Goals**
- Parse responses with `tcajson` and return typed results: column metadata
  plus rows of values with explicit NULLs.
- Detect Trino query errors on every page and throw a dedicated exception
  with Trino's error details.
- Offer a streaming (callback) mode for large results.
- Keep `tcajson` out of the public header, so consumers don't need its
  headers.
- Keep the existing `selectAll()` / `Select()` working.

**Non-goals** (later roadmap items)
- DML/DDL helpers (item 2). This design only records `updateType` /
  `updateCount` when present.
- Parameter binding and escaping (item 3).
- Cancellation, timeouts, session properties, connection reuse (item 5).
- Converting temporal and decimal types to C++ date/decimal types. These
  are exposed as their text form.

## 3. Trino Response Format

Each page from `POST /v1/statement` and each `GET nextUri` is a JSON object.
The fields this design uses:

| Field | Notes |
|---|---|
| `id` | Query ID. Present on every page. |
| `nextUri` | URL of the next page. Absent on the final page. |
| `columns` | Array of `{ name, type, typeSignature }`. Present once the query has been analyzed, possibly not on the first page. Always arrives before or with the first `data`. |
| `data` | Array of rows; each row is an array of values. Present on zero or more pages. |
| `error` | Present when the query failed: `message`, `errorCode`, `errorName`, `errorType`, `errorLocation { lineNumber, columnNumber }`. |
| `updateType`, `updateCount` | Present for DML/DDL statements. |
| `stats.state` | `QUEUED`, `RUNNING`, `FINISHED`, `FAILED`, ... |

How Trino encodes values in `data`:

| Trino type | JSON encoding |
|---|---|
| `BOOLEAN` | boolean |
| `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT` | number (`BIGINT` can exceed 2^53) |
| `REAL`, `DOUBLE` | number; non-finite values as the strings `"NaN"`, `"Infinity"`, `"-Infinity"` |
| `DECIMAL` | string (exact text) |
| `VARCHAR`, `CHAR`, `JSON`, `UUID`, `IPADDRESS` | string |
| `DATE`, `TIME`, `TIMESTAMP`, `INTERVAL` ... | string |
| `VARBINARY` | string (base64) |
| `ARRAY`, `ROW` | array (`ROW` confirmed as an array on Trino 484) |
| `MAP` | object |
| any type, NULL | `null` |

## 4. Public API

All new types live in `include/trino-query.h`, in namespace `trino`.

### 4.1 Column

```cpp
struct Column {
    std::string  name;
    std::string  type;      // Trino type text, e.g. "bigint", "decimal(12,2)", "array(varchar)"
};
```

### 4.2 Value

A single cell. It stores the value's kind plus its exact text, so no
precision is lost and the class doesn't need to know every Trino type.

```cpp
class Value {
public:
    enum class Kind { Null, Boolean, Number, String, Array, Object };

    Kind                 kind() const;
    bool                 isNull() const;

    // Exact text form:
    //   String      -> unescaped string contents
    //   Number      -> numeric literal exactly as sent by the server
    //   Boolean     -> "true" / "false"
    //   Array/Object-> compact JSON text
    //   Null        -> empty string
    const std::string &  text() const;

    // Typed accessors. Throw ValueError if the value is NULL or can't be
    // converted.
    int64_t              asInt64() const;   // Number with integer text
    double               asDouble() const;  // Number, or "NaN"/"Infinity"/"-Infinity" strings
    bool                 asBool() const;    // Boolean
    const std::string &  asString() const;  // String

private:
    Kind         kind_ = Kind::Null;
    std::string  text_;
};

using Row = std::vector<Value>;
```

Notes:
- Numeric conversion uses `std::from_chars`, which ignores the locale.
  (Floating-point `from_chars` needs GCC 11 or newer; `tcajson` has the same
  requirement.)
- `ARRAY` / `MAP` / `ROW` values are kept as JSON text in this version.
  Callers who need structure can parse `text()` themselves. Nested `Value`
  trees can be added later without breaking this API.
- This replaces the README's claim that NULLs become the literal string
  `"NULL"`. That approach can't tell NULL apart from the string `'NULL'`.

### 4.3 QueryResult

```cpp
struct QueryResult {
    std::string                  queryId;
    std::vector<Column>          columns;
    std::vector<Row>             rows;
    std::optional<std::string>   updateType;   // e.g. "INSERT", "CREATE TABLE"
    std::optional<int64_t>       updateCount;

    // Index of the named column (exact match), or -1 if not found.
    int  columnIndex ( const std::string & name ) const;
};
```

### 4.4 Exceptions

`TrinoException` stays the base class, so existing `catch` blocks still
work.

```cpp
class TrinoException : public std::runtime_error { ... };   // unchanged: transport / HTTP

// Trino accepted the request but the query failed.
class QueryException : public TrinoException {
public:
    const std::string &  queryId() const;
    const std::string &  errorName() const;    // e.g. "TABLE_NOT_FOUND"
    int                  errorCode() const;
    const std::string &  errorType() const;    // USER_ERROR, INTERNAL_ERROR, ...
    int                  line() const;         // -1 if not reported
    int                  column() const;       // -1 if not reported
};

// Value conversion failure (wrong kind, NULL, out of range).
class ValueError : public TrinoException { ... };

// Malformed or unexpected server response (invalid JSON, missing fields).
class ProtocolException : public TrinoException { ... };
```

`what()` for `QueryException` is formatted as
`"<errorName>: <message> (query <id>, line L:C)"`.

### 4.5 Client methods

```cpp
class Client {
public:
    // Run a query and collect the full result in memory.
    QueryResult  query ( const std::string & sql );

    // Streaming: the callback is called once per row, in order. Return false
    // to stop early. Returns the QueryResult metadata (queryId, columns,
    // updateType/Count) with `rows` left empty.
    using RowHandler = std::function<bool ( const std::vector<Column> & columns,
                                            const Row & row )>;
    QueryResult  query ( const std::string & sql, const RowHandler & handler );

    // Existing methods, kept:
    std::string  selectAll ( const std::string & table, std::optional<int> limit = std::nullopt );
    std::string  Select ( const std::string & sql );
};
```

- `selectAll()` and `Select()` keep returning raw JSON. **One behavior
  change:** they now throw `QueryException` when a page contains `error`.
  This is a bug fix, but callers that inspected the JSON for errors
  themselves will see an exception instead.
- `query()` is the new primary API. The name follows the camelCase used by
  `selectAll()`. `Select()` is the only PascalCase method; see
  [Open Questions](#9-open-questions).
- **Early stop:** if the handler returns false, the client stops fetching
  pages. Without cancellation (item 5), Trino keeps the query running until
  its client-timeout expires (default 5 minutes). Item 5 will add a DELETE
  on `nextUri` here.

## 5. Internal Design

### 5.1 One paging loop for every method

Replace the loop in `Select()` with one private method that every public
method goes through:

```cpp
// Called once per parsed page. Return false to stop paging.
using PageHandler = std::function<bool ( const tcajson::JsonObject & page,
                                         const std::string & rawBody )>;

void  runQuery ( const std::string & sql, const PageHandler & onPage );
```

For each page (the `POST` response, then each `GET nextUri`), `runQuery()`:
1. Parses the body with `tcajson::JSON::parse()`. A parse failure, or a root
   that isn't an object, throws `ProtocolException` (with the error
   position and the first part of the body).
2. Throws `QueryException` if `error` is present.
3. Calls `onPage`. If it returns false, stops.
4. Reads `nextUri`. If it's missing or `null`, stops; otherwise fetches it
   with `fetchNext()` (the HTTP 503 retry logic is unchanged).

Each page is parsed into a temporary `tcajson::JSON` that is discarded once
its rows have been copied out. Peak memory therefore depends on page size
and on what the caller keeps, not on the total result.

Callers:
- `Select()`: `onPage` appends `rawBody` to the output string.
- `query(sql)`: `onPage` reads `columns` (on the first page where it
  appears), converts each `data` row, and appends rows to the result.
- `query(sql, handler)`: same, but passes each row to `handler` instead of
  storing it.

`extractStringField()` is deleted.

### 5.2 Converting tcajson nodes to Value

The conversion lives in `src/trino-query.cpp`, in an anonymous namespace. It
dispatches on `JsonType::getType()`:

| `json_t` | `Value::Kind` | `text_` |
|---|---|---|
| `JSON_NULL` (or a `nullptr` item) | `Null` | empty |
| `JSON_BOOLEAN` | `Boolean` | `"true"` / `"false"` |
| `JSON_NUMBER` | `Number` | exact literal (see [Dependencies](#dependencies)) |
| `JSON_STRING` | `String` | `toString(false)` (raw, unescaped) |
| `JSON_ARRAY` / `JSON_OBJECT` | `Array` / `Object` | `toString()` (compact JSON) |

The code follows tcajson's ownership rules: everything is read through
references or pointers owned by the page's `JSON` object, values are
copied out as strings, and nothing is inserted into or kept from the tree.

If a row's length doesn't match the column count, or `data` arrives before
`columns`, the client throws `ProtocolException`.

### 5.3 Header isolation

`include/trino-query.h` doesn't include any `tcajson` headers. `PageHandler`
and the conversion helpers are declared only in `src/trino-query.cpp`. If
`runQuery()` has to be a class member, the `tcajson` types are
forward-declared or hidden behind a private helper in the `.cpp`.
Consumers therefore need `libtcajson` at link time only, not at compile
time.

## 6. Dependencies

### 6.1 tcajson large-integer fix (upstream, prerequisite)

**Done:** `tcajson` v2.8.0 made `JsonNumber` lossless. It keeps the exact
number text (`text()`, and `toString()` returns it verbatim) and adds exact
accessors (`asInt64()`, `asUInt64()`, `decimal()`). Existing
`JSON_NUMBER` -> `JsonNumber*` casts keep working.

`CMakeLists.txt` requires `tcajson` >= 2.8.0.

### 6.2 Build integration

**Decision:** find `tcajson` under `$TCMAKE_PREFIX`
(`include/tcajson/` and `lib/libtcajson.a`). The tca projects now use the
`TCMAKE_` variable names throughout.

tcmake's built-in `tcmake_require(TCAJSON)` can't be used: it only searches
sibling source folders (`../tcajson`) and then `/usr/include/tcajson`, and
never the prefix. `CMakeLists.txt` does an explicit lookup instead:

```cmake
set(TCAJSON_MIN_VERSION 2.8.0)

if(NOT DEFINED TCMAKE_PREFIX AND DEFINED ENV{TCMAKE_PREFIX})
    set(TCMAKE_PREFIX "$ENV{TCMAKE_PREFIX}")
endif()

find_path(TCAJSON_INCLUDE_DIR tcajson/JSON.h HINTS ${TCMAKE_PREFIX}/include)
find_library(TCAJSON_LIBRARY tcajson         HINTS ${TCMAKE_PREFIX}/lib)

# FATAL_ERROR if either is missing, or if TCAJSON_VERSION (read from
# JSON.h with file(STRINGS)) is below TCAJSON_MIN_VERSION.

add_library(tcajson::tcajson STATIC IMPORTED)
set_target_properties(tcajson::tcajson PROPERTIES
    IMPORTED_LOCATION             "${TCAJSON_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${TCAJSON_INCLUDE_DIR}")

target_link_libraries(trino-query PRIVATE tcajson::tcajson)
```

- Sources include `<tcajson/JSON.h>`, not `<JSON.h>`, so the generic name
  `JSON.h` can't collide with other headers.
- `PRIVATE` keeps tcajson's include path out of consumers' builds. CMake
  still passes `libtcajson.a` to the linker for consumers of the static
  `libtrino-query.a`, in the right order.
- `find_path` / `find_library` also search the normal system paths after
  the `HINTS`, so a `/usr` install (as in the container) works too.
- The lookup results are cached. After changing `TCMAKE_PREFIX`, run
  `make distclean` (or clear `TCAJSON_INCLUDE_DIR` / `TCAJSON_LIBRARY`).

### 6.3 Downstream and CI impact

- **tcmake consumers of trino-cpp:** tcmake registers this library as the
  `TRINOCPP` workspace feature with `LIB trino-query` only. Projects that
  link the static `libtrino-query.a` that way also need `-ltcajson` after
  it. They should add `tcmake_require(TCAJSON)`, or we should update the
  `trinocpp` registration in tcmake. **Still open.**
- **Containerfile / CI:** **Done.** The build image is
  `ghcr.io/tcarland/tcalibcore:v26.12.18`, which installs `tcajson` 2.8.0 to
  `/usr`. CI now runs `make test` after `make`.

## 7. Testing

The unit-test target `trino-protocol-test` (`test/trino-protocol-test.cpp`)
was added with this work and runs via `make test`. Coverage:

- **Unit tests (no server):** feed recorded page bodies through the same
  parse and convert path. To make that possible without a server, the
  `runQuery()` page-processing step should be separable from the HTTP
  transport, for example a small internal `PageProcessor` that takes a
  body string. Cases:
  - columns arriving on a later page than the first; empty `data` pages
  - every type in the §3 encoding table, including NULL in each
  - `BIGINT` 9223372036854775807 and -9223372036854775808 round-trip
    exactly
  - `DOUBLE` `"NaN"` / `"Infinity"` strings through `asDouble()`
  - `error` on the first page and on a later page; with and without
    `errorLocation`
  - malformed JSON, a non-object root, and a row length that doesn't match
    the columns → `ProtocolException`
  - `ValueError` for wrong-kind, NULL and out-of-range conversions
  - early stop from a `RowHandler`
- **Integration (opt-in):** `test/trino-integration-test.cpp`, added with
  item 2 (see design-execute.md §7). It replaces the planned `tpch`
  checks with generated data, a syntax error, a missing table, and a
  runtime error.
- Build warning-free with `-Wall -Wextra`, and run the unit tests under
  ASan/UBSan.

## 8. Rollout

1. ~~Release `tcajson` with the large-integer fix.~~ Done (v2.8.0).
2. ~~Fix the `Makefile` `install` target.~~ Done (moved to `TCMAKE_PREFIX`,
   installs to `include/trinoquery/`).
3. ~~Add the tcajson build lookup (§6.2) and the test target.~~ Done.
4. ~~Implement `runQuery()`, error detection and `Select()` on top of it.~~
   Done.
5. ~~Add `Value`, `QueryResult`, and both `query()` overloads.~~ Done.
6. ~~Update `src/main.cpp` to use `query()`, print a table, and report
   `QueryException` details.~~ Done.
7. ~~Update the README.~~ Done. ~~Bump the version to 0.3.0.~~ Done
   (`CMakeLists.txt` and `Client::Version`; not yet tagged).
8. ~~Move the `Containerfile` to a `tcalibcore` tag with the new
   `tcajson`.~~ Done (`v26.12.18`). **Remaining:** update tcmake's
   `trinocpp` registration (§6.3).

## 9. Open Questions

1. ~~**`Select()` naming.**~~ Resolved: renamed to `select()` (commit
   `80250c1`). Older sections of this doc still say `Select()`.
2. ~~**Prefix variable.**~~ Resolved: `TCMAKE_PREFIX` everywhere.
3. **Typed accessor failures:** `asInt64()` etc. throw `ValueError`
   (implemented). An `std::optional` variant could be added later if
   callers want it.
4. **Nested types:** JSON text for `ARRAY` / `MAP` / `ROW` is what shipped.
   Nested `Value` trees can be added later without breaking the API.
5. ~~**Upstream API shape.**~~ Resolved: `JsonNumber::toString()` returns the
   exact text, which is all `Value` needs.

## 10. As Built

The implementation follows this design. Differences from the draft above:

**Files**

| File | Contents |
|---|---|
| `include/trino-query.h` | Public API: exceptions, `Column`, `Value`, `Row`, `QueryResult`, `RowHandler`, `Client`. No tcajson includes. |
| `src/trino-protocol.h` / `.cpp` | Internal (not installed): `detail::Page`, `detail::parsePage()`, `detail::applyPage()`. The only code that uses tcajson. |
| `src/trino-query.cpp` | Transport (libcurl), `Client::runQuery()`, the public methods, and the `Value` / `QueryResult` / `QueryException` implementations. |
| `test/trino-protocol-test.cpp` | Unit tests (113 checks) on recorded response bodies. Run with `make test`. |

**Differences**

- **Parsing is separate from paging (§5.1, §7).** Instead of a
  `PageHandler` over `tcajson::JsonObject`, `detail::parsePage(body,
  withRows)` converts a whole page into a plain `detail::Page` struct, and
  `detail::applyPage()` merges it into a `QueryResult` (or streams it to a
  `RowHandler`). `Client::runQuery()` only does transport and paging. This
  makes the parser testable without a server and keeps tcajson out of every
  header. `detail::Page` is forward-declared in the public header only
  because `runQuery()`'s private callback type names it.
- **`RowHandler` is namespace-level** (`trino::RowHandler`), not
  `Client::RowHandler`.
- **`Select()` / `selectAll()` parse pages with `withRows = false`.** They
  still detect errors and find `nextUri`, but skip converting rows they
  don't use.
- **`Value` additions:** a public `Value(Kind, text)` constructor (also
  useful for item 3's parameter binding) and `Value::KindName()`.
- **Strictness of typed accessors:**
  - `asInt64()` accepts only plain integer literals; `"1e3"` and `"1.0"`
    throw. Trino always sends integer types that way.
  - Strings are never coerced: `asInt64()` on the string `"42"` (e.g. a
    `DECIMAL`) throws.
  - `asDouble()` treats both overflow and underflow as errors.
- **`QueryException` also exposes `message()`**, Trino's raw message without
  the formatted prefix and suffix.
- **Container values are single-line, not compact.** `ARRAY` / `MAP` /
  `ROW` text is tcajson's `toString()` output, e.g. `[ "a", "b" ]`. It's
  valid JSON, just with spaces.
- **CLI:** `trinoquery` now prints a table by default. The new
  `-j/--json` flag prints the raw pages as before.

**Verification**

- Built warning-free with `-Wall -Wextra` (GCC 13.3) against `tcajson`
  2.8.0.
- Unit tests: 113/113 pass, also under ASan + UBSan (LeakSanitizer can't
  run in the agent sandbox).
- `CMakeLists.txt` rejects `tcajson` 2.7.1 with a clear error.
- End to end, `trinoquery` was run against a throwaway fake coordinator
  over HTTP:
  - multi-page paging and an HTTP 503 retry;
  - `BIGINT` max printed exactly;
  - a `TABLE_NOT_FOUND` error exited 1 in both table and `--json` mode.
- **Real-server run (done with item 2, 0.4.0):** the §7 integration
  checks passed against Trino 484 (`test/trino-integration-test.cpp`):
  every value type in the §3 table, including `BIGINT` max and
  `DECIMAL(22, 2)` exactly, `ROW` as a JSON array, and `VARBINARY` as
  base64; a 200,000-row multi-page result; a streamed early stop; and
  `SYNTAX_ERROR` / `TABLE_NOT_FOUND` (with line and column) and
  `DIVISION_BY_ZERO`. Trino writes parameterised types with a space,
  e.g. `decimal(22, 2)`.
