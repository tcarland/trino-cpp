# Design: Structured Results and Query Error Detection

Roadmap item 1 ([`roadmap.md`](roadmap.md)).

| | |
|---|---|
| Status | Draft |
| Target version | 0.2.0 |
| Blocked on | `tcajson` release with exact large-integer support (see [Dependencies](#dependencies)) |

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
| `ARRAY`, `ROW` | array (verify `ROW` against the target Trino version) |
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

Today `tcajson` parses every number as a `double`, so `BIGINT` values
above 2^53 lose precision. You're fixing this upstream. This design only
needs the following from that release:

- For a parsed `JSON_NUMBER`, a way to get the **exact numeric literal
  text** as it appeared in the input, or an exact `int64_t` for integer
  literals. Either is enough; `Value` stores the text and converts it itself.
- Existing consumers that cast `JSON_NUMBER` items to `JsonNumber*` keep
  working (tcajson limitation #1's constraint).

Set the minimum `tcajson` version in `CMakeLists.txt` (§6.2) to that
release. The version is in `TCAJSON_VERSION` in `JSON.h`; the current
version is `v2.7.1`.

### 6.2 Build integration

**Decision:** find `tcajson` under the install prefix:
`$TCAMAKE_PREFIX/include/tcajson/` and `$TCAMAKE_PREFIX/lib/libtcajson.a`.

tcmake's built-in `tcmake_require(TCAJSON)` can't be used: it only searches
sibling source folders (`../tcajson`) and then `/usr/include/tcajson`, and
never the prefix. Instead, add an explicit lookup to `CMakeLists.txt`:

```cmake
# -- Dependency: tcajson (installed under the tca prefix) -----------------

if(NOT DEFINED TCAMAKE_PREFIX)
    if(DEFINED ENV{TCAMAKE_PREFIX})
        set(TCAMAKE_PREFIX "$ENV{TCAMAKE_PREFIX}")
    elseif(DEFINED ENV{TCMAKE_PREFIX})
        set(TCAMAKE_PREFIX "$ENV{TCMAKE_PREFIX}")
    endif()
endif()

find_path(TCAJSON_INCLUDE_DIR tcajson/JSON.h
    HINTS ${TCAMAKE_PREFIX}/include)
find_library(TCAJSON_LIBRARY tcajson
    HINTS ${TCAMAKE_PREFIX}/lib)

if(NOT TCAJSON_INCLUDE_DIR OR NOT TCAJSON_LIBRARY)
    message(FATAL_ERROR
        "tcajson not found. Install it with "
        "'TCAMAKE_PREFIX=<prefix> make install' in ../tcajson and set "
        "TCAMAKE_PREFIX (currently '${TCAMAKE_PREFIX}').")
endif()

add_library(tcajson::tcajson STATIC IMPORTED)
set_target_properties(tcajson::tcajson PROPERTIES
    IMPORTED_LOCATION             "${TCAJSON_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${TCAJSON_INCLUDE_DIR}")

# after tcmake_add_library(trino-query ...)
target_link_libraries(trino-query PRIVATE tcajson::tcajson)
```

- Sources include `<tcajson/JSON.h>`, not `<JSON.h>`, so the generic name
  `JSON.h` can't collide with other headers. tcajson's own internal
  includes are quoted and resolve relative to `JSON.h`.
- `PRIVATE` keeps tcajson's include path out of consumers' builds. CMake
  still passes `libtcajson.a` to the linker for consumers of the static
  `libtrino-query.a`, in the right order.
- The minimum-version check (§6.1) compares `TCAJSON_VERSION` from the
  found `JSON.h`, read with `file(STRINGS ...)` at configure time.
- `find_path` / `find_library` also search the normal system paths after
  the `HINTS`, so a `/usr` install (as in the container) works too.

**Prefix variable names.** The tca projects use two names:
`TCAMAKE_PREFIX` (tcamake: tcajson's install, our `Makefile`) and
`TCMAKE_PREFIX` (tcmake, and our `Containerfile`). The snippet above
prefers `TCAMAKE_PREFIX` and falls back to `TCMAKE_PREFIX`. See
[Open Questions](#9-open-questions).

### 6.3 Downstream and CI impact

- **tcmake consumers of trino-cpp:** tcmake registers this library as the
  `TRINOCPP` workspace feature with `LIB trino-query` only. Projects that
  link the static `libtrino-query.a` that way also need `-ltcajson` after
  it. They should add `tcmake_require(TCAJSON)`, or we should update the
  `trinocpp` registration in tcmake.
- **Containerfile / CI:** **Decision:** the build image is now
  `ghcr.io/tcarland/tcalibcore` (based on `tcanetpp`). It installs `tcajson`
  to `/usr` and sets `TCAMAKE_PREFIX=/usr`, so the §6.2 lookup works with no
  extra steps. The `Containerfile` uses tag `v26.12.05`.
  - `tcalibcore` currently pins `TCAJSON_VERSION=2.7.1`. Once the
    large-integer fix is released, `tcalibcore` needs a new tag with the
    bumped `TCAJSON_VERSION`, and our `FROM` line must move to that tag.
    Until then, a 0.2.0 build in CI will fail the minimum-version check
    (§6.1).

## 7. Testing

There's no test target yet. Add one with this work:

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
- **Integration (manual or opt-in):** against a local Trino with the `tpch`
  catalog: `query("SELECT * FROM tpch.tiny.nation")`, a syntax error, and a
  missing table.
- Build warning-free with `-Wall -Wextra`, and run the unit tests under
  ASan/UBSan.

## 8. Rollout

1. Release `tcajson` with the large-integer fix and install it under
   `$TCAMAKE_PREFIX`.
2. Fix the `Makefile` `install` target (see the roadmap's
   [Other Issues](roadmap.md#other-issues-found)) before anyone installs
   0.2.0.
3. Add the tcajson build lookup (§6.2) and the test target.
4. Implement `runQuery()`, error detection and `Select()` on top of it.
   This alone fixes the silent-failure bug.
5. Add `Value`, `QueryResult`, and both `query()` overloads.
6. Update `src/main.cpp` to use `query()`, print a table, and report
   `QueryException` details.
7. Update the README (API section, NULL handling, binary name, CLI
   arguments) and bump the version to 0.2.0 in `CMakeLists.txt` and
   `Client::Version`.
8. Release a `tcalibcore` tag that includes the new `tcajson`, move the
   `Containerfile` `FROM` line to it, and update tcmake's `trinocpp`
   registration (§6.3).

## 9. Open Questions

1. **`Select()` naming:** keep it, rename to `select()`, or deprecate it in
   favor of `query()`? The design keeps it unchanged.
2. **Prefix variable:** is accepting both `TCAMAKE_PREFIX` and
   `TCMAKE_PREFIX` (preferring `TCAMAKE_PREFIX`) acceptable, or should one
   name be standardized across the tca projects?
3. **Typed accessor failures:** `asInt64()` etc. throw `ValueError`. An
   alternative is returning `std::optional`, but then a NULL and a failed
   conversion look the same. Throwing is proposed.
4. **Nested types:** is JSON text for `ARRAY` / `MAP` / `ROW` enough for
   0.2.0, or do you want nested `Value` trees now?
5. **Upstream API shape:** once the tcajson fix is designed, confirm which
   accessor (exact literal text or `int64_t`) §5.2 should use.
