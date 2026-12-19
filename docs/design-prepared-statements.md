# Design: Parameter Binding, Prepared Statements and Escaping

Roadmap item 3 ([`roadmap.md`](../roadmap.md)). Builds on item 2
([`design-execute.md`](design-execute.md)): response-header capture,
`detail::SessionUpdate`, `urlEncode()` / `urlDecode()`, and `execute()`.

| | |
|---|---|
| Status | Implemented and verified against Trino 484 (rollout steps 1-7 done; decisions in §10) |
| Target version | 0.5.0 (branch `tca050`; `CMakeLists.txt` and `Client::Version` bumped) |
| Requires | Item 2 (`runQuery()` header handling, `execute()`) |
| Verified against | Trino 484 (probe results in §3) |

---

## 1. Problem

1. **No way to pass values safely.** Callers build SQL by string
   concatenation, e.g. `"... WHERE name = '" + name + "'"`. A value
   containing `'` breaks the statement, and untrusted input becomes SQL
   injection.
2. **No escaping helpers.** Even careful callers have to know Trino's
   literal rules: `''` inside strings, `1.5` being a `DECIMAL` (not a
   `DOUBLE`), `DOUBLE 'NaN'`, `X'..'` for binary, `"` doubling in
   identifiers. Item 4 (bulk insert) needs exactly these rules.
3. **`PREPARE` doesn't work.** Since item 2 it throws `ProtocolException`
   (`X-Trino-Added-Prepare` is unsupported), so code written for the Trino
   CLI or JDBC (`PREPARE` / `EXECUTE ... USING` / `DEALLOCATE PREPARE`)
   can't run through this client.
4. **`selectAll(table)` concatenates the table name** into the SQL
   unquoted.

## 2. Goals and Non-Goals

**Goals**
- Bind positional `?` parameters: `query(sql, params)`,
  `query(sql, params, handler)`, `execute(sql, params)`.
- A `trino::Param` value type that renders to a correct Trino literal for
  NULL, booleans, integers, floating point (including NaN / infinity),
  strings, `DECIMAL`, `DATE`, `TIME`, `TIMESTAMP`, `VARBINARY`, and any
  other type through a checked `TYPE 'text'` form.
- Public helpers `sqlLiteral()` and `quoteIdentifier()`, also used by
  item 4.
- Track named prepared statements: apply `X-Trino-Added-Prepare` /
  `X-Trino-Deallocated-Prepare` and send `X-Trino-Prepared-Statement`, so
  SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE PREPARE` work.
- Error positions (`QueryException::line()` / `column()`) refer to the
  caller's SQL, not to any wrapper we add.

**Non-goals**
- Client-side `?` substitution (§4.1 explains why).
- A `PreparedStatement` handle class. Trino keeps no server-side plan for a
  prepared statement (the text is re-sent and re-parsed on every request),
  so it would add API without a performance benefit.
- Named parameters (`:name`); Trino only has positional `?`.
- `ARRAY` / `MAP` / `ROW` parameter values, and binding a `trino::Value`
  from a result back as a parameter (no type is attached to a `Value`).
  `Param::typed()` covers simple cases, e.g. a `JSON` or `UUID` value.
- `std::chrono` conversions for dates and timestamps (§10, question 6).
- Transactions, roles, `SET PATH` (item 5). Those headers stay
  unsupported. So does the `PARAMETRIC_DATETIME` client capability (§3).

## 3. Trino Behavior (probed on Trino 484)

**`EXECUTE IMMEDIATE`** (Trino 418 and later) runs a statement with
parameters in one request and needs no client state:

```sql
EXECUTE IMMEDIATE 'SELECT * FROM t WHERE id = ? AND name = ?' USING 42, 'bob'
```

| Case | Result |
|---|---|
| `SELECT ? AS a, ? AS b` with `1, 'x'` | columns `a integer`, `b varchar(1)`; row `[1, "x"]` |
| Statement containing `''lit''` (doubled quotes) | `'lit'` as expected |
| Parameter `'it''s'` | `"it's"` |
| `INSERT ... VALUES (?, ?, ?, ?)` | `updateType` `INSERT`, `updateCount` 1 |
| `UPDATE ... SET name = ? WHERE id = ?` | `updateType` `UPDATE`, `updateCount` 1 |
| `? ` in `LIMIT` | works |
| `?` as a table name | `SYNTAX_ERROR` (parameters are values only) |
| Fewer parameters than `?` | `INVALID_PARAMETER_USAGE: Incorrect number of parameters: expected 2 but found 1` |
| `integer` parameter compared with a `bigint` column | coerced, works |
| Statement text over 1,000,000 characters | `QUERY_TEXT_TOO_LARGE` (limit includes the wrapper and literals) |

**Error locations are shifted.** Trino parses the statement's unescaped
text and adds the column where that text starts (minus one) to the column
of *every* line. Lines are not shifted when the literal starts on line 1:

| Statement `S` | Plain `S` | `EXECUTE IMMEDIATE '<S>'` |
|---|---|---|
| `SELECT 'a''b', 'c' FROMM x` (doubled quote before the error) | 1:26 | 1:45 |
| `SELECT 1,\n 'q', 'r' FROMM x` (quotes on line 2) | 2:17 | 2:36 |
| `SELECT 1\n\n   FROMM x` | 3:10 | 3:29 |
| `SELECT 'hé☃', 'x' FROMM y` (non-ASCII) | 1:25 | 1:44 |
| `SELECT '😀', 'x' FROMM y` (outside the BMP) | 1:23 | 1:42 |
| `SELECT * FROM nosuch_t WHERE 'it''s' = ?` (semantic error) | 1:15 | 1:34 |
| Wrong parameter count | | 1:20 (start of `S`) |
| Literal moved to line 2, column 1: `EXECUTE IMMEDIATE\n'SELECT 1 FROMM x'` | 1:15 | 2:16 |

So the shift is a constant +19 columns: doubled quotes, the line number and
non-ASCII characters don't change it. Columns count code points (`😀` is
one column). Errors in the `USING` list are reported in the outer text's
coordinates instead: `USING nosuchfn(1)` and `USING DATE '2026-13-45'`
both report 1:36, the position in the full statement. The `message` text
carries the same `line L:C:` prefix.

With `USING` on its own line after the statement (the layout §5.3 uses),
checked on the same server:

| Wrapped text | Reported |
|---|---|
| `EXECUTE IMMEDIATE 'SELECT ? AS a, ? AS b'\nUSING 1, 'x'` | runs: `[1, "x"]` |
| `EXECUTE IMMEDIATE 'SELECT 1,\n ? FROMM x'\nUSING 1` | `SYNTAX_ERROR` 2:29 (maps to 2:10) |
| `EXECUTE IMMEDIATE 'SELECT 1,\n ?'\nUSING DATE '2026-13-45'` | `INVALID_LITERAL` 3:7: line 3 is the `USING` line |
| `EXECUTE IMMEDIATE 'SELECT ?, ?'\nUSING 1` | `INVALID_PARAMETER_USAGE` 1:20 (maps to 1:1) |

Through `Client` (step 3): `query("SELECT 1,\n 'q''s', ? FROMM x", { 1 })`
reports 2:18 (correct for the caller's text), a bad `DATE` parameter
reports -1 / -1, and `execute("SET SESSION query_max_run_time = ?", { "1h" })`
still returns `X-Trino-Set-Session`, which the client applies.

**Named prepared statements**

| Step | Observed |
|---|---|
| `PREPARE p1 FROM SELECT ? + 1 AS r, 'q''s' AS s` | `updateType` `PREPARE`, no columns, response header `X-Trino-Added-Prepare: p1=SELECT%0A++%28%3F+%2B+1%29+r%0A%2C+%27q%27%27s%27+s%0A%0A` (the server's reformatted SQL, form-encoded with `+` for space) |
| `EXECUTE p1 USING 41` with `X-Trino-Prepared-Statement: p1=<encoded SQL>` | `[42, "q's"]`; both `+` and `%20` encodings accepted |
| `EXECUTE p1 USING 41` without the header | `NOT_FOUND: Prepared statement not found: p1` |
| Header `p1=<sql1>,p2=<sql2>` (comma-joined) | `EXECUTE p2` works |
| `DEALLOCATE PREPARE p1` | `updateType` `DEALLOCATE`, header `X-Trino-Deallocated-Prepare: p1` |
| `DESCRIBE INPUT p1` (with header) | `Position integer, Type varchar`: `[0, "integer"]` |
| `PREPARE MyStmt FROM SELECT 1` | header name keeps its case: `MyStmt=...` |
| Header value 16 KB | works |
| Header value 64 KB | HTTP 431 (Request Header Fields Too Large) |
| Through `Client` (step 4): `PREPARE MyStmt ...`, then `EXECUTE mystmt` | `NOT_FOUND: Prepared statement not found: mystmt`: names are case-sensitive |
| `query("EXECUTE MyStmt USING ?", { 1 })` (an `EXECUTE` inside `EXECUTE IMMEDIATE`) | `INVALID_PARAMETER_USAGE: expected 0 but found 1`; use `sqlLiteral()` for `EXECUTE name USING` values |

**Literals**

| Literal | Result |
|---|---|
| `1`, `3000000000` | `integer`, `bigint` (by magnitude) |
| `-9223372036854775808` | `bigint`, exact |
| `1.5` | `decimal(2,1)`, **not** double |
| `1.5E0` | `double` |
| `DOUBLE 'NaN'`, `DOUBLE 'Infinity'`, `DOUBLE '-Infinity'` | non-finite doubles |
| `'a' \|\| NUL \|\| 'b'` as raw bytes in a literal | accepted, `length` 3 |
| `'a\b<newline>c'` | backslash and newline taken literally (no escapes) |
| `'héllo ☃'` | UTF-8 kept, `length` 7 |
| `X'00FF'`, `X''` | `varbinary` |
| `DECIMAL '-12345678901234567890123456789.123456789'` | `decimal(38, 9)`, exact |
| `TIMESTAMP '2026-01-02 03:04:05.123456 UTC'` | `timestamp with time zone` |
| `"we""ird col"` | identifier `we"ird col` |
| `DOUBLE '1e+20'`, `DOUBLE '5e-324'`, `DOUBLE '-0'`, `DOUBLE '1.7976931348623157e+308'` (`std::to_chars` output) | `double`, exact |
| `REAL '0.1'`, `REAL '3.4028235e+38'`, `REAL 'NaN'`, `REAL '-Infinity'` | `real` |
| `TIME '01:02:03.5'` | `time(1)` |
| `UUID '...'`, `IPADDRESS '10.0.0.1'` | `uuid`, `ipaddress` |

**Datetime precision (step 6).** The client doesn't send
`X-Trino-Client-Capabilities: PARAMETRIC_DATETIME`, so Trino rounds `time`
and `timestamp` *results* to milliseconds and reports the type without a
precision (`timestamp with time zone`). This applies to plain literals and
explicit `CAST(... AS timestamp(6) with time zone)` alike, so it isn't a
binding issue: `Param::timestamp("... 03:04:05.123456 UTC")` reads back as
`03:04:05.123 UTC`. Sending the capability changes result decoding for all
queries and is left for a later item.

## 4. Approach

### 4.1 Binding: `EXECUTE IMMEDIATE`, not client-side substitution

`query(sql, params)` sends

```
EXECUTE IMMEDIATE '<sql, trailing ; stripped, ' doubled>' USING <lit1>, <lit2>, ...
```

| | `EXECUTE IMMEDIATE` (chosen) | Client-side `?` substitution | `PREPARE` then `EXECUTE` |
|---|---|---|---|
| Finding the `?` | Trino's parser | Our own SQL lexer (strings, `"ids"`, `--` and `/* */` comments, `U&'..'`) | Trino's parser |
| Round trips | 1 | 1 | 2 the first time |
| Client state | none | none | prepared map, sent on every request |
| Wrong parameter count | server error | must detect ourselves | server error |
| Size limit | 1,000,000 chars total | 1,000,000 chars | ~16-64 KB header |
| Error positions | constant shift (§5.3) | need mapping | correct |
| Minimum Trino | 418 | any | any |

Client-side substitution is the riskiest option: any lexer gap is an
injection bug. `EXECUTE IMMEDIATE` puts all parsing on the server and keeps
our code to two well-defined escapes (`'` → `''` for the statement, and
literal rendering for each value). Parameter values never appear inside the
quoted statement, so they aren't escaped twice.

An empty `params` list sends the SQL unchanged, exactly like
`query(sql)`.

### 4.2 Named prepared statements: header tracking only

SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE PREPARE` are made to work
by treating the prepare headers like the session headers from item 2. No
new statement API; `preparedStatements()` exposes the map. Values for
`EXECUTE name USING ...` are written with `sqlLiteral()`: passing them as
`params` nests the `EXECUTE` inside `EXECUTE IMMEDIATE`, which Trino
rejects (`INVALID_PARAMETER_USAGE`, §3). Names are case-sensitive.

## 5. Internal Design

### 5.1 Literal rendering (`sqlLiteral`)

| `Param` from | Literal |
|---|---|
| `nullptr`, `std::nullopt`, empty `std::optional<T>` | `NULL` |
| `bool` | `true` / `false` |
| integral types (not `bool`, not character types) | decimal digits, e.g. `-9223372036854775808`. Trino types it `integer` or `bigint` by magnitude. `unsigned` values above `INT64_MAX` throw `std::out_of_range`. |
| `double` | `DOUBLE '<shortest round-trip>'` via `std::to_chars`, or `DOUBLE 'NaN'` / `'Infinity'` / `'-Infinity'` |
| `float` | `REAL '<shortest round-trip>'`, same non-finite forms |
| `const char *`, `std::string`, `std::string_view` | `'...'` with each `'` doubled; all other bytes (including NUL, `\`, newlines) unchanged |
| `Param::decimal("12.34")` | `DECIMAL '12.34'` |
| `Param::date("2026-01-02")` | `DATE '2026-01-02'` |
| `Param::time("01:02:03.5")` | `TIME '01:02:03.5'` |
| `Param::timestamp("2026-01-02 03:04:05.123")` | `TIMESTAMP '2026-01-02 03:04:05.123'` (append ` UTC` etc. for `WITH TIME ZONE`) |
| `Param::varbinary(bytes)` | `X'<uppercase hex>'` (`X''` when empty) |
| `Param::typed("uuid", "...")` | `UUID '...'` |

Safety argument: every value is either generated by us from a number or
bool, or is enclosed in `'...'` with `'` doubled, so no value can end the
literal. The one caller-supplied piece outside quotes is the type name in
`Param::typed()`, which must be a plain identifier, `[A-Za-z][A-Za-z0-9_]*`
(written in upper case), else `std::invalid_argument`. Trino's typed-literal
syntax is `identifier 'string'`, so nothing more is needed:
`timestamp(6) with time zone` isn't a valid literal prefix (the zone goes
in the text), and allowing spaces or parentheses would let a type name
carry SQL such as `x UNION SELECT ... WHERE y`. `Param::decimal()` /
`date()` etc. don't validate the text; Trino does, and reports e.g.
`INVALID_LITERAL`.

Strings must be valid UTF-8 (§10, question 3).

### 5.2 Identifier quoting

```cpp
std::string  quoteIdentifier ( const std::string & name );                 // we"ird -> "we""ird"
std::string  quoteIdentifier ( const std::vector<std::string> & parts );   // {"hive","web","t"} -> "hive"."web"."t"
std::string  quoteIdentifier ( std::initializer_list<std::string> parts );
```

- `"` is doubled. Empty names, names containing NUL, and an empty list
  throw `std::invalid_argument`.
- The `initializer_list` overload is required: without it,
  `quoteIdentifier({ "web", "t" })` is ambiguous, because `std::string`
  can also be built from two `const char *` (an iterator pair). Checked
  with GCC 13.
- There's no single-string "split on `.`" form: a dot is legal inside a
  quoted identifier, so splitting would be ambiguous.
- Trino still folds quoted identifiers to lower case for most connectors.
  Quoting is for safety, not for case sensitivity; the README says so.

### 5.3 Wrapping and error-position mapping

New `detail::` functions (unit-tested without a server):

```cpp
// "EXECUTE IMMEDIATE '<sql with ' doubled>'\nUSING <lit>, ..."
std::string  wrapExecuteImmediate ( const std::string & sql,
                                    const std::vector<Param> & params );

// Map a (line, column) reported for the wrapped text back to `sql`.
// Returns nullopt if the position is in the USING list.
std::optional<std::pair<int,int>>
mapImmediateLocation ( const std::string & sql, int line, int column );

// `ex` with line/column and a matching "line L:C: " message prefix mapped.
QueryException  remapImmediateError ( const QueryException & ex,
                                      const std::string    & sql );
```

`USING` goes on its own line, after the statement. That makes the mapping
unambiguous: with `n` lines in `sql`,
- line `1..n`: the error is in the statement. The line is unchanged, and
  the column is the reported column minus 19 (the length of
  `EXECUTE IMMEDIATE '`), per §3;
- line `n+1`: the error is in a parameter literal, so there's no position
  in the caller's SQL (nullopt).

Without the line break, a `USING` position on a multi-line statement's
last line could collide with a shifted statement position. A column below
1 after subtracting (shouldn't happen) also maps to nullopt. The shift and
the line rule get a unit test from the §3 data and an integration test,
so a future Trino change is caught.

`runQuery()` takes the `params`. When they are non-empty it sends
`wrapExecuteImmediate(sql, params)`, and a `QueryException` raised while
parsing a server page is rethrown as `remapImmediateError(ex, sql)`:
mapped `line()` / `column()`, and a
leading `line L:C: ` in `message()` (only when it matches the reported
position) rewritten to the mapped position. If mapping returns nullopt,
line and column become -1 and the message is left as Trino sent it.
`errorName`, `errorCode`, `errorType` and `queryId` are unchanged.
Exceptions thrown by a `RowHandler` (which may come from another query)
pass through unchanged.

`stripTrailingSemicolon()` runs on the caller's SQL before wrapping
(a `;` inside the quoted statement is a Trino syntax error), and
`mapImmediateLocation()` strips it the same way before counting lines, so
a `;` on its own last line can't shift the `USING` line.

### 5.4 Prepared-statement headers

`detail::SessionUpdate` gains:

```cpp
std::map<std::string, std::string>  addedPrepare;        // X-Trino-Added-Prepare (SQL decoded)
std::vector<std::string>            deallocatedPrepare;  // X-Trino-Deallocated-Prepare (names decoded)
```

- `applyHeader()` parses `X-Trino-Added-Prepare: name=value[,name=value...]`.
  Splitting on `,` is safe because commas in the SQL are encoded (`%2C`).
  Names and values are `urlDecode()`d (`+` is a space, which the server
  uses). Repeated headers and empty entries are accepted. An empty name,
  an entry without `=`, or a bad escape throws `ProtocolException`.
- `X-Trino-Deallocated-Prepare: name[,name...]`, decoded the same way.
- A later add or deallocate of the same name within one statement wins,
  as for session properties.
- Both header names leave the unsupported list.

`Client` gains `std::map<std::string, std::string> prepared_`, applied in
`runQuery()` with the other state changes (only after the statement
completes successfully).

`submitQuery()` sends a single comma-joined header (the verified form),
built by `detail::preparedStatementHeader()` so it can be unit-tested:

```
X-Trino-Prepared-Statement: p1=<urlEncode(sql1)>,p2=<urlEncode(sql2)>
```

Names are sent as received, `urlEncode()`d so they can't break the header.
The SQL text is the server's own reformatted version from
`X-Trino-Added-Prepare`.

**Header size:** every prepared statement is re-sent on every request.
Above roughly 16-64 KB in total (server setting
`http-server.max-request-header-size`), Trino answers HTTP 431, which
surfaces as `TrinoException("HTTP 431 ...")`. The README recommends
`query(sql, params)` over many or large named statements, and
`DEALLOCATE PREPARE` when done.

### 5.5 Public API

```cpp
namespace trino {

/** A value bound to a '?' parameter, rendered as a Trino SQL literal. **/
class Param {
public:
    Param ( std::nullptr_t );
    Param ( std::nullopt_t );
    Param ( bool v );
    template <typename T, /* integral, not bool, not char / wchar_t / char16_t / char32_t */>
    Param ( T v );
    Param ( double v );
    Param ( float v );
    Param ( const char * v );               // nullptr -> NULL
    Param ( const std::string & v );
    Param ( std::string_view v );
    template <typename T>
    Param ( const std::optional<T> & v );   // nullopt -> NULL
    template <typename T /* not char */>
    Param ( T * ) = delete;                 // other pointers would become bool

    static Param  decimal   ( std::string_view text );
    static Param  date      ( std::string_view text );
    static Param  time      ( std::string_view text );
    static Param  timestamp ( std::string_view text );
    static Param  varbinary ( std::string_view bytes );
    static Param  typed     ( std::string_view type, std::string_view text );

    /** The SQL literal, e.g. 'it''s' or DOUBLE 'NaN'. **/
    const std::string &  literal() const;

private:
    std::string  literal_;    // rendered once, at construction
};

using Params = std::vector<Param>;

std::string  sqlLiteral      ( const Param & p );    // == p.literal()
std::string  quoteIdentifier ( const std::string & name );
std::string  quoteIdentifier ( const std::vector<std::string> & parts );
std::string  quoteIdentifier ( std::initializer_list<std::string> parts );

class Client {
    ...
    QueryResult    query   ( const std::string & sql, const Params & params );
    QueryResult    query   ( const std::string & sql, std::initializer_list<Param> params );
    QueryResult    query   ( const std::string & sql, const Params & params,
                             const RowHandler & handler );
    QueryResult    query   ( const std::string & sql, std::initializer_list<Param> params,
                             const RowHandler & handler );
    ExecuteResult  execute ( const std::string & sql, const Params & params );
    ExecuteResult  execute ( const std::string & sql, std::initializer_list<Param> params );

    /** Named prepared statements (name -> SQL) sent with every request.
      * Updated by successful PREPARE and DEALLOCATE PREPARE statements.
     **/
    const std::map<std::string, std::string> &  preparedStatements() const;
};

}
```

Rendering at construction means invalid input (`Param::typed()` type name,
out-of-range unsigned, invalid UTF-8) throws where the value is created,
and `Param` holds no variant.

Usage:

```cpp
auto r = client.query("SELECT name FROM users WHERE id = ? AND region = ?",
                      { 42, region });

client.execute("INSERT INTO t (id, d, amt) VALUES (?, ?, ?)",
               { id, trino::Param::date("2026-01-02"), trino::Param::decimal("12.34") });

client.query("SELECT * FROM " + trino::quoteIdentifier({ "hive", "web", table }));
```

**Overload resolution** (checked with a GCC 13 mock of these signatures;
clang isn't installed here):
- `std::function` (the `RowHandler`) also accepts `nullptr`, so with only
  the `Params` overloads `query(sql, { nullptr })`, a single NULL
  parameter, is ambiguous. The `std::initializer_list<Param>` overloads fix
  that: C++ prefers an `initializer_list` parameter for a braced list. They
  forward to the `Params` versions.
- With them, `{ 42, "x" }`, `{ nullptr }`, `{ std::nullopt }`, `{ 42 }` and
  `{ s }` bind as parameters; a lambda binds as the `RowHandler`; a `Params`
  variable binds to the vector overloads, with and without a handler.
- `query(sql, {})` compiles as "no parameters", the same as `query(sql)`.
- `{ 'c' }` doesn't compile: `char` is excluded from the integral
  constructor so a character can't silently become a number.
  `int8_t` / `uint8_t` (`signed char` / `unsigned char`) are numbers.
- `long double` doesn't compile (ambiguous between `double` and `float`),
  and pointers other than `char *` are deleted rather than becoming `bool`.

### 5.6 `selectAll()`

`selectAll(table, limit)` concatenates `table` unquoted. Per §10,
question 2, it stays as-is (it takes a possibly qualified name, which
can't be quoted as one string). Its documentation now says that `table`
must be trusted, and new overloads
`selectAll(const std::vector<std::string> & nameParts, limit)` and
`selectAll(std::initializer_list<std::string> nameParts, limit)` use
`quoteIdentifier()`. The `initializer_list` overload is needed for the same
reason as in §5.2: `selectAll({ "web", "t" })` would otherwise be ambiguous
with the `std::string` overload.

On Trino 484 (Iceberg): `selectAll({ "default", "t UNION SELECT 1" })`
fails with `TABLE_NOT_FOUND` for the whole text as one name, and a
mixed-case table is also found by its lower-case spelling. Iceberg's
metastore rejects table names containing spaces or `"` ("not a valid
object name"), so those are a connector limit, not a quoting issue.

## 6. Compatibility

- **Additive API:** `Param`, `Params`, `sqlLiteral()`,
  `quoteIdentifier()`, the `params` overloads, `preparedStatements()`.
- **Behavior change:** `PREPARE` and `DEALLOCATE PREPARE` succeed instead
  of throwing `ProtocolException`, and later `EXECUTE name` works.
- **Server requirement:** the `params` overloads need Trino 418 or later
  (`EXECUTE IMMEDIATE`). Older servers fail with a `SYNTAX_ERROR`, which
  the README mentions. Code that doesn't pass params is unaffected.
- `Client` gains a `prepared_` member (static library, no ABI concern).

## 7. Testing

**Unit tests** (`test/trino-protocol-test.cpp`, no server):
- `sqlLiteral()` for every row of §5.1, including:
  - `INT64_MIN` / `INT64_MAX`, `uint64` above `INT64_MAX` throws;
  - doubles: `0.1`, `1e308`, `5e-324`, `-0.0`, NaN, ±infinity, and that
    `std::to_chars` output parses back to the same value;
  - strings with `'`, `''`, NUL, `\`, newlines, multi-byte UTF-8;
    invalid UTF-8 (per §10, question 3);
  - `Param::typed()` accepting `uuid` / `IpAddress` / `t_2` and rejecting
    `double precision`, `varchar(3)`, `a;`, `a--`, `a/*`, quotes, NUL,
    non-ASCII.
- `quoteIdentifier()`: plain, embedded `"`, dots, empty and NUL rejected,
  multi-part.
- `wrapExecuteImmediate()`: quote doubling, no params, several params,
  `;` stripped first.
- `mapImmediateLocation()`: every §3 case, and a position on the `USING`
  line (nullopt).
- `remapImmediateError()`: mapped message prefix, `USING`-line error
  (-1 / -1, message kept), message without a prefix, non-matching prefix.
- `applyHeader()`: the exact `X-Trino-Added-Prepare` value from §3 (decodes
  to the server's multi-line SQL), comma-joined adds, deallocate, add then
  deallocate in one statement, bad escape, empty name.
- Overload set: each §5.5 call shape checked at compile time against the
  real `Client` (SFINAE detection, `static_assert`), including
  `{ 'c' }`, a pointer, and `execute(sql, params, handler)` *not*
  compiling. Which overload runs is covered by the integration test.

**Integration** (`test/trino-integration-test.cpp`, extends the opt-in
test):
- `query(sql, params)` with one value of each §5.1 kind, read back and
  compared: `INT64_MIN`, NaN, `it's`, NUL, emoji, `DECIMAL(38, 9)`,
  `TIMESTAMP WITH TIME ZONE` (millisecond value; see §3, datetime
  precision), `X'00FF'`.
- Injection attempt: `name = ?` with `x' OR '1'='1` returns no rows.
- `execute()` `INSERT` / `UPDATE` / `DELETE` with params: counts.
- Error mapping: the §3 statements (doubled quotes, line 3, non-ASCII,
  emoji, missing table), through `params`, report the same `line()` /
  `column()` as without. A bad parameter literal
  (`Param::date("2026-13-45")`) reports -1 / -1.
- Wrong parameter count: `INVALID_PARAMETER_USAGE`, reported at 1:1.
- `PREPARE` / `EXECUTE ... USING` / `DESCRIBE INPUT` / `DEALLOCATE PREPARE`;
  `EXECUTE` after deallocate fails with `NOT_FOUND`.
- **Verified:** mixed-case names (`PREPARE MyStmt`, then `EXECUTE mystmt`)
  fail with `NOT_FOUND`; names are case-sensitive (§3).
- **Verified:** `SET SESSION x = ?` through `execute(sql, params)` still
  returns the `X-Trino-Set-Session` header (§3).
- `quoteIdentifier()` / `selectAll(nameParts)` on a mixed-case scratch
  table, and a name part carrying `UNION SELECT` (→ `TABLE_NOT_FOUND`).
  Names with a space or `"` are rejected by the Iceberg metastore (§5.6),
  so those are covered by unit tests only.

**Hygiene:** warning-free with `-Wall -Wextra`; unit and integration tests
under ASan/UBSan.

## 8. Rollout

1. ~~`Param`, `sqlLiteral()`, `quoteIdentifier()` and their unit tests.~~
   Done.
2. ~~`detail::wrapExecuteImmediate()`, `detail::mapImmediateLocation()` and
   unit tests.~~ Done, plus `detail::remapImmediateError()`.
3. ~~`query` / `execute` `params` overloads, `runQuery()` error remapping,
   overload compile check.~~ Done.
4. ~~Prepared-statement headers: `SessionUpdate`, `applyHeader()`,
   `submitQuery()`, `preparedStatements()`, unit tests.~~ Done.
5. ~~`selectAll()` per §10, question 2.~~ Done.
6. ~~Integration tests (§7) against Trino 484, including the **verify**
   rows.~~ Done: 172/172 checks (387/387 unit), also clean under
   ASan/UBSan. Bound and plain statements report identical error name,
   position and message for all seven §3 statements. Finding: datetime
   results are rounded to milliseconds without the `PARAMETRIC_DATETIME`
   capability (§3); recorded for item 5, no change here.
7. ~~README (parameters, escaping helpers, prepared statements, header-size
   and Trino 418 notes), roadmap, version.~~ Done.

## 9. Alternatives Not Taken

- **Client-side substitution** (§4.1): needs a correct SQL lexer, and every
  gap is an injection bug.
- **`PREPARE` + `EXECUTE` for every `query(sql, params)`:** two round
  trips, a header-size ceiling, and client state, for no server-side gain.
- **`std::variant`-based `Param`:** rendering at construction is simpler
  and validates early. Item 4 only needs the rendered text.

## 10. Decisions

1. **Binding mechanism:** `EXECUTE IMMEDIATE` (§4.1). Requires Trino 418
   or later.
2. **`selectAll()`:** keep it, document that its argument must be trusted
   SQL, and add a `vector<string>` overload that quotes each name part.
3. **Invalid UTF-8 in string parameters:** rejected when the `Param` is
   constructed, with `std::invalid_argument`.
4. **Integer typing:** plain digits; Trino picks `integer` or `bigint` by
   magnitude.
5. **Version and branch:** 0.5.0, on a new branch created after `tca041`
   (0.4.1) is merged.
6. **`std::chrono`:** not in 0.5.0. Dates and times are passed as text via
   the `date` / `time` / `timestamp` factories.
