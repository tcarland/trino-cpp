# Design: Bulk Insert and Table Maintenance

Roadmap item 4 ([`roadmap.md`](../roadmap.md)). Builds on item 2
([`design-execute.md`](design-execute.md), `execute()` and `updateCount`)
and item 3 ([`design-prepared-statements.md`](design-prepared-statements.md),
`Param`, `sqlLiteral()` and `quoteIdentifier()`). Table maintenance
(§5.7) was added to the item during review: loading data in many
statements leaves many small files and snapshots behind, which Iceberg's
table procedures clean up.

| | |
|---|---|
| Status | Implemented and verified (all rollout steps in §8 done; decisions in §10 and §11) |
| Target version | Next minor version; developed on branch `tca051`, version bumped later |
| Requires | Items 2 and 3 |
| Verified against | Trino 484, Iceberg connector (probe results in §3) |

---

## 1. Problem

1. **Loading many rows takes hand-written SQL.** Callers either run one
   `INSERT` per row (about 0.4 s each on Iceberg, §3) or build a multi-row
   `VALUES` list themselves. That means escaping every value, and splitting
   the list to stay under Trino's statement-size limit.
2. **The size limit is easy to get wrong.** Trino limits statement text to
   1,000,000 characters, counted in Java (UTF-16) units, not bytes or code
   points (§3). Going over it fails the whole statement with
   `QUERY_TEXT_TOO_LARGE`.
3. **Failures are hard to act on.** When statement 7 of 20 fails, the
   caller needs to know which rows were committed and, where possible,
   which input row caused the error. Line and column numbers inside
   generated SQL mean nothing to the caller.
4. **Loads leave the table fragmented.** Every `INSERT` adds a data file,
   a manifest and a snapshot (§3). Compacting them takes `ALTER TABLE ...
   EXECUTE` statements whose names, arguments and retention rules callers
   have to look up, and whose results arrive as metric rows.

## 2. Goals and Non-Goals

**Goals**
- `Client::insert(table, columns, rows)`: insert rows of `trino::Param`
  values into a table, split into multi-row `INSERT ... VALUES`
  statements.
- A streaming form that pulls rows from a callback, so the input doesn't
  have to be held in memory.
- Batches bounded by row count and by statement size, with the size
  counted exactly as Trino counts it.
- A result with the rows inserted and the query IDs, and an exception
  that says how many rows were committed and, when the server's error
  location allows, which input row failed.
- An optional per-statement progress callback.
- Table maintenance (§5.7): a generic, injection-safe way to run a table
  procedure (`ALTER TABLE ... EXECUTE`), and Iceberg conveniences for
  `optimize`, `optimize_manifests`, `expire_snapshots` and
  `remove_orphan_files`, returning their metrics. Run manually by the
  caller; `insert()` never runs them itself.

**Non-goals**
- Atomic multi-statement loads. There's no transaction support until
  item 5, so each statement commits on its own (§5.6).
- Parallel statements. Iceberg commits from concurrent writers to the same
  table conflict and retry, and the coordinator does the work anyway.
- Client-side type checking. A `Param` carries only its rendered literal,
  not a type, so a column mixing strings and numbers is caught by Trino
  (§3).
- File-based loading (writing Parquet or ORC to object storage). That's
  the right tool for millions of rows; the README points to it (§8).
- `INSERT ... SELECT` and CTAS helpers. `execute()` already runs them in
  one statement (§10, question 5).
- Retries. An `INSERT` isn't idempotent.
- Automatic maintenance after `insert()`, and scheduling. Compaction cost
  and retention policy are the caller's decisions.
- `ANALYZE` and connector-level procedures called with `CALL`
  (`system.rollback_to_snapshot`, `register_table`, ...). `execute()` runs
  them.

## 3. Trino Behavior (probed on Trino 484, Iceberg)

**Cost per statement.** Each `INSERT` is one Iceberg commit: one new
snapshot and at least one new data file. Rows `(bigint, varchar, double)`,
about 37 characters each, one per line:

| Rows per statement | Statement size | Time | Rows/s |
|---|---|---|---|
| 1 | 85 | 464 ms | 2 |
| 100 | 3 K | 428 ms | 230 |
| 1,000 | 34 K | 659 ms | 1,500 |
| 5,000 | 181 K | 988 ms | 5,100 |
| 10,000 | 366 K | 1,654 ms | 6,000 |
| 20,000 | 756 K | 2,300 ms | 8,700 |
| 100,000 (one `bigint` column) | 500 K | 5,750 ms | 17,000 |

The fixed cost of about 0.4 s dominates small batches, so batches should
be as large as the size limit allows. These are single measurements over
the internet; only the shape is meaningful. Seven `INSERT`s left seven
data files and eight snapshots (including `CREATE TABLE`). Text layout
doesn't matter: 5,000 rows on one line took the same time as one row per
line.

**Size limit.**

| Statement | Result |
|---|---|
| 1,155,604 characters | `QUERY_TEXT_TOO_LARGE: Query text length (1155604) exceeds the maximum length (1000000)`, no position |
| Exactly 1,000,000 characters, each `☃` (3 UTF-8 bytes): about 3 MB | accepted |
| 499,971 `😀` (4 bytes each, 2 UTF-16 units each), 999,942 units in total | accepted |
| The same plus one more `😀`: 1,000,002 units | rejected, length reported as `1000002` |

So the limit is `String.length()`: one unit per code point, two for code
points above U+FFFF. The limit is the server's `query.max-length`
setting, which administrators can change.

**Error locations.** With one row per line (row *k* starting on line
*k* + 2):

| Error | Reported |
|---|---|
| `DATE '2026-13-45'` in row 3 | `INVALID_LITERAL` at line 4, col 5: the row's line |
| Same, after a row containing a string with two newlines | line 6: the line numbers include the newlines inside strings |
| `DECIMAL '1.x'` | `INVALID_LITERAL` at the row's line |
| `CAST(DATE '...' AS varchar)` in the middle of a row | `INVALID_LITERAL` at the row's line, col 10 |
| A string in a `bigint` column in one row, numbers in the others | `TYPE_MISMATCH` at 1:54 (the `VALUES` keyword): `Values rows have mismatched types: row(integer, varchar(1), double) vs row(varchar(1), ...)` |
| A row with too few values | `TYPE_MISMATCH` at 1:54: `Values rows have mismatched sizes: 3 vs 2` |
| `CAST('zz' AS bigint)` | `INVALID_CAST_ARGUMENT`, no position |
| `3000000000` into an `integer` column | `NUMERIC_VALUE_OUT_OF_RANGE`, no position |

Only literal errors identify a row. With item 3's `Param`, those come
from text passed to `Param::decimal()`, `date()`, `time()`, `timestamp()`
and `typed()`, which Trino checks. All other `Param` kinds are checked
when they're constructed.

**Coercion.**

| Case | Result |
|---|---|
| A column that's `NULL` in every row | works |
| `integer` in one row, `bigint` in another | works |
| Integer literals into a `double` column; integer and `DOUBLE` mixed | works |
| `DOUBLE '1.25'` or an integer into `decimal(12, 2)` | works |
| `DECIMAL '1.255'` into `decimal(12, 2)` | works (rounded) |
| `DOUBLE` into `real` | works |
| `'2026-01-02'` into a `date` column, or a string into `timestamp(6)` | `TYPE_MISMATCH` at 1:1: `Insert query has mismatched column types: Table: [..., date, ...], Query: [..., varchar(10), ...]`; use `Param::date()` / `timestamp()` |
| `X'41'` into `varchar` | `TYPE_MISMATCH` at 1:1 |
| A column list that's a subset in a different order, `("name", "id")` | works; other columns get NULL |
| Quoted column names (`"ID"`) | works |

**Table maintenance.** Iceberg table procedures run as
`ALTER TABLE <t> EXECUTE <procedure>[(<name> => <value>, ...)] [WHERE ...]`.
After five single-row `INSERT`s: 5 data files, 5 manifests, 6 snapshots.

| Statement | Result |
|---|---|
| `EXECUTE optimize` | `updateType` `ALTER TABLE EXECUTE`, columns `metric_name varchar, metric_value bigint`: `rewritten_data_files_count 5`, `removed_delete_files_count 0`, `added_data_files_count 2`; table now has 2 files |
| `EXECUTE optimize(file_size_threshold => '10MB')` | same metrics |
| `EXECUTE optimize(file_size_threshold => 'abc')` | `INVALID_PROCEDURE_ARGUMENT` at the argument: `size is not a valid data size string: abc` |
| `EXECUTE optimize(nope => 1)` | `INVALID_PROCEDURE_ARGUMENT`: `property 'nope' does not exist` |
| `EXECUTE optimize WHERE part = 'a'` (partition column) | works, only that partition |
| `EXECUTE optimize WHERE id > 2` (not a partition column, or an unpartitioned table) | `GENERIC_INTERNAL_ERROR: Unexpected FilterNode found in plan` |
| `EXECUTE optimize_manifests` | `rewritten_manifests_count 2`, `added_manifests_count 1`, `kept_manifests_count 0`, `processed_manifest_entries_count 2`; 1 manifest left |
| `EXECUTE expire_snapshots(retention_threshold => '0s')` | `INVALID_PROCEDURE_ARGUMENT: Retention specified (0.00s) is shorter than the minimum retention configured in the system (7.00d)` (session property `iceberg.expire_snapshots_min_retention`) |
| Same, after `setSessionProperty("iceberg.expire_snapshots_min_retention", "0s")` | works: 6 snapshots → 1, but **no metric rows** (columns present, 0 rows) |
| `EXECUTE expire_snapshots`, `expire_snapshots('7d')` | work (default and positional argument), no rows |
| `EXECUTE remove_orphan_files(retention_threshold => '7d')` | `processed_manifests_count`, `active_files_count`, `scanned_files_count`, `deleted_files_count`, `deleted_bytes` |
| Same with `'0s'` | rejected like `expire_snapshots` (`iceberg.remove_orphan_files_min_retention`); with the session property lowered: `deleted_files_count 2`, `deleted_bytes 634` |
| `EXECUTE drop_extended_stats` | `removed_statistics_count 7` |
| `EXECUTE rollback_to_snapshot(snapshot_id => <id>)`, or positional `rollback_to_snapshot(<id>)` | works: the table is back at that snapshot; **no metric rows** |
| `EXECUTE rollback_to_snapshot` (no argument) | `GENERIC_INTERNAL_ERROR` (a Java NPE), not an argument error |
| `EXECUTE rollback_to_snapshot(snapshot_id => 12345)` | `GENERIC_INTERNAL_ERROR: Cannot roll back to unknown snapshot id: 12345` |
| `EXECUTE add_files(location => 's3://...', format => 'PARQUET' [, recursive_directory => 'fail'])` | arguments accepted; with a missing location: `ICEBERG_COMMIT_ERROR: Failed to add files: Failed to list location` |
| `EXECUTE add_files(location => ...)` (no `format`) | `INVALID_PROCEDURE_ARGUMENT: Required procedure argument 'format' is missing` (no position) |
| `EXECUTE add_files(...)` on a partitioned table | `INVALID_PROCEDURE_ARGUMENT: The procedure does not support partitioned tables` |
| `EXECUTE add_files_from_table(schema_name => 'default', table_name => 'x' [, partition_filter => map(ARRAY['p'], ARRAY['x']), recursive_directory => 'fail'])` | arguments accepted; with a missing source table: `NOT_FOUND: Table 'default.x' not found` |
| `EXECUTE set_current_snapshot`, `cherrypick_snapshot`, `rewrite_data_files`, `rewrite_manifests`, `vacuum`, `migrate`, `register_table` | `PROCEDURE_NOT_FOUND`: Spark-only, or `CALL` procedures rather than table procedures |
| `system.metadata.table_procedures`, `system.metadata.procedures` | `TABLE_NOT_FOUND`: Trino has no table listing table procedures, so the list above was found by probing |
| `SHOW SESSION LIKE 'iceberg.%retention%'` | `iceberg.expire_snapshots_min_retention` and `iceberg.remove_orphan_files_min_retention`, both `varchar`, default `7.00d` |
| `EXECUTE no_such_proc` | `PROCEDURE_NOT_FOUND: Table procedure not registered: NO_SUCH_PROC` |
| Missing table | `TABLE_NOT_FOUND` at 1:7 |
| Quoted name `"iceberg"."default"."t"` | works |
| `EXECUTE optimize(file_size_threshold => ?) WHERE part = ?` through `query(sql, params)` | `INVALID_PARAMETER_USAGE: expected 0 but found 2`: table procedures can't take bound parameters, so arguments are written as literals |

The Iceberg table procedures on Trino 484 are therefore `optimize`,
`optimize_manifests`, `drop_extended_stats`, `rollback_to_snapshot`,
`expire_snapshots`, `remove_orphan_files`, `add_files` and
`add_files_from_table`. The success path of the two `add_files`
procedures needs data files or a Hive table to import. The test server
has neither, so the integration test covers only their error paths.

## 4. Approach

### 4.1 Literals inline, not `EXECUTE IMMEDIATE`

Each statement is written out in full:

```
INSERT INTO "cat"."sch"."t" ("id", "name") VALUES
(1, 'a'),
(2, 'it''s')
```

The values are `Param` literals (item 3), which are safe by construction:
every value is generated from a number or bool, or is quoted with `'`
doubled. Compared with `execute(sql, params)` (`EXECUTE IMMEDIATE ... USING`):

| | Inline literals (chosen) | `EXECUTE IMMEDIATE` |
|---|---|---|
| Size | the literals only | the literals plus a quoted copy of the statement |
| Error lines | the row's own line | values sit on the `USING` line, so there's no row (item 3 reports -1 / -1) |
| Minimum Trino | any | 418 |
| Safety | `Param` rendering | `Param` rendering (same) |

### 4.2 Batching

Rows are added to the current statement until the next row would exceed
`maxRows` or `maxChars`, then the statement runs through `execute()` and a
new one starts. Batches keep input order and run one at a time, so when
statement *n* fails, every row before it has been committed and none
after it has been sent. A caller can resume from
`InsertException::rowsInserted()`.

Size is counted the way Trino counts it (§3), over the whole statement:
one unit per UTF-8 lead byte, plus one more for each 4-byte sequence.
`Param` strings are valid UTF-8 (item 3), so the count is exact.

## 5. Internal Design

### 5.1 Public API

```cpp
/** The outcome of Client::insert(). **/
struct InsertResult {
    int64_t                    rows       = 0;   // rows in committed statements
    size_t                     statements = 0;
    std::vector<std::string>   queryIds;         // one per statement
};

/** Limits and hooks for Client::insert(). **/
struct InsertOptions {
    size_t  maxRows  = 10000;     // rows per INSERT statement
    size_t  maxChars = 1000000;   // statement size in UTF-16 units (Trino's query.max-length)

    /** Called after each statement commits, with the running totals. **/
    std::function<void ( const InsertResult & )>  onBatch;
};

/** Supplies rows one at a time: fill `row` and return true, or return
  * false when there are no more rows. `row` is cleared before each call.
 **/
using RowSource = std::function<bool ( Params & row )>;

class Client {
    ...
    InsertResult  insert ( const std::vector<std::string> & table,
                           const std::vector<std::string> & columns,
                           const std::vector<Params>      & rows,
                           const InsertOptions            & options = {} );

    InsertResult  insert ( const std::vector<std::string> & table,
                           const std::vector<std::string> & columns,
                           const RowSource                & source,
                           const InsertOptions            & options = {} );
};
```

- **`table`** is a list of name parts, quoted with `quoteIdentifier()`:
  `{ "t" }` (the current catalog and schema), `{ "sch", "t" }` or
  `{ "cat", "sch", "t" }`. There's no unquoted string form, so table names
  from input can't carry SQL, unlike `selectAll(string)`. Braced lists
  work: `client.insert({ "web", "events" }, { "id", "name" }, rows)`.
- **`columns`** are quoted the same way. An empty list omits the column
  list, so each row must supply every table column in table order.
- **`rows`**: every row must have `columns.size()` values, or, with no
  column list, as many values as the first row.
- `rows` is read in place (const reference). `Param` literals are already
  rendered, so the work per row is a string append.
- No rows: nothing is sent, and the result is all zeros.

`InsertResult::rows` counts the rows we sent in committed statements.
Iceberg reports `updateCount` equal to that; a connector that doesn't
report a count still gets the right total.

### 5.2 Exceptions

```cpp
/** Client::insert() stopped part-way. Rows before failedRow() were
  * committed; failedRow() onwards were not, except when
  * outcomeUnknown() (see below).
 **/
class InsertException : public TrinoException {
public:
    const InsertResult &  result() const;        // committed so far (rows, statements, queryIds)
    int64_t               rowsInserted() const;  // == result().rows
    int64_t               failedRow() const;     // first input row of the failed statement
    int64_t               failedCount() const;   // rows in the failed statement
    int64_t               row() const;           // the input row Trino pointed at, or -1
    bool                  outcomeUnknown() const;

    /** The server's error, when there was one: errorName(), message(),
      * queryId(). Its line()/column() refer to the generated SQL.
     **/
    const std::optional<QueryException> &  queryError() const;
};
```

What causes each kind of failure:

| Failure | Thrown | `queryError()` | `row()` | `outcomeUnknown()` |
|---|---|---|---|---|
| Bad literal text (`Param::date("2026-13-45")`) | `InsertException` | set (`INVALID_LITERAL`) | the row | false |
| Other query error (`TYPE_MISMATCH`, out of range, permission, missing table) | `InsertException` | set | -1 | false |
| Transport or HTTP error while the statement ran | `InsertException` | empty; `what()` has the cause | -1 | **true** |
| `ProtocolException` (unreadable response) | `InsertException` | empty | -1 | **true** |
| Wrong number of values in a vector row | `std::invalid_argument` before anything is sent | | | |
| Wrong number of values from a `RowSource`, or a single row larger than `maxChars` | `InsertException` (earlier statements may have committed; rows queued for the next statement are not sent) | empty | the row | false |
| Exception thrown by the `RowSource` or `onBatch` | passes through unchanged | | | |

For the problems found before sending (the `RowSource` and size rows),
no statement failed, so `failedRow()` is the row and `failedCount()` is
0. In every case the resume point is `rowsInserted()`.

The `InsertException` message reads like
`insert failed at rows 20000-29999 (20000 rows committed): INVALID_LITERAL: line 4:5: '2026-13-45' is not a valid DATE literal (row 20002)`;
when the outcome is unknown it says `(... rows committed; the failed statement may have committed too)`.

`outcomeUnknown()`: if the connection fails after the statement was
submitted, the coordinator may still finish the `INSERT`. Trino abandons a
query when its client stops polling, so it usually fails, but not if it
was already committing. The caller has to check the table (e.g. count
rows by a batch key) before resuming.

`row()` and the source-row errors refer to the row's position in the
input: the vector index, or the number of rows the `RowSource` had
returned before it.

### 5.3 Statement builder (`detail`, unit-tested without a server)

```cpp
namespace detail {

/** UTF-16 length of UTF-8 text: Trino's query-length measure. **/
size_t  utf16Length ( std::string_view text );

/** Builds one INSERT statement at a time and maps error lines to rows. **/
class InsertBuilder {
public:
    InsertBuilder ( std::string header, size_t maxRows, size_t maxChars );

    /** Appends the row if it fits; false if the statement is full. Throws
      * std::length_error if the row can't fit even in an empty statement.
     **/
    bool  add ( const Params & row );

    bool                 empty() const;
    size_t               rows()  const;
    const std::string &  sql()   const;
    void                 clear();            // start the next statement

    /** Row index within this statement for a server error line, if any. **/
    std::optional<size_t>  rowForLine ( int line ) const;

private:
    std::string          header_;       // "INSERT INTO <t> (<cols>) VALUES"
    std::string          sql_;
    size_t               units_;        // utf16Length(sql_)
    std::vector<int>     rowLines_;     // first line of each row (1-based)
    int                  lines_;        // lines in sql_
    size_t               maxRows_, maxChars_;
};

/** "INSERT INTO <quoted table> [(<quoted columns>)] VALUES" **/
std::string  insertHeader ( const std::vector<std::string> & table,
                            const std::vector<std::string> & columns );

}
```

- Each row is `\n(` + literals joined by `, ` + `)`, with `,` before the
  newline on every row after the first. The size of a row is computed
  before it's appended, and the line count includes any newlines inside
  the literals, so `rowForLine()` handles multi-line strings (§3).
- `add()` checks first whether the row could fit in an empty statement,
  and throws `std::length_error` if not, even with rows queued, so an
  oversized row is reported before a batch is flushed for nothing. A
  refused row (`false`) always fits after `clear()`.
- Declared in the internal header `src/trino-insert.h` (not installed),
  implemented in `src/trino-insert.cpp`; `units()` exposes the current
  size for tests.
- `rowForLine(L)` returns the last row whose first line is ≤ L, or
  nullopt for the header lines.
- The header's own lines are counted too, so a quoted column name
  containing a newline doesn't break the mapping.

### 5.4 `Client::insert()`

```
header = insertHeader(table, columns)          // throws invalid_argument for bad names
width  = columns.size(), or the first row's size if there's no column list
for each row:
    check row.size() == width
    if ( ! builder.add(row) ):
        flush()
        builder.add(row)                       // fits: an empty statement takes any row that fits at all
flush()

flush():
    try   er = execute(builder.sql())
    catch QueryException:     throw InsertException(..., row = rowForLine(ex.line()))
    catch TrinoException:     throw InsertException(..., outcomeUnknown = true)
    result.rows += builder.rows(); result.statements++; result.queryIds.push_back(er.queryId)
    if ( options.onBatch ) options.onBatch(result)
    builder.clear()
```

The vector overload checks every row's width before sending anything,
then shares the loop with the `RowSource` overload. `row()` is only
derived from `INVALID_LITERAL`-style errors whose line is past the header;
`TYPE_MISMATCH` at the `VALUES` keyword (line 1) gives -1 naturally.

`insert()` goes through `execute()`, so session headers, prepared
statements and `USE` state apply as usual. An `INSERT` changes none of
them.

### 5.5 Options validation

`maxRows` = 0 or `maxChars` smaller than an empty statement's header throw
`std::invalid_argument` before anything is sent.

### 5.6 Atomicity

Each statement is its own auto-commit transaction. A failure leaves the
earlier statements committed. This is documented, together with the
resume pattern:

```cpp
try {
    client.insert(table, columns, rows);
}
catch ( const trino::InsertException & ex ) {
    if ( ex.outcomeUnknown() )
        ...;                          // check the table first
    else
        resumeFrom(ex.rowsInserted());
}
```

Transactions (item 5) could later wrap the statements; `InsertOptions` is
where such a flag would go.

### 5.7 Table maintenance

Run by the caller after loading, never automatically. Two layers: a
generic `Client` method for any connector's table procedure, and
Iceberg-specific conveniences with named arguments.

```cpp
/** Arguments for a table procedure, in order: name => value. **/
using ProcedureArgs = std::vector<std::pair<std::string, Param>>;

/** The outcome of a table procedure (ALTER TABLE ... EXECUTE). **/
struct ProcedureResult {
    std::string                      queryId;
    std::map<std::string, int64_t>   metrics;   // metric_name -> metric_value; may be empty
    QueryResult                      result;    // the full result, for procedures with other output
};

class Client {
    ...
    /** ALTER TABLE <table> EXECUTE <procedure>(<name> => <value>, ...) [WHERE <where>].
      * `where` is inserted unquoted and must be trusted SQL.
     **/
    ProcedureResult  executeTableProcedure ( const std::vector<std::string> & table,
                                             const std::string              & procedure,
                                             const ProcedureArgs            & args  = {},
                                             const std::string              & where = "" );
};

namespace iceberg {

using Table = std::vector<std::string>;

struct OptimizeOptions {
    std::optional<std::string>  fileSizeThreshold;   // e.g. "128MB"; server default if unset
    std::string                 where;               // partition filter, trusted SQL
};

struct AddFilesOptions {
    std::optional<std::string>  recursiveDirectory;  // "true", "false" or "fail"; server default if unset
};

struct AddFilesFromTableOptions {
    std::map<std::string, std::string>  partitionFilter;     // partition column -> value; empty: all
    std::optional<std::string>          recursiveDirectory;
};

ProcedureResult  optimize           ( Client & client, const Table & table,
                                      const OptimizeOptions & options = {} );
ProcedureResult  optimizeManifests  ( Client & client, const Table & table );
ProcedureResult  dropExtendedStats  ( Client & client, const Table & table );
ProcedureResult  rollbackToSnapshot ( Client & client, const Table & table, int64_t snapshotId );
ProcedureResult  expireSnapshots    ( Client & client, const Table & table,
                                      std::optional<std::string> retentionThreshold = std::nullopt );
ProcedureResult  removeOrphanFiles  ( Client & client, const Table & table,
                                      std::optional<std::string> retentionThreshold = std::nullopt );
ProcedureResult  addFiles           ( Client & client, const Table & table,
                                      const std::string & location,
                                      const std::string & format,     // "ORC", "PARQUET" or "AVRO"
                                      const AddFilesOptions & options = {} );
ProcedureResult  addFilesFromTable  ( Client & client, const Table & table,
                                      const std::string & sourceSchema,
                                      const std::string & sourceTable,
                                      const AddFilesFromTableOptions & options = {} );

/** Sets <catalog>.expire_snapshots_min_retention and
  * <catalog>.remove_orphan_files_min_retention on the client's session.
  * `catalog` empty: the client's current catalog.
 **/
void  setMinRetention   ( Client & client, const std::string & duration,
                          const std::string & catalog = "" );
/** Resets both properties to the server default (7d). **/
void  resetMinRetention ( Client & client, const std::string & catalog = "" );
}
```

- **Statement:** `ALTER TABLE "cat"."sch"."t" EXECUTE optimize(file_size_threshold => '128MB')`.
  The table is quoted like `insert()`'s. The procedure and argument names
  must match `[A-Za-z_][A-Za-z0-9_]*` and are written unquoted (Trino
  upper-cases them, §3); anything else throws `std::invalid_argument`
  before a request is sent. Values are `Param` literals, written inline,
  because table procedures can't take bound parameters (§3). Durations
  and sizes are strings (`"7d"`, `"128MB"`), which Trino validates
  (`INVALID_PROCEDURE_ARGUMENT`). No arguments: no parentheses.
- **`where`:** inserted as written, like `selectAll(string)`, so it must
  be trusted. Values in it can be written with `sqlLiteral()`. Iceberg
  accepts only partition-column filters; anything else fails on the server
  with `GENERIC_INTERNAL_ERROR` (§3), which the doc comment and README
  call out.
- **Runs through `query()`**, not `execute()`, because the metrics come
  back as rows. `metrics` is filled when the result has the columns
  `metric_name` and `metric_value` (a `bigint`). Otherwise it's empty, and
  `result` has the rows. `expire_snapshots` returns no metric rows on
  Trino 484, even when it removed snapshots (§3).
- **Retention:** below 7 days, `expire_snapshots` and
  `remove_orphan_files` fail unless the catalog session properties are
  lowered. The procedures never lower them implicitly. The caller does it
  explicitly with `iceberg::setMinRetention(client, "1h")`, which is a
  shorthand for two `setSessionProperty()` calls. The properties are
  per-catalog (`<catalog>.expire_snapshots_min_retention`), so the
  catalog is the client's current one unless given; for a table in another
  catalog, pass its catalog. `catalog` and `duration` are passed through
  `setSessionProperty()`'s existing validation, and Trino checks the
  duration on the next statement. `resetMinRetention()` removes both.
  Both stay in effect for later statements on that client, like any
  session property.
- **Iceberg wrappers and their arguments** (names confirmed in §3):

  | Function | Statement |
  |---|---|
  | `optimize` | `optimize[(file_size_threshold => '...')] [WHERE ...]` |
  | `optimizeManifests` | `optimize_manifests` |
  | `dropExtendedStats` | `drop_extended_stats` |
  | `rollbackToSnapshot` | `rollback_to_snapshot(snapshot_id => <id>)` |
  | `expireSnapshots` | `expire_snapshots[(retention_threshold => '...')]` |
  | `removeOrphanFiles` | `remove_orphan_files[(retention_threshold => '...')]` |
  | `addFiles` | `add_files(location => '...', format => '...'[, recursive_directory => '...'])` |
  | `addFilesFromTable` | `add_files_from_table(schema_name => '...', table_name => '...'[, partition_filter => MAP(ARRAY[...], ARRAY[...])][, recursive_directory => '...'])` |

  Unset options are left out so the server's defaults apply.
  `partitionFilter` is written as
  `MAP(ARRAY['k1', 'k2'], ARRAY['v1', 'v2'])` with escaped strings; `Param`
  has no map kind, so `detail::varcharMapParam()` builds it as a `Param`
  (a friend of `Param`, so the public `Param` API doesn't change).
  `addFilesFromTable`'s source is in the target table's catalog (Trino
  takes only a schema and a table name).
- **Errors** are the usual `QueryException`s (`TABLE_NOT_FOUND`,
  `PROCEDURE_NOT_FOUND`, `INVALID_PROCEDURE_ARGUMENT`). Their positions
  refer to the generated statement. Some failures come back as
  `GENERIC_INTERNAL_ERROR` (an unknown snapshot id, a `WHERE` on a
  non-partition column); the doc comments call these out.
- The `iceberg::` functions are thin wrappers over
  `executeTableProcedure()`, so other connectors' procedures (Delta Lake
  `optimize` / `vacuum`, ...) work through the generic method without new
  code.

Internal (`detail`, unit-tested; `src/trino-maintenance.h`, not
installed, except `varcharMapParam()`, which is declared in the public
header so `Param` can befriend it):

```cpp
bool  isProcedureName ( const std::string & name );   // [A-Za-z_][A-Za-z0-9_]*

std::string  tableProcedureSql ( const std::vector<std::string> & table,
                                 const std::string & procedure,
                                 const ProcedureArgs & args,
                                 const std::string & where );

std::map<std::string, int64_t>  procedureMetrics ( const QueryResult & result );

Param  varcharMapParam ( const std::map<std::string, std::string> & m );   // MAP(ARRAY[...], ARRAY[...])
```

## 6. Compatibility

- **Additive API:** `InsertOptions`, `InsertResult`, `RowSource`,
  `InsertException`, the two `insert()` overloads, `ProcedureArgs`,
  `ProcedureResult`, `Client::executeTableProcedure()`, and the
  `trino::iceberg` types and functions (including `setMinRetention()` /
  `resetMinRetention()`). `Param` gains a `detail` friend only; its
  public API is unchanged.
- No behavior change for existing calls. No new dependencies.
- Works with any Trino version (no `EXECUTE IMMEDIATE`).

## 7. Testing

**Unit tests** (`test/trino-protocol-test.cpp`, no server):
- `utf16Length()`: ASCII, 2- and 3-byte sequences (1 unit each), `😀`
  (2 units), empty.
- `insertHeader()`: one, two and three name parts; with and without
  columns; quoting (`we"ird`); empty table list and empty names throw.
- `InsertBuilder`:
  - the exact SQL text for two rows;
  - splits at `maxRows`;
  - splits at `maxChars` exactly: a statement of exactly `maxChars`
    units is accepted, one more is not; this includes emoji rows;
  - a single oversized row throws `std::length_error`;
  - `rowForLine()` for the header, each row, and rows after multi-line
    strings;
  - `clear()` resets everything.
- `Client::insert()` validation against an unreachable URI (nothing may
  be sent): a vector row of the wrong width throws `std::invalid_argument`;
  `maxRows = 0` throws; an empty row list returns zeros without a request.
- `tableProcedureSql()`: no arguments (no parentheses), several arguments
  in order, string values with `'`, a `WHERE`, quoted table parts;
  invalid procedure and argument names (`a b`, `a;`, `1a`, empty) throw.
- `procedureMetrics()`: the §3 `optimize` result, an empty result with
  the metric columns, a result with other columns (empty map), a NULL
  value (skipped).
- `varcharMapParam()`: empty map, one and two entries, keys and values
  with `'`.
- `setMinRetention()` / `resetMinRetention()` (no server needed): both
  properties set under the client's catalog, or under an explicit
  catalog; reset removes both.
- `executeTableProcedure()` with an invalid name against an unreachable
  URI throws `std::invalid_argument` (no request).

**Integration** (`test/trino-integration-test.cpp`):
- 25,000 rows with a small `maxRows` (e.g. 10,000) and every `Param`
  kind: three statements, `onBatch` called three times, counts and a
  checksum (`count`, `sum(id)`, `count(DISTINCT name)`) read back.
- `RowSource` producing rows, with `maxChars` set low enough to force
  size-based splits; include multi-byte and emoji strings.
- A column subset in a different order; no column list.
- Failure in the second statement from a bad `Param::date()`: the first
  statement is committed, `rowsInserted()`, `failedRow()` and `row()`
  are exact, and `queryError()->errorName()` is `INVALID_LITERAL`.
- `TYPE_MISMATCH` (a string into a `date` column): `row()` is -1.
- Missing table: `InsertException` with `TABLE_NOT_FOUND`, nothing
  committed.
- Mixed-case table name through the name parts.
- Maintenance, on a table loaded by `insert()` with a small `maxRows` so
  it has several files and snapshots:
  - `iceberg::optimize()`: `rewritten_data_files_count` equals the file
    count before (`$files`), and the file count drops; row count unchanged;
  - `iceberg::optimizeManifests()`: metrics present, one manifest left;
  - `iceberg::expireSnapshots("0s")` fails with
    `INVALID_PROCEDURE_ARGUMENT`; after `iceberg::setMinRetention(client, "0s")`
    it leaves one snapshot; `resetMinRetention()` afterwards;
  - `iceberg::removeOrphanFiles()`: the five metrics are present;
  - `iceberg::dropExtendedStats()`: `removed_statistics_count` present;
  - `iceberg::rollbackToSnapshot()` to an earlier snapshot from
    `$snapshots`: the row count goes back; an unknown id fails;
  - `iceberg::addFiles()` / `addFilesFromTable()`: argument errors
    (`ICEBERG_COMMIT_ERROR` for a missing location, `NOT_FOUND` for a
    missing source table) show the arguments are accepted; the success
    path is not tested (no Hive table or importable location on the test
    server); `addFiles()` on a partitioned table gives
    `INVALID_PROCEDURE_ARGUMENT`;
  - `optimize` with a `where` on a partition column of a partitioned
    table;
  - a bad `fileSizeThreshold` gives `INVALID_PROCEDURE_ARGUMENT`;
    `executeTableProcedure(t, "no_such_proc")` gives `PROCEDURE_NOT_FOUND`.

**Hygiene:** warning-free with `-Wall -Wextra`; unit and integration tests
under ASan/UBSan.

**Results (Trino 484):** 624/624 unit and 270/270 integration checks
pass. 25,000 rows load in 3 statements in about 4.4 s (about 5,700
rows/s). 600 emoji rows at the default `maxChars` split into 2
statements. Two `optimize` calls (`WHERE part = 'a'`, then the rest)
rewrite 5 + 5 of the 10 files into 2. `remove_orphan_files` at `0s`,
after `expire_snapshots`, deletes the 7 files those snapshots left
behind.

## 8. Rollout

1. `detail::utf16Length()`, `insertHeader()`, `InsertBuilder` and their
   unit tests.
2. `InsertOptions`, `InsertResult`, `RowSource`, `InsertException`,
   `Client::insert()` (both overloads), and the validation unit tests.
3. Table maintenance: `detail::tableProcedureSql()`, `procedureMetrics()`,
   `varcharMapParam()`, `ProcedureResult`,
   `Client::executeTableProcedure()`, the `trino::iceberg` functions and
   `setMinRetention()` / `resetMinRetention()` (new
   `src/trino-maintenance.cpp`), and unit tests.
4. Integration tests (§7) against Trino 484.
5. README (usage, failure and resume, tuning: batch size, maintenance
   after loading, retention session properties, file-based loading for
   very large loads), roadmap. The version is bumped later.

All five steps are done on `tca051`; results are at the end of §7.

## 9. Alternatives Not Taken

- **`execute(sql, params)` per batch** (`EXECUTE IMMEDIATE`): larger
  statements, no row mapping, needs Trino 418 (§4.1).
- **One `INSERT` per row:** about 0.4 s and one Iceberg snapshot per row.
- **Client-side typing of `Param`** to catch `TYPE_MISMATCH` per row:
  needs a type on every `Param` and duplicating Trino's coercion rules,
  while Trino already reports the mismatch.
- **Parallel batches:** Iceberg commit conflicts, and the coordinator is
  the bottleneck for `VALUES` anyway.
- **Running `optimize` automatically after `insert()`:** rewriting files
  costs as much as the load itself, and when to compact is a policy
  decision.

## 10. Decisions

1. **Name:** `insert()`.
2. **Default batch size:** `maxRows = 10000`, with `maxChars = 1000000`.
3. **Exception shape:** `InsertException` derives from `TrinoException`
   and holds an optional `QueryException`.
4. **Vector rows of the wrong width:** all checked up front;
   `std::invalid_argument` before anything is sent.
5. **`insertSelect()` / CTAS helpers:** left out for now.
6. **`onBatch` progress callback:** included.
7. **Version and branch:** developed on the current branch (`tca051`);
   the version is bumped later.
8. **Table maintenance** (raised in review): in scope for this item, run
   manually by the caller (§5.7). Decisions in §11.

## 11. Decisions (table maintenance)

1. **Placement:** a generic `Client::executeTableProcedure()` plus free
   functions in `trino::iceberg` taking a `Client &`, so `Client` stays
   connector-neutral.
2. **Procedures:** all eight Iceberg table procedures on Trino 484
   (§3): `optimize`, `optimize_manifests`, `drop_extended_stats`,
   `rollback_to_snapshot`, `expire_snapshots`, `remove_orphan_files`,
   `add_files`, `add_files_from_table`.
3. **`where` for `optimize`:** supported, as trusted SQL.
4. **Durations and sizes:** strings that Trino validates (`"7d"`,
   `"128MB"`).
5. **Minimum retention:** documented, and `iceberg::setMinRetention()` /
   `resetMinRetention()` change it explicitly. The procedures never lower
   it on their own.
6. **Result type:** `ProcedureResult` with both the `metrics` map and the
   full `QueryResult`.
