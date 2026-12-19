#pragma once

/*  Internal: Trino client-protocol response parsing.
 *
 *  Not installed and not part of the public API. Kept separate from the
 *  HTTP transport so recorded response bodies and headers can be
 *  unit-tested without a server. This is the only part of the library that
 *  uses tcajson, and its interface exposes no tcajson types.
 */

#include "trino-query.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace trino {
namespace detail {

/** One HTTP response from the coordinator. **/
struct HttpResponse {
    std::string               body;
    std::vector<std::string>  headers;   // "Name: value" lines of the final response, CRLF stripped
};


/** Fold one raw header line, as delivered by libcurl's header callback,
  * into `headers`.
  *
  *  - A status line ("HTTP/...") starts a new response, so `headers` is
  *    cleared. Only the final response's headers are kept, e.g. not those
  *    of a "100 Continue" or a proxy CONNECT.
  *  - The trailing CR/LF is removed, and the blank line that ends the
  *    header block is skipped.
  *  - A line starting with a space or tab continues the previous header
  *    (obsolete line folding) and is joined to it with a single space.
 **/
void  collectHeaderLine ( std::vector<std::string> & headers,
                          const std::string        & line );


/** Client-state changes requested by the server via response headers,
  * accumulated over every page of one statement.
 **/
struct SessionUpdate {
    std::optional<std::string>          setCatalog;          // X-Trino-Set-Catalog
    std::optional<std::string>          setSchema;           // X-Trino-Set-Schema
    std::map<std::string, std::string>  setSession;          // X-Trino-Set-Session (values decoded)
    std::vector<std::string>            clearSession;        // X-Trino-Clear-Session
    std::map<std::string, std::string>  addedPrepare;        // X-Trino-Added-Prepare (name -> SQL, decoded)
    std::vector<std::string>            deallocatedPrepare;  // X-Trino-Deallocated-Prepare (names, decoded)
    std::vector<std::string>            unsupported;         // canonical names of other state headers seen

    /** True if the server asked for no client-state change at all. **/
    bool  empty() const;
};


/** Fold one "Name: value" header line into `update`.
  *
  * Header names are matched case-insensitively, and names and values are
  * trimmed of spaces, tabs and a stray CR. Lines without a ':' and
  * unrelated headers are ignored. A later set or clear of the same session
  * property, or add or deallocate of the same prepared statement,
  * overrides an earlier one.
  *
  * X-Trino-Added-Prepare is "name=sql[,name=sql...]" and
  * X-Trino-Deallocated-Prepare is "name[,name...]", every part URL-encoded
  * (so a ',' or '=' inside one is %-escaped).
  *
  * @throws ProtocolException for an X-Trino-Set-Session or
  *         X-Trino-Clear-Session header whose property name isn't valid
  *         (see isValidSessionName()), a malformed %-escape in a
  *         session value or prepared-statement header, or a prepare
  *         header with an empty name or (when added) no '='.
 **/
void  applyHeader ( SessionUpdate & update, const std::string & line );


/** The X-Trino-Prepared-Statement header value for `prepared` (name ->
  * SQL): "name=sql,name=sql" with every name and SQL text urlEncode()d.
  * Empty if there are none.
 **/
std::string  preparedStatementHeader ( const std::map<std::string, std::string> & prepared );


/** Percent-encode `s` the way Java's URLEncoder does for the characters
  * it keeps: A-Z a-z 0-9 - _ . * pass through, every other byte becomes
  * %XX (uppercase hex). Spaces are written as %20, not '+'.
 **/
std::string  urlEncode ( const std::string & s );


/** Decode %XX escapes (either hex case) and '+' (as a space).
  * @throws ProtocolException on a truncated or non-hex escape.
 **/
std::string  urlDecode ( const std::string & s );


/** Remove trailing whitespace, then at most one trailing ';', then any
  * whitespace before it. Trino rejects a statement ending in ';'.
 **/
std::string  stripTrailingSemicolon ( const std::string & sql );


/** True if `name` is a valid session property name: one or more of
  * [A-Za-z0-9_.] (catalog properties are "catalog.property").
 **/
bool  isValidSessionName ( const std::string & name );


// ── EXECUTE IMMEDIATE (parameter binding) ──────────────────────────────────────

/** The statement Client sends for query(sql, params):
  *
  *   EXECUTE IMMEDIATE '<sql, trailing ; stripped, ' doubled>'
  *   USING <lit1>, <lit2>, ...
  *
  * USING is on its own line so error positions can be mapped back (see
  * mapImmediateLocation()). It is omitted when `params` is empty.
 **/
std::string  wrapExecuteImmediate ( const std::string        & sql,
                                    const std::vector<Param> & params );


/** Map an error position reported for wrapExecuteImmediate(sql, ...) back
  * to `sql`. With `n` lines in sql (after stripTrailingSemicolon(); lines
  * end at '\n'):
  *   - lines 1..n are the statement: same line, column - 19 (the length
  *     of "EXECUTE IMMEDIATE '"; Trino shifts every line by that much);
  *   - anything else (the USING line, or a position that maps before
  *     column 1) has no position in sql: nullopt.
  * @return  { line, column }, 1-based.
 **/
std::optional<std::pair<int, int>>
mapImmediateLocation ( const std::string & sql, int line, int column );


/** `ex`, raised by wrapExecuteImmediate(sql, ...), with its position
  * mapped by mapImmediateLocation(). A leading "line L:C: " in message()
  * that matches the reported position is rewritten too. If the position
  * doesn't map, line and column become -1 and the message is kept as
  * Trino sent it. All other fields are unchanged.
 **/
QueryException  remapImmediateError ( const QueryException & ex,
                                      const std::string    & sql );

/** One parsed response page from /v1/statement or a nextUri. **/
struct Page {
    std::string                  queryId;
    std::string                  nextUri;      // empty on the final page
    std::string                  state;        // stats.state, e.g. "RUNNING"
    bool                         hasColumns = false;
    std::vector<Column>          columns;
    std::vector<Row>             rows;         // only filled when parsed withRows
    std::optional<std::string>   updateType;
    std::optional<int64_t>       updateCount;
};


/** Parse one response body.
  *
  * @param body      Raw JSON response body.
  * @param withRows  Convert the page's "data" rows into Values. Pass false
  *                  when only paging and error detection are needed.
  * @throws QueryException    if the page contains an "error" object.
  * @throws ProtocolException if the body is not a valid Trino response.
 **/
Page  parsePage ( const std::string & body, bool withRows = true );


/** Merge a parsed page into a result.
  *
  * Records the query ID, the columns (from the first page that has them) and
  * the update type/count. Rows are validated against the column count, then
  * either moved into `result.rows` or, when `handler` is set, passed to the
  * handler.
  *
  * @return  false if the handler asked to stop.
  * @throws ProtocolException if rows arrive before the columns, or a row's
  *         length doesn't match the column count.
 **/
bool  applyPage ( QueryResult & result, Page & page, const RowHandler * handler );

} // namespace detail
} // namespace trino
