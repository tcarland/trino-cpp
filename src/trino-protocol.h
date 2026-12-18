#pragma once

/*  Internal: Trino client-protocol response parsing.
 *
 *  Not installed and not part of the public API. Kept separate from the
 *  HTTP transport so recorded response bodies can be unit-tested without a
 *  server. This is the only part of the library that uses tcajson, and its
 *  interface exposes no tcajson types.
 */

#include "trino-query.h"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace trino {
namespace detail {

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
