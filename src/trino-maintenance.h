#pragma once

/*  Internal: table procedure statements (ALTER TABLE ... EXECUTE) for
 *  Client::executeTableProcedure() and the trino::iceberg wrappers.
 *
 *  Not installed and not part of the public API. Kept free of any
 *  transport so the generated SQL and the metrics parsing can be
 *  unit-tested without a server. See docs/design-bulk-insert.md §5.7.
 */

#include "trino-query.h"

#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace trino {
namespace detail {

/** True if `name` can be written unquoted as a procedure or argument
  * name: [A-Za-z_][A-Za-z0-9_]*.
 **/
bool  isProcedureName ( const std::string & name );


/** ALTER TABLE <quoted table> EXECUTE <procedure>[(<name> => <literal>, ...)]
  * [WHERE <where>]
  *
  * No arguments: no parentheses. `where` is appended as written (trusted
  * SQL); empty or all-whitespace leaves the WHERE out.
  * @throws std::invalid_argument for a bad table name (see
  *         quoteIdentifier()), or a procedure or argument name that isn't
  *         isProcedureName().
 **/
std::string  tableProcedureSql ( const std::vector<std::string> & table,
                                 const std::string              & procedure,
                                 const ProcedureArgs            & args,
                                 const std::string              & where );


/** metric_name -> metric_value from a procedure's result, when it has
  * both columns (any order, among others). Rows with a NULL name or value
  * are skipped. Empty for any other result.
  * @throws ValueError if a metric_value isn't an integer.
 **/
std::map<std::string, int64_t>  procedureMetrics ( const QueryResult & result );

} // namespace detail
} // namespace trino
