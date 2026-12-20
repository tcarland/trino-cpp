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
    std::optional<std::string>          startedTransaction;  // X-Trino-Started-Transaction-Id
    bool                                clearTransaction = false;  // X-Trino-Clear-Transaction-Id
    std::vector<std::string>            unsupported;         // canonical names of other state headers seen

    /** True if the server asked for no client-state change at all. **/
    bool  empty() const;
};


void         applyHeader ( SessionUpdate & update, const std::string & line );

std::string  preparedStatementHeader ( const std::map<std::string, std::string> & prepared );

void                      validateHeaderOptions ( const ClientOptions & options );
std::vector<std::string>  requestHeaders        ( const ClientOptions & options,
                                                  const std::string   & transactionId );


std::string  urlEncode ( const std::string & s );
std::string  urlDecode ( const std::string & s );

std::string  stripTrailingSemicolon ( const std::string & sql );
bool         isCommitStatement      ( const std::string & sql );

bool  isValidSessionName ( const std::string & name );


// ── EXECUTE IMMEDIATE (parameter binding) ──────────────────────────────────────

std::string  wrapExecuteImmediate ( const std::string        & sql,
                                    const std::vector<Param> & params );

std::optional<std::pair<int, int>>
mapImmediateLocation ( const std::string & sql, int line, int column );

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


Page  parsePage ( const std::string & body, bool withRows = true );
bool  applyPage ( QueryResult & result, Page & page, const RowHandler * handler );

std::optional<bool>  queryInfoCancelled ( const std::string & body );

} // namespace detail
} // namespace trino
