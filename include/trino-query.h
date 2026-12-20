#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace trino {

// ── Exceptions ────────────────────────────────────────────────────────────────

/** Base class for every error raised by this library. Thrown directly on
  * transport (libcurl) or HTTP failure.
 **/
class TrinoException : public std::runtime_error {
public:
    explicit TrinoException ( const std::string & msg ) : std::runtime_error(msg) {}
};


class QueryException : public TrinoException {
public:
    QueryException ( const std::string & message,
                     const std::string & queryId,
                     const std::string & errorName,
                     int                 errorCode,
                     const std::string & errorType,
                     int                 line   = -1,
                     int                 column = -1 );

    const std::string &  message()   const { return message_; }
    const std::string &  queryId()   const { return queryId_; }
    const std::string &  errorName() const { return errorName_; }
    int                  errorCode() const { return errorCode_; }
    const std::string &  errorType() const { return errorType_; }
    int                  line()      const { return line_; }     // -1 if not reported
    int                  column()    const { return column_; }   // -1 if not reported

private:
    std::string  message_;
    std::string  queryId_;
    std::string  errorName_;
    int          errorCode_;
    std::string  errorType_;
    int          line_;
    int          column_;
};


/** A server response could not be understood: invalid JSON, a missing or
  * mistyped field, or rows that don't match the column list.
 **/
class ProtocolException : public TrinoException {
public:
    using TrinoException::TrinoException;
};


/** An operation was stopped by Client::cancel() or by
  * ClientOptions::queryTimeout. A running statement is cancelled on the
  * server first.
  *
  *   queryId()    The statement that was stopped; empty if none had been
  *                created yet.
  *   confirmed()  The statement didn't complete: the server reported it
  *                cancelled, or it was never sent. When false it may have
  *                completed (it finished before the cancel arrived, or the
  *                cancel interrupted its submission). Always false for a
  *                write that had started (INSERT, CTAS, DELETE, a table
  *                procedure, DDL, ...): Trino can commit it and still
  *                report it cancelled.
 **/
class CancelledException : public TrinoException {
public:
    enum class Reason { Requested, Timeout };

    CancelledException ( Reason reason, const std::string & queryId, bool confirmed );

    Reason               reason()    const { return reason_; }
    const std::string &  queryId()   const { return queryId_; }
    bool                 confirmed() const { return confirmed_; }

private:
    Reason       reason_;
    std::string  queryId_;
    bool         confirmed_;
};


/** A Value could not be converted to the requested C++ type. **/
class ValueError : public TrinoException {
public:
    using TrinoException::TrinoException;
};


// ── Results ───────────────────────────────────────────────────────────────────

/** Result column metadata. **/
struct Column {
    std::string  name;
    std::string  type;      // Trino type text, e.g. "bigint", "decimal(12,2)", "array(varchar)"
};


/** A single result cell.
  *
  * The value keeps the JSON kind sent by the server plus its exact text, so
  * no precision is lost (BIGINT and DECIMAL included). Use the typed
  * accessors to convert.
  *
  * text() by kind:
  *   Null           empty string
  *   Boolean        "true" / "false"
  *   Number         the numeric literal exactly as sent by the server
  *   String         the unescaped string contents (VARCHAR, DECIMAL, DATE,
  *                  TIMESTAMP, VARBINARY as base64, ...)
  *   Array, Object  single-line JSON text (ARRAY, ROW, MAP)
 **/
class Value {
public:
    enum class Kind { Null, Boolean, Number, String, Array, Object };

    Value() = default;
    Value ( Kind kind, std::string text );

    Kind                 kind()   const { return kind_; }
    bool                 isNull() const { return kind_ == Kind::Null; }
    const std::string &  text()   const { return text_; }

    int64_t              asInt64() const;
    double               asDouble() const;
    bool                 asBool() const;
    const std::string &  asString() const;

    static const char *  KindName ( Kind kind );

private:
    Kind         kind_ = Kind::Null;
    std::string  text_;
};

using Row = std::vector<Value>;


/** The outcome of a query. **/
struct QueryResult {
    std::string                  queryId;
    std::vector<Column>          columns;
    std::vector<Row>             rows;         // empty when a RowHandler was used
    std::optional<std::string>   updateType;   // e.g. "INSERT", "CREATE TABLE"
    std::optional<int64_t>       updateCount;

    int  columnIndex ( const std::string & name ) const;
};


/** The outcome of a statement run with Client::execute(). **/
struct ExecuteResult {
    std::string                  queryId;
    std::optional<std::string>   updateType;   // e.g. "INSERT", "CREATE TABLE"; nullopt for queries
    std::optional<int64_t>       updateCount;  // rows affected, when the connector reports it
};


/** Streaming row callback: called once per row, in order. Return false to
  * stop reading further rows.
 **/
using RowHandler = std::function<bool ( const std::vector<Column> & columns,
                                        const Row                 & row )>;


class Param;

namespace detail {
struct Page;
struct HttpResponse;
struct Interrupt;
struct OperationState;
class  Transport;

/** MAP(ARRAY['k', ...], ARRAY['v', ...]): a map(varchar, varchar) literal,
  * for table procedure arguments (Param has no map kind). Every key and
  * value is quoted like a Param string.
  * @throws std::invalid_argument if a key or value isn't valid UTF-8.
 **/
Param  varcharMapParam ( const std::map<std::string, std::string> & m );

/** Integral types accepted by Param: not bool, not character types. **/
template <typename T>
struct IsIntegerParam
    : std::bool_constant<std::is_integral_v<T>
                         && ! std::is_same_v<T, bool>
                         && ! std::is_same_v<T, char>
                         && ! std::is_same_v<T, wchar_t>
                         && ! std::is_same_v<T, char16_t>
                         && ! std::is_same_v<T, char32_t>> {};
}


// ── Parameters ────────────────────────────────────────────────────────────────

/** A value bound to a '?' parameter, rendered as a Trino SQL literal when
  * it is constructed:
  *
  *   nullptr, std::nullopt, empty optional   NULL
  *   bool                                    true / false
  *   integers (not char types)               digits; Trino picks integer or bigint
  *   double / float                          DOUBLE '...' / REAL '...' (NaN, Infinity too)
  *   strings                                 '...' with ' doubled
  *   decimal(), date(), time(), timestamp()  DECIMAL '...', DATE '...', ...
  *   varbinary()                             X'<hex>'
  *   typed(type, text)                       TYPE '...'
  *
  * Invalid input throws where the Param is created:
  *   std::out_of_range     unsigned value above INT64_MAX
  *   std::invalid_argument string that isn't valid UTF-8, or a bad
  *                         typed() type name
  *
  * The text given to decimal(), date() etc. is not checked here; Trino
  * reports a bad value (e.g. INVALID_LITERAL).
 **/
class Param {
public:
    Param ( std::nullptr_t );
    Param ( std::nullopt_t );
    Param ( bool v );
    Param ( double v );
    Param ( float v );
    Param ( const char * v );               // nullptr -> NULL
    Param ( const std::string & v );
    Param ( std::string_view v );

    template <typename T,
              std::enable_if_t<detail::IsIntegerParam<T>::value, int> = 0>
    Param ( T v )
        : literal_(std::is_signed_v<T> ? SignedLiteral(static_cast<long long>(v))
                                       : UnsignedLiteral(static_cast<unsigned long long>(v)))
    {}

    template <typename T>
    Param ( const std::optional<T> & v )
        : literal_(v ? Param(*v).literal_ : std::string("NULL"))
    {}

    // Other pointers would silently convert to bool.
    template <typename T,
              std::enable_if_t<! std::is_same_v<std::remove_cv_t<T>, char>, int> = 0>
    Param ( T * ) = delete;

    static Param  decimal   ( std::string_view text );
    static Param  date      ( std::string_view text );
    static Param  time      ( std::string_view text );
    static Param  timestamp ( std::string_view text );
    static Param  varbinary ( std::string_view bytes );
    static Param  typed     ( std::string_view type, std::string_view text );

    /** The SQL literal, e.g. 'it''s' or DOUBLE 'NaN'. **/
    const std::string &  literal() const { return literal_; }

private:
    struct Raw {};
    Param ( Raw, std::string literal ) : literal_(std::move(literal)) {}

    friend Param  detail::varcharMapParam ( const std::map<std::string, std::string> & m );

    static std::string  SignedLiteral   ( long long v );
    static std::string  UnsignedLiteral ( unsigned long long v );

    std::string  literal_;
};

using Params = std::vector<Param>;


/** The SQL literal for `p`; the same as p.literal(). **/
std::string  sqlLiteral ( const Param & p );

/** Quote an identifier: we"ird -> "we""ird". A list gives a qualified
  * name: { "hive", "web", "t" } -> "hive"."web"."t". A dot inside one
  * name is part of that name. Quoting is for safety only: most connectors
  * still treat names case-insensitively.
  * @throws std::invalid_argument for an empty name, a name containing a
  *         NUL byte, or an empty list.
 **/
std::string  quoteIdentifier ( const std::string & name );
std::string  quoteIdentifier ( const std::vector<std::string> & parts );
std::string  quoteIdentifier ( std::initializer_list<std::string> parts );


// ── Bulk insert ────────────────────────────────────────────────────────────────

/** The outcome of Client::insert(). **/
struct InsertResult {
    int64_t                    rows       = 0;   // rows in committed statements
    size_t                     statements = 0;   // committed INSERT statements
    std::vector<std::string>   queryIds;         // one per committed statement
};


/** Limits and hooks for Client::insert(). **/
struct InsertOptions {
    size_t  maxRows  = 10000;     // rows per INSERT statement
    size_t  maxChars = 1000000;   // statement size in UTF-16 units (Trino's query.max-length)

    /** Called after each statement commits, with the running totals. **/
    std::function<void ( const InsertResult & )>  onBatch;
};


/** Supplies rows one at a time to Client::insert(): fill `row` and return
  * true, or return false when there are no more rows. `row` is empty on
  * each call.
 **/
using RowSource = std::function<bool ( Params & row )>;


/** Client::insert() stopped part-way.
  *
  * Statements run in input order, one at a time, each committed on its
  * own. Rows before rowsInserted() were committed; no row from there on
  * was, unless outcomeUnknown(). Resume from rowsInserted().
  *
  *   failedRow(), failedCount()  The rows of the statement that failed on
  *                               the server. For a problem found before
  *                               sending (a RowSource row of the wrong
  *                               width, a row larger than maxChars),
  *                               failedRow() is that row and
  *                               failedCount() is 0.
  *   row()                       The input row at fault, when known (a bad
  *                               literal, or a problem found before
  *                               sending); otherwise -1.
  *   outcomeUnknown()            The connection failed or a response was
  *                               unreadable while a statement ran, or it
  *                               was cancelled while running, so it may
  *                               still have committed. Check the table
  *                               before resuming.
  *   queryError()                The server's error, when there was one.
  *                               Its line() / column() refer to the
  *                               generated INSERT statement.
  *   cancelled()                 Set when Client::cancel() or queryTimeout
  *                               stopped the insert. failedCount() is 0
  *                               if it stopped between statements;
  *                               otherwise outcomeUnknown() is true.
 **/
class InsertException : public TrinoException {
public:
    InsertException ( const std::string                  & reason,
                      InsertResult                         result,
                      int64_t                              failedRow,
                      int64_t                              failedCount,
                      int64_t                              row,
                      bool                                 outcomeUnknown,
                      std::optional<QueryException>        queryError = std::nullopt,
                      std::optional<CancelledException>    cancelled  = std::nullopt );

    const InsertResult &  result()         const { return result_; }
    int64_t               rowsInserted()   const { return result_.rows; }
    int64_t               failedRow()      const { return failedRow_; }
    int64_t               failedCount()    const { return failedCount_; }
    int64_t               row()            const { return row_; }
    bool                  outcomeUnknown() const { return outcomeUnknown_; }

    const std::optional<QueryException> &      queryError() const { return queryError_; }
    const std::optional<CancelledException> &  cancelled()  const { return cancelled_; }

private:
    InsertResult                        result_;
    int64_t                             failedRow_;
    int64_t                             failedCount_;
    int64_t                             row_;
    bool                                outcomeUnknown_;
    std::optional<QueryException>       queryError_;
    std::optional<CancelledException>   cancelled_;
};


// ── Table maintenance ──────────────────────────────────────────────────────────

/** Arguments for a table procedure, in order: name => value. **/
using ProcedureArgs = std::vector<std::pair<std::string, Param>>;


/** The outcome of a table procedure (ALTER TABLE ... EXECUTE). **/
struct ProcedureResult {
    std::string                      queryId;
    std::map<std::string, int64_t>   metrics;   // metric_name -> metric_value; may be empty
    QueryResult                      result;    // the full result
};


// ── Client ────────────────────────────────────────────────────────────────────────────

/** When and how often a failed request is sent again. Delays start at
  * initialDelay and double up to maxDelay. Retrying one request stops once
  * maxRetryTime has been spent on it; 0 disables retries.
  *
  * Retried: a result fetch (GET) after HTTP 502/503/504, a timeout or a
  * connection error; submitting a statement (POST) only after HTTP 503 or
  * a failure before anything was sent, so a statement never runs twice.
 **/
struct RetryPolicy {
    std::chrono::milliseconds  initialDelay { 100 };      // > 0
    std::chrono::milliseconds  maxDelay     { 2000 };     // >= initialDelay
    std::chrono::milliseconds  maxRetryTime { 60000 };    // per request; 0: no retries
};


/** Transport settings, and how the client identifies itself to Trino.
  *
  * The identification and session fields are sent with every statement;
  * an empty one sends no header. A value may not contain CR, LF or NUL,
  * and a client tag may not be empty or contain ','. The server checks the
  * rest: an unknown timeZone fails the next statement with NOT_SUPPORTED.
 **/
struct ClientOptions {
    std::chrono::milliseconds  connectTimeout { 10000 };  // 0: libcurl's default (300 s)
    std::chrono::milliseconds  requestTimeout { 60000 };  // one HTTP request; 0: none, else >= 2 s

    /** Limit for one operation (query(), execute(), insert(), ...) as a
      * whole, including queueing, paging and retries; 0: none. When it
      * passes, the statement is cancelled and CancelledException (reason
      * Timeout) is thrown. For a limit enforced by the server, set the
      * query_max_run_time session property instead.
     **/
    std::chrono::milliseconds  queryTimeout   { 0 };
    RetryPolicy                retry;

    std::string                source = "trino-cpp";     // X-Trino-Source
    std::vector<std::string>   clientTags;               // X-Trino-Client-Tags, joined with ','
    std::string                clientInfo;               // X-Trino-Client-Info
    std::string                traceToken;               // X-Trino-Trace-Token
    std::string                timeZone;                 // X-Trino-Time-Zone, e.g. "Asia/Tokyo"
    std::string                language;                 // X-Trino-Language, e.g. "en-US"

    /** Ask for time and timestamp text at the column's full precision
      * (e.g. timestamp(6) "2026-01-02 03:04:05.123456") instead of
      * rounded to milliseconds. timestamp(0) then has no fraction.
     **/
    bool                       parametricDatetime = false;
};


/**
  * Lightweight Trino REST client backed by libcurl.
  *
  * Typical usage:
  *   trino::Client client("http://localhost:8080", "tpch", "sf1");
  *   trino::QueryResult result = client.query("SELECT * FROM orders LIMIT 100");
  *
  * The client is not thread-safe; create one instance per thread. The one
  * exception is cancel(), which may be called from any thread or from a
  * signal handler.
 **/
class Client {
public:
    static const std::string Version;


    Client ( std::string   uri,
             std::string   catalog,
             std::string   schema,
             std::string   user     = "trino",
             std::string   password = "",
             ClientOptions options  = {} );

    virtual ~Client();

    Client ( const Client& )            = delete;
    Client ( Client&& ) noexcept;
    
    Client& operator= ( const Client& ) = delete;
    Client& operator= ( Client&& ) noexcept;

    /** Transport and identification settings; setOptions() validates them
      * and applies them from the next request on.
     **/
    const ClientOptions &  options() const { return options_; }
    void                   setOptions ( ClientOptions options );

    /** Stop the running operation, if any; see src/trino-query.cpp.
      * Thread-safe and async-signal-safe.
     **/
    void  cancel() noexcept;

    QueryResult query     ( const std::string & sql );
    QueryResult query     ( const std::string & sql, const RowHandler & handler );

    QueryResult query     ( const std::string & sql, const Params & params );
    QueryResult query     ( const std::string & sql, std::initializer_list<Param> params );
    QueryResult query     ( const std::string & sql, const Params & params,
                            const RowHandler  & handler );
    QueryResult query     ( const std::string & sql, std::initializer_list<Param> params,
                            const RowHandler  & handler );

    ExecuteResult  execute ( const std::string & sql );
    ExecuteResult  execute ( const std::string & sql, const Params & params );
    ExecuteResult  execute ( const std::string & sql, std::initializer_list<Param> params );

    /** Insert rows with multi-row INSERT ... VALUES statements; see
      * src/trino-insert.cpp for the details. `table` and `columns` are name
      * parts, quoted with quoteIdentifier(); an empty `columns` omits the
      * column list.
     **/
    InsertResult  insert ( const std::vector<std::string> & table,
                           const std::vector<std::string> & columns,
                           const std::vector<Params>      & rows,
                           const InsertOptions            & options = {} );

    InsertResult  insert ( const std::vector<std::string> & table,
                           const std::vector<std::string> & columns,
                           const RowSource                & source,
                           const InsertOptions            & options = {} );

    /** ALTER TABLE <table> EXECUTE <procedure>[(<name> => <value>, ...)]
      * [WHERE <where>]; see src/trino-maintenance.cpp. `where` is inserted
      * unquoted and must be trusted SQL.
     **/
    ProcedureResult  executeTableProcedure ( const std::vector<std::string> & table,
                                             const std::string              & procedure,
                                             const ProcedureArgs            & args  = {},
                                             const std::string              & where = "" );

    /** `table` is inserted into the SQL unquoted, so it must be trusted;
      * use the name-parts overloads for names that come from input.
     **/
    std::string selectAll ( const std::string& table,
                            std::optional<int> limit = std::nullopt );
    std::string selectAll ( const std::vector<std::string> & nameParts,
                            std::optional<int> limit = std::nullopt );
    std::string selectAll ( std::initializer_list<std::string> nameParts,
                            std::optional<int> limit = std::nullopt );

    std::string select    ( const std::string& sql );

    /** Current catalog and schema. Updated by a successful USE statement. **/
    const std::string &  catalog() const { return catalog_; }
    const std::string &  schema()  const { return schema_; }

    /** Session properties sent with every statement (X-Trino-Session).
      * Updated by successful SET SESSION and RESET SESSION statements.
     **/
    const std::map<std::string, std::string> &  sessionProperties() const { return session_; }

    void  setSessionProperty   ( const std::string & name, const std::string & value );
    void  resetSessionProperty ( const std::string & name );

    /** Named prepared statements (name -> SQL) sent with every statement
      * (X-Trino-Prepared-Statement). Updated by successful PREPARE and
      * DEALLOCATE PREPARE statements. The SQL is the server's own
      * reformatted text.
     **/
    const std::map<std::string, std::string> &  preparedStatements() const { return prepared_; }

    /** The open transaction's id, or empty in auto-commit mode. Set by a
      * successful START TRANSACTION; cleared by COMMIT and ROLLBACK, and
      * by a failed COMMIT, which also ends the transaction. After any
      * other failure inside it, the transaction stays open but aborted:
      * only ROLLBACK works.
     **/
    const std::string &  transactionId() const { return transactionId_; }

private:
    
    std::string uri_;
    std::string catalog_;
    std::string schema_;
    std::string user_;
    std::string password_;

    std::map<std::string, std::string>  session_;
    std::map<std::string, std::string>  prepared_;
    std::string                         transactionId_;     // empty: auto-commit

    ClientOptions                            options_;
    std::unique_ptr<detail::Transport>       transport_;     // created on first request
    std::unique_ptr<detail::OperationState>  operations_;    // what cancel() acts on

    // Called once per response page with the raw body and the parsed page.
    // Return false to stop paging.
    using PageHandler = std::function<bool ( const std::string & body,
                                             detail::Page      & page )>;

    void runQuery ( const std::string & sql, const Params & params,
                    bool withRows, const PageHandler & onPage );

    detail::Transport &       transport   ( );
    detail::OperationState &  operations  ( );
    detail::HttpResponse      submitQuery ( const std::string & sql );
    detail::HttpResponse      fetchNext   ( const std::string & nextUri );
    bool                      stopQuery   ( const std::string & nextUri,
                                            const std::string & queryId,
                                            bool                confirm ) noexcept;
};


// ── Iceberg table maintenance ──────────────────────────────────────────────────

/** Wrappers for the Iceberg connector's table procedures, run on demand
  * (e.g. after loading with Client::insert()). Each one is
  * Client::executeTableProcedure() with the procedure's argument names;
  * see src/trino-maintenance.cpp. Durations ("7d") and sizes ("128MB")
  * are strings, checked by Trino. Unset options use the server default.
 **/
namespace iceberg {

using Table = std::vector<std::string>;     // name parts, as for Client::insert()

struct OptimizeOptions {
    std::optional<std::string>  fileSizeThreshold;   // e.g. "128MB"
    std::string                 where;               // partition-column filter, trusted SQL
};

struct AddFilesOptions {
    std::optional<std::string>  recursiveDirectory;  // "true", "false" or "fail"
};

struct AddFilesFromTableOptions {
    std::map<std::string, std::string>  partitionFilter;     // partition column -> value; empty: all
    std::optional<std::string>          recursiveDirectory;  // "true", "false" or "fail"
};

ProcedureResult  optimize           ( Client & client, const Table & table,
                                      const OptimizeOptions & options = {} );
ProcedureResult  optimizeManifests  ( Client & client, const Table & table );
ProcedureResult  dropExtendedStats  ( Client & client, const Table & table );
ProcedureResult  rollbackToSnapshot ( Client & client, const Table & table, int64_t snapshotId );
ProcedureResult  expireSnapshots    ( Client & client, const Table & table,
                                      const std::optional<std::string> & retentionThreshold = std::nullopt );
ProcedureResult  removeOrphanFiles  ( Client & client, const Table & table,
                                      const std::optional<std::string> & retentionThreshold = std::nullopt );
ProcedureResult  addFiles           ( Client & client, const Table & table,
                                      const std::string     & location,
                                      const std::string     & format,
                                      const AddFilesOptions & options = {} );
ProcedureResult  addFilesFromTable  ( Client & client, const Table & table,
                                      const std::string              & sourceSchema,
                                      const std::string              & sourceTable,
                                      const AddFilesFromTableOptions & options = {} );

void  setMinRetention   ( Client & client, const std::string & duration,
                          const std::string & catalog = "" );
void  resetMinRetention ( Client & client, const std::string & catalog = "" );

} // namespace iceberg

} // namespace trino
