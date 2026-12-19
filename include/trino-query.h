#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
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


namespace detail {
struct Page;
struct HttpResponse;
}


// ── Client ────────────────────────────────────────────────────────────────────

/**
  * Lightweight Trino REST client backed by libcurl.
  *
  * Typical usage:
  *   trino::Client client("http://localhost:8080", "tpch", "sf1");
  *   trino::QueryResult result = client.query("SELECT * FROM orders LIMIT 100");
  *
  * The client is not thread-safe; create one instance per thread.
 **/
class Client {
public:
    static const std::string Version;


    Client ( std::string uri,
             std::string catalog,
             std::string schema,
             std::string user     = "trino",
             std::string password = "" );

    virtual ~Client();

    Client ( const Client& )            = delete;
    Client ( Client&& )                 = default;
    
    Client& operator= ( const Client& ) = delete;
    Client& operator= ( Client&& )      = default;

    QueryResult query     ( const std::string & sql );
    QueryResult query     ( const std::string & sql, const RowHandler & handler );

    ExecuteResult  execute ( const std::string & sql );

    std::string selectAll ( const std::string& table,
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

private:
    
    std::string uri_;
    std::string catalog_;
    std::string schema_;
    std::string user_;
    std::string password_;

    std::map<std::string, std::string>  session_;

    // Called once per response page with the raw body and the parsed page.
    // Return false to stop paging.
    using PageHandler = std::function<bool ( const std::string & body,
                                             detail::Page      & page )>;

    void runQuery ( const std::string & sql, bool withRows,
                    const PageHandler & onPage );

    detail::HttpResponse  submitQuery ( const std::string & sql ) const;
    detail::HttpResponse  fetchNext   ( const std::string & nextUri ) const;
};

} // namespace trino
