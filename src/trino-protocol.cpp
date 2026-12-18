#include "trino-protocol.h"

#include <tcajson/JSON.h>

#include <utility>

namespace trino {
namespace detail {

using tcajson::JsonArray;
using tcajson::JsonNumber;
using tcajson::JsonObject;
using tcajson::JsonType;

// ── Internal helpers ──────────────────────────────────────────────────────────

namespace {

constexpr size_t kSnippetLen = 200;


std::string
snippet ( const std::string & body )
{
    if ( body.size() <= kSnippetLen )
        return body;
    return body.substr(0, kSnippetLen) + "...";
}


bool
isType ( const JsonType * item, tcajson::json_t type )
{
    return item != nullptr && item->getType() == type;
}


/** Returns the string at `key`, an empty string if the key is missing or
  * null, and throws if it holds anything else.
 **/
std::string
stringField ( const JsonObject & obj, const std::string & key,
              const std::string & context )
{
    const JsonType * item = obj[key];

    if ( item == nullptr || item->getType() == tcajson::JSON_NULL )
        return {};
    if ( item->getType() != tcajson::JSON_STRING )
        throw ProtocolException("Trino response: '" + context + key +
                                "' is not a string");

    return item->toString(false);
}


/** Returns the exact integer at `key`, or nullopt if the key is missing or
  * null. Throws if it holds anything else.
 **/
std::optional<int64_t>
intField ( const JsonObject & obj, const std::string & key,
           const std::string & context )
{
    const JsonType * item = obj[key];

    if ( item == nullptr || item->getType() == tcajson::JSON_NULL )
        return std::nullopt;

    int64_t value = 0;

    // The tcajson parser produces JsonNumber for every JSON_NUMBER item.
    if ( item->getType() != tcajson::JSON_NUMBER
        || ! static_cast<const JsonNumber*>(item)->asInt64(value) )
    {
        throw ProtocolException("Trino response: '" + context + key +
                                "' is not an integer");
    }

    return value;
}


Value
makeValue ( const JsonType * item )
{
    if ( item == nullptr )
        return Value();

    switch ( item->getType() )
    {
        case tcajson::JSON_BOOLEAN:
            return Value(Value::Kind::Boolean, item->toString());
        case tcajson::JSON_NUMBER:
            // JsonNumber::toString() is the exact text from the response.
            return Value(Value::Kind::Number, item->toString());
        case tcajson::JSON_STRING:
            return Value(Value::Kind::String, item->toString(false));
        case tcajson::JSON_ARRAY:
            return Value(Value::Kind::Array, item->toString());
        case tcajson::JSON_OBJECT:
            return Value(Value::Kind::Object, item->toString());
        case tcajson::JSON_NULL:
        default:
            break;
    }

    return Value();
}


[[noreturn]] void
throwQueryError ( const JsonObject & err, const std::string & queryId )
{
    const std::string message   = stringField(err, "message",   "error.");
    const std::string errorName = stringField(err, "errorName", "error.");
    const std::string errorType = stringField(err, "errorType", "error.");
    const auto        errorCode = intField(err, "errorCode", "error.");

    int line   = -1;
    int column = -1;

    const JsonType * loc = err["errorLocation"];
    if ( isType(loc, tcajson::JSON_OBJECT) )
    {
        const JsonObject & lobj = *static_cast<const JsonObject*>(loc);
        const auto ln = intField(lobj, "lineNumber",   "error.errorLocation.");
        const auto cn = intField(lobj, "columnNumber", "error.errorLocation.");
        if ( ln )
            line = static_cast<int>(*ln);
        if ( cn )
            column = static_cast<int>(*cn);
    }

    throw QueryException(message, queryId, errorName,
                         static_cast<int>(errorCode.value_or(0)),
                         errorType, line, column);
}


void
parseColumns ( const JsonType * item, Page & page )
{
    if ( ! isType(item, tcajson::JSON_ARRAY) )
        throw ProtocolException("Trino response: 'columns' is not an array");

    const JsonArray & cols = *static_cast<const JsonArray*>(item);

    for ( const JsonType * col : cols )
    {
        if ( ! isType(col, tcajson::JSON_OBJECT) )
            throw ProtocolException("Trino response: column entry is not an object");

        const JsonObject & cobj = *static_cast<const JsonObject*>(col);

        Column c;
        c.name = stringField(cobj, "name", "columns[].");
        c.type = stringField(cobj, "type", "columns[].");
        page.columns.push_back(std::move(c));
    }

    page.hasColumns = true;
}


void
parseRows ( const JsonType * item, Page & page )
{
    if ( ! isType(item, tcajson::JSON_ARRAY) )
        throw ProtocolException("Trino response: 'data' is not an array");

    const JsonArray & data = *static_cast<const JsonArray*>(item);

    for ( const JsonType * row : data )
    {
        if ( ! isType(row, tcajson::JSON_ARRAY) )
            throw ProtocolException("Trino response: data row is not an array");

        const JsonArray & cells = *static_cast<const JsonArray*>(row);

        Row r;
        r.reserve(cells.size());
        for ( const JsonType * cell : cells )
            r.push_back(makeValue(cell));

        page.rows.push_back(std::move(r));
    }
}

} // anonymous namespace


// ── Public (internal) API ─────────────────────────────────────────────────────

void
collectHeaderLine ( std::vector<std::string> & headers,
                    const std::string        & line )
{
    std::string s = line;

    while ( ! s.empty() && (s.back() == '\n' || s.back() == '\r') )
        s.pop_back();

    if ( s.compare(0, 5, "HTTP/") == 0 ) {
        headers.clear();
        return;
    }
    if ( s.empty() )
        return;

    if ( s[0] == ' ' || s[0] == '\t' )
    {
        const size_t start = s.find_first_not_of(" \t");

        if ( ! headers.empty() && start != std::string::npos )
        {
            headers.back() += ' ';
            headers.back() += s.substr(start);
        }
        return;
    }

    headers.push_back(std::move(s));
}

Page
parsePage ( const std::string & body, bool withRows )
{
    tcajson::JSON doc;

    if ( ! doc.parse(body) )
    {
        throw ProtocolException("Trino response is not valid JSON (offset " +
                                std::to_string(doc.getErrorPos()) + " near '" +
                                doc.getErrorStr() + "'): " + snippet(body));
    }
    if ( doc.getRootType() != tcajson::JSON_OBJECT )
        throw ProtocolException("Trino response is not a JSON object: " + snippet(body));

    const JsonObject & root = doc.json();
    Page page;

    page.queryId = stringField(root, "id", "");

    // Check for a query failure first; the rest of a failed page is moot.
    const JsonType * err = root["error"];
    if ( isType(err, tcajson::JSON_OBJECT) )
        throwQueryError(*static_cast<const JsonObject*>(err), page.queryId);

    page.nextUri = stringField(root, "nextUri", "");

    const JsonType * stats = root["stats"];
    if ( isType(stats, tcajson::JSON_OBJECT) )
        page.state = stringField(*static_cast<const JsonObject*>(stats), "state", "stats.");

    const JsonType * cols = root["columns"];
    if ( cols != nullptr && cols->getType() != tcajson::JSON_NULL )
        parseColumns(cols, page);

    if ( withRows )
    {
        const JsonType * data = root["data"];
        if ( data != nullptr && data->getType() != tcajson::JSON_NULL )
            parseRows(data, page);
    }

    const std::string updateType = stringField(root, "updateType", "");
    if ( ! updateType.empty() )
        page.updateType = updateType;

    page.updateCount = intField(root, "updateCount", "");

    return page;
}


bool
applyPage ( QueryResult & result, Page & page, const RowHandler * handler )
{
    if ( result.queryId.empty() )
        result.queryId = page.queryId;

    if ( page.hasColumns && result.columns.empty() )
        result.columns = std::move(page.columns);

    if ( page.updateType )
        result.updateType = page.updateType;
    if ( page.updateCount )
        result.updateCount = page.updateCount;

    if ( page.rows.empty() )
        return true;

    if ( result.columns.empty() )
        throw ProtocolException("Trino response: data received before column metadata");

    for ( Row & row : page.rows )
    {
        if ( row.size() != result.columns.size() )
        {
            throw ProtocolException("Trino response: row has " +
                                    std::to_string(row.size()) + " values, expected " +
                                    std::to_string(result.columns.size()));
        }

        if ( handler != nullptr )
        {
            if ( ! (*handler)(result.columns, row) )
                return false;
        }
        else
        {
            result.rows.push_back(std::move(row));
        }
    }

    return true;
}

} // namespace detail
} // namespace trino
