/*  Bulk insert: the multi-row INSERT statement builder
 *  (detail::utf16Length, insertHeader, InsertBuilder), InsertException,
 *  and Client::insert(). See docs/design-bulk-insert.md §4, §5.1-5.6.
 *
 *  Each row is written on its own line so that the line Trino reports for
 *  a bad literal identifies the row. Newlines inside literals (multi-line
 *  strings) and inside quoted names in the header are counted, so the
 *  mapping still holds for them.
 */
#include "trino-insert.h"
#include "trino-transport.h"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace trino {
namespace detail {

// ── Helpers ───────────────────────────────────────────────────────────────────

namespace {

int
countNewlines ( std::string_view text )
{
    return static_cast<int>(std::count(text.begin(), text.end(), '\n'));
}

} // namespace


// ── Free functions ────────────────────────────────────────────────────────────

/** UTF-16 length of UTF-8 text: Trino's query-length measure
  * (String.length() against query.max-length). One unit per code point,
  * two for code points above U+FFFF (4-byte sequences). `text` is assumed
  * to be valid UTF-8, as Param literals are.
 **/
size_t
utf16Length ( std::string_view text )
{
    size_t units = 0;

    for ( char ch : text )
    {
        unsigned char c = static_cast<unsigned char>(ch);

        if ( ( c & 0xC0 ) == 0x80 )     // continuation byte
            continue;

        units += ( c >= 0xF0 ) ? 2 : 1; // 4-byte sequence: a surrogate pair
    }
    return units;
}

/** "INSERT INTO <quoted table> [(<quoted columns>)] VALUES"
  *
  * Every name part is quoted with quoteIdentifier(); an empty `columns`
  * omits the column list.
  * @throws std::invalid_argument for an empty table list, or an empty name
  *         or one containing a NUL byte.
 **/
std::string
insertHeader ( const std::vector<std::string> & table,
               const std::vector<std::string> & columns )
{
    std::string out = "INSERT INTO " + quoteIdentifier(table);

    if ( ! columns.empty() )
    {
        out += " (";
        for ( size_t i = 0; i < columns.size(); ++i )
        {
            if ( i > 0 )
                out += ", ";
            out += quoteIdentifier(columns[i]);
        }
        out += ')';
    }
    out += " VALUES";
    return out;
}


// ── InsertBuilder ─────────────────────────────────────────────────────────────


/** @throws std::invalid_argument if maxRows is 0, or maxChars is
  *      smaller than the header alone.
 **/
InsertBuilder::InsertBuilder ( std::string header, size_t maxRows, size_t maxChars )
    : header_(std::move(header)),
      headerUnits_(utf16Length(header_)),
      headerLines_(1 + countNewlines(header_)),
      maxRows_(maxRows),
      maxChars_(maxChars)
{
    if ( maxRows_ == 0 )
        throw std::invalid_argument("trino::insert: maxRows must be at least 1");

    if ( maxChars_ < headerUnits_ )
        throw std::invalid_argument("trino::insert: maxChars (" + std::to_string(maxChars_)
                                    + ") is smaller than the INSERT header ("
                                    + std::to_string(headerUnits_) + " characters)");
    this->clear();
}

/** Append `row` if it fits; false (nothing appended) if the statement is
  * full. A refused row always fits after clear().
  * @throws std::length_error if the row can't fit even in an empty
  *         statement (checked first, so it's thrown with rows queued).
  * @throws std::invalid_argument if `row` has no values.
 **/
bool
InsertBuilder::add ( const Params & row )
{
    if ( row.empty() )
        throw std::invalid_argument("trino::insert: a row has no values");

    std::string text;
    text.reserve(64);
    text += empty() ? "\n(" : ",\n(";

    for ( size_t i = 0; i < row.size(); ++i )
    {
        if ( i > 0 )
            text += ", ";
        text += row[i].literal();
    }
    text += ')';

    size_t rowUnits   = utf16Length(text);
    size_t aloneUnits = empty() ? rowUnits : rowUnits - 1;   // without the leading ','

    if ( headerUnits_ + aloneUnits > maxChars_ )
        throw std::length_error("trino::insert: a row of " + std::to_string(aloneUnits)
                                + " characters doesn't fit in an INSERT statement of at most "
                                + std::to_string(maxChars_) + " characters");

    if ( rowLines_.size() >= maxRows_ || units_ + rowUnits > maxChars_ )
        return false;

    rowLines_.push_back(lines_ + 1);    // the row starts after the newline
    lines_ += countNewlines(text);
    units_ += rowUnits;
    sql_   += text;
    return true;
}

/** Drop the rows and start the next statement. **/
void
InsertBuilder::clear()
{
    sql_   = header_;
    units_ = headerUnits_;
    lines_ = headerLines_;
    rowLines_.clear();
}

/** Row index (0-based, within this statement) for a server error line
  * (1-based), or nullopt for a line in the header, a line past the end,
  * or no line (-1).
 **/
std::optional<size_t>
InsertBuilder::rowForLine ( int line ) const
{
    if ( rowLines_.empty() || line < rowLines_.front() || line > lines_ )
        return std::nullopt;

    auto it = std::upper_bound(rowLines_.begin(), rowLines_.end(), line);
    return static_cast<size_t>(it - rowLines_.begin()) - 1;
}

} // namespace detail


// ── InsertException ────────────────────────────────────────────────────────────

namespace {

/** e.g. "insert failed at rows 20000-29999 (20000 rows committed):
  *       INVALID_LITERAL: line 4:5: ... (row 20002)"
 **/
std::string
insertMessage ( const std::string & reason, int64_t committed,
                int64_t failedRow, int64_t failedCount, int64_t row,
                bool outcomeUnknown )
{
    std::string msg = "insert failed at ";

    if ( failedCount > 1 )
        msg += "rows " + std::to_string(failedRow) + "-"
               + std::to_string(failedRow + failedCount - 1);
    else
        msg += "row " + std::to_string(failedRow);

    msg += " (" + std::to_string(committed) + " rows committed";
    if ( outcomeUnknown )
        msg += "; the failed statement may have committed too";
    msg += "): " + reason;

    if ( row >= 0 && failedCount > 1 )
        msg += " (row " + std::to_string(row) + ")";

    return msg;
}

} // namespace


InsertException::InsertException ( const std::string                  & reason,
                                   InsertResult                         result,
                                   int64_t                              failedRow,
                                   int64_t                              failedCount,
                                   int64_t                              row,
                                   bool                                 outcomeUnknown,
                                   std::optional<QueryException>        queryError,
                                   std::optional<CancelledException>    cancelled )
    : TrinoException(insertMessage(reason, result.rows, failedRow, failedCount,
                                   row, outcomeUnknown)),
      result_(std::move(result)),
      failedRow_(failedRow),
      failedCount_(failedCount),
      row_(row),
      outcomeUnknown_(outcomeUnknown),
      queryError_(std::move(queryError)),
      cancelled_(std::move(cancelled))
{}


// ── Client::insert ─────────────────────────────────────────────────────────────

namespace {

/** Next input row, or nullptr at the end. **/
using RowFetcher = std::function<const Params * ( )>;


/** The loop shared by both insert() overloads (design §5.4).
  *
  * @param width      values per row; 0 takes the first row's width.
  * @param interrupt  the insert's operation; checked before each row is
  *                   fetched, so a slow RowSource can be cancelled too.
 **/
InsertResult
runInsert ( Client                   & client,
            detail::InsertBuilder    & builder,
            size_t                     width,
            const InsertOptions      & options,
            const detail::Interrupt  & interrupt,
            const RowFetcher         & next )
{
    InsertResult  result;
    int64_t       index = 0;     // input index of the next row

    // Rows in `builder` start at input index result.rows: batches run in
    // order and every earlier one committed.
    auto flush = [&] ( )
    {
        const int64_t  first = result.rows;
        const int64_t  count = static_cast<int64_t>(builder.rows());
        ExecuteResult  er;

        try {
            er = client.execute(builder.sql());
        }
        catch ( const QueryException & ex )
        {
            int64_t row = -1;
            if ( auto r = builder.rowForLine(ex.line()) )
                row = first + static_cast<int64_t>(*r);

            throw InsertException(ex.errorName() + ": " + ex.message(),
                                  result, first, count, row, false, ex);
        }
        catch ( const CancelledException & ex )
        {
            // Design §5.3: stopped before the statement was sent, cancelled
            // on the server, or possibly committed.
            const bool notSent = ex.queryId().empty() && ex.confirmed();

            throw InsertException(ex.what(), result, first, notSent ? 0 : count, -1,
                                  ! ex.confirmed(), std::nullopt, ex);
        }
        catch ( const TrinoException & ex )
        {
            throw InsertException(ex.what(), result, first, count, -1, true);
        }

        result.rows += count;
        result.statements++;
        result.queryIds.push_back(er.queryId);
        builder.clear();

        if ( options.onBatch )
            options.onBatch(result);
    };

    // A problem found before sending: nothing queued is sent.
    auto reject = [&] ( const std::string & reason )
    {
        throw InsertException(reason, result, index, 0, index, false);
    };

    // Only add() is guarded, so a length_error from onBatch passes through.
    auto add = [&] ( const Params & row )
    {
        try {
            return builder.add(row);
        }
        catch ( const std::length_error & ex ) {
            reject(ex.what());
        }
        return false;
    };

    while ( true )
    {
        if ( const detail::Stop stop = interrupt.check(); stop != detail::Stop::None )
        {
            CancelledException ex(stop == detail::Stop::Timeout ? CancelledException::Reason::Timeout
                                                                : CancelledException::Reason::Requested,
                                  "", true);
            throw InsertException(ex.what(), result, result.rows, 0, -1, false, std::nullopt, ex);
        }

        const Params * row = next();
        if ( row == nullptr )
            break;

        if ( width == 0 )
            width = row->size();

        if ( width == 0 )
            reject("row has no values");

        if ( row->size() != width )
            reject("row has " + std::to_string(row->size()) + " values; expected "
                   + std::to_string(width));

        if ( ! add(*row) )
        {
            flush();
            add(*row);          // a refused row always fits an empty statement
        }
        ++index;
    }

    if ( ! builder.empty() )
        flush();

    return result;
}

} // namespace


/**
  * Insert rows into `table` with multi-row INSERT ... VALUES statements:
  *
  *   client.insert({ "web", "events" }, { "id", "name", "day" },
  *                 { { 1, "a", Param::date("2026-01-02") },
  *                   { 2, "b", nullptr } });
  *
  * Rows are packed into statements of at most options.maxRows rows and
  * options.maxChars UTF-16 units, run one at a time in input order through
  * execute(), so session properties and the current catalog/schema apply.
  * Each statement commits on its own: if one fails, the earlier ones stay
  * committed and InsertException::rowsInserted() is where to resume.
  *
  * Values are written as Param literals, so Trino checks their types:
  * use Param::date() / timestamp() / decimal() for those column types
  * (a plain string into a date column is a TYPE_MISMATCH).
  *
  * @param table    name parts: { "t" }, { "schema", "t" } or
  *                 { "catalog", "schema", "t" }; each one is quoted.
  * @param columns  column names, quoted; empty omits the column list, so
  *                 rows give every table column in table order.
  * @param rows     each row has columns.size() values (or, without a column
  *                 list, as many as the first row). No rows: nothing is
  *                 sent.
  * @return  rows inserted, statements run, and their query IDs.
  * @throws std::invalid_argument  before anything is sent: a bad table or
  *         column name, maxRows == 0, maxChars too small for the header, or
  *         a row of the wrong width or with no values.
  * @throws InsertException  if a statement fails, or a row is larger than
  *         maxChars; see InsertException for what was committed. Also
  *         after cancel() or when queryTimeout passes (for the whole
  *         insert), with cancelled() set.
  * @throws anything thrown by options.onBatch, unchanged (the batch it
  *         reports has committed).
 **/
InsertResult
Client::insert ( const std::vector<std::string> & table,
                 const std::vector<std::string> & columns,
                 const std::vector<Params>      & rows,
                 const InsertOptions            & options )
{
    detail::InsertBuilder builder(detail::insertHeader(table, columns),
                                  options.maxRows, options.maxChars);

    if ( rows.empty() )
        return InsertResult{};

    const size_t width = columns.empty() ? rows.front().size() : columns.size();

    if ( width == 0 )
        throw std::invalid_argument("trino::Client::insert: row 0 has no values");

    for ( size_t i = 0; i < rows.size(); ++i )
    {
        if ( rows[i].size() != width )
            throw std::invalid_argument("trino::Client::insert: row " + std::to_string(i)
                                        + " has " + std::to_string(rows[i].size())
                                        + " values; expected " + std::to_string(width));
    }

    detail::OperationScope scope(operations(), options_.queryTimeout);

    size_t i = 0;
    return runInsert(*this, builder, width, options, operations().interrupt,
                     [&rows, &i] ( ) -> const Params * {
        return i < rows.size() ? &rows[i++] : nullptr;
    });
}


/**
  * Insert rows produced one at a time by `source`, for input that doesn't
  * fit in memory. Only one statement's rows are held at a time.
  *
  *   client.insert({ "t" }, { "id", "name" }, [&] ( trino::Params & row ) {
  *       if ( ! std::getline(in, line) )
  *           return false;
  *       row = { n++, line };
  *       return true;
  *   });
  *
  * Same as insert(table, columns, rows, options), except that a row of the
  * wrong width (or without values) is only found when the source returns
  * it, so it throws InsertException with row() set, and earlier
  * statements may have committed. Row indexes count the rows the source
  * returned before.
  *
  * @throws std::invalid_argument  for an empty `source`, plus the name and
  *         option checks of the other overload, before the source is
  *         called.
  * @throws anything thrown by `source` or options.onBatch, unchanged.
 **/
InsertResult
Client::insert ( const std::vector<std::string> & table,
                 const std::vector<std::string> & columns,
                 const RowSource                & source,
                 const InsertOptions            & options )
{
    if ( ! source )
        throw std::invalid_argument("trino::Client::insert: empty RowSource");

    detail::InsertBuilder  builder(detail::insertHeader(table, columns),
                                   options.maxRows, options.maxChars);
    Params                 buffer;
    detail::OperationScope scope(operations(), options_.queryTimeout);

    return runInsert(*this, builder, columns.size(), options, operations().interrupt,
                     [&source, &buffer] ( ) -> const Params * {
        buffer.clear();
        return source(buffer) ? &buffer : nullptr;
    });
}

} // namespace trino
