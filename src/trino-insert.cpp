/*  Multi-row INSERT statement building (detail::utf16Length, insertHeader,
 *  InsertBuilder). See docs/design-bulk-insert.md §4.2 and §5.3.
 *
 *  Each row is written on its own line so that the line Trino reports for
 *  a bad literal identifies the row. Newlines inside literals (multi-line
 *  strings) and inside quoted names in the header are counted, so the
 *  mapping still holds for them.
 */
#include "trino-insert.h"

#include <algorithm>
#include <stdexcept>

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
} // namespace trino
