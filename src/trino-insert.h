#pragma once

/*  Internal: multi-row INSERT statement building for Client::insert().
 *
 *  Not installed and not part of the public API. Kept free of any
 *  transport so the batching and error-line mapping can be unit-tested
 *  without a server. See docs/design-bulk-insert.md §4.2 and §5.3.
 */

#include "trino-query.h"

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace trino {
namespace detail {


size_t  utf16Length ( std::string_view text );



std::string  insertHeader ( const std::vector<std::string> & table,
                            const std::vector<std::string> & columns );


/** Builds one multi-row INSERT statement at a time and maps server error
  * lines back to rows:
  *
  *   INSERT INTO "t" ("id", "name") VALUES
  *   (1, 'a'),
  *   (2, 'it''s')
  *
  * A statement holds at most maxRows rows and maxChars UTF-16 units.
 **/
class InsertBuilder {
public:
    InsertBuilder ( std::string header, size_t maxRows, size_t maxChars );

    bool    add   ( const Params & row );
    bool    empty() const { return rowLines_.empty(); }
    size_t  rows()  const { return rowLines_.size(); }
    size_t  units() const { return units_; }

    const 
    std::string & sql() const { return sql_; }

    void    clear();

    std::optional<size_t>  rowForLine ( int line ) const;

private:
    std::string       header_;       // "INSERT INTO <t> (<cols>) VALUES"
    size_t            headerUnits_;
    int               headerLines_;
    size_t            maxRows_;
    size_t            maxChars_;

    std::string       sql_;
    size_t            units_;        // utf16Length(sql_)
    int               lines_;        // lines in sql_
    std::vector<int>  rowLines_;     // first line of each row (1-based)
};

} // namespace detail
} // namespace trino
