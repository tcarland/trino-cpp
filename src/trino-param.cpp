/*  Parameter literals and identifier quoting (trino::Param, sqlLiteral,
 *  quoteIdentifier). See docs/design-prepared-statements.md §5.1-5.2.
 *
 *  Every literal is either generated here from a number or bool, or is
 *  enclosed in '...' with each ' doubled, so no value can end its literal.
 *  The one caller-supplied piece outside quotes is the type name given to
 *  Param::typed(), which must be a plain identifier.
 */
#include "trino-query.h"

#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>

namespace trino {

// ── Internal helpers ──────────────────────────────────────────────────────────

namespace {

/** True if `s` is well-formed UTF-8: no overlong forms, surrogates, or
  * code points above U+10FFFF. NUL bytes are allowed (Trino accepts them).
 **/
bool
isValidUtf8 ( std::string_view s )
{
    size_t i = 0;
    size_t n = s.size();

    while ( i < n )
    {
        unsigned char c = static_cast<unsigned char>(s[i]);

        if ( c < 0x80 ) {
            ++i;
            continue;
        }

        size_t         len;
        unsigned char  lo = 0x80;   // allowed range of the second byte
        unsigned char  hi = 0xBF;

        if ( c >= 0xC2 && c <= 0xDF ) {
            len = 2;
        } else if ( c >= 0xE0 && c <= 0xEF ) {
            len = 3;
            if ( c == 0xE0 ) lo = 0xA0;         // overlong
            if ( c == 0xED ) hi = 0x9F;         // surrogates
        } else if ( c >= 0xF0 && c <= 0xF4 ) {
            len = 4;
            if ( c == 0xF0 ) lo = 0x90;         // overlong
            if ( c == 0xF4 ) hi = 0x8F;         // above U+10FFFF
        } else {
            return false;                       // continuation byte, C0, C1, F5-FF
        }

        if ( n - i < len )
            return false;

        unsigned char c1 = static_cast<unsigned char>(s[i + 1]);
        if ( c1 < lo || c1 > hi )
            return false;

        for ( size_t k = 2; k < len; ++k )
        {
            unsigned char ck = static_cast<unsigned char>(s[i + k]);
            if ( ck < 0x80 || ck > 0xBF )
                return false;
        }
        i += len;
    }
    return true;
}


/** '<s>' with each ' doubled.
  * @throws std::invalid_argument if `s` isn't valid UTF-8.
 **/
std::string
quoteString ( std::string_view s )
{
    if ( ! isValidUtf8(s) )
        throw std::invalid_argument("trino::Param: string is not valid UTF-8");

    std::string out;
    out.reserve(s.size() + 2);
    out += '\'';
    for ( char c : s )
    {
        if ( c == '\'' )
            out += '\'';
        out += c;
    }
    out += '\'';
    return out;
}


/** "<prefix> '<text>'" for typed literals such as DATE '2026-01-02'. **/
std::string
typedLiteral ( const char * prefix, std::string_view text )
{
    return std::string(prefix) + " " + quoteString(text);
}


/** Floating-point literal: shortest round-trip text via to_chars. A bare
  * 1.5 would be DECIMAL in Trino, hence the type prefix.
 **/
template <typename F>
std::string
floatLiteral ( const char * type, F v )
{
    std::string text;

    if ( std::isnan(v) ) {
        text = "NaN";
    } else if ( std::isinf(v) ) {
        text = v < 0 ? "-Infinity" : "Infinity";
    } else {
        char buf[64];
        auto res = std::to_chars(buf, buf + sizeof(buf), v);
        text.assign(buf, res.ptr);
    }
    return std::string(type) + " '" + text + "'";
}


bool
isAsciiAlpha ( char c )
{
    return ( c >= 'A' && c <= 'Z' ) || ( c >= 'a' && c <= 'z' );
}


bool
isAsciiDigit ( char c )
{
    return c >= '0' && c <= '9';
}

} // namespace


// ── Param ─────────────────────────────────────────────────────────────────────

Param::Param ( std::nullptr_t )
    : literal_("NULL")
{}


Param::Param ( std::nullopt_t )
    : literal_("NULL")
{}


Param::Param ( bool v )
    : literal_(v ? "true" : "false")
{}


Param::Param ( double v )
    : literal_(floatLiteral("DOUBLE", v))
{}


Param::Param ( float v )
    : literal_(floatLiteral("REAL", v))
{}


Param::Param ( const char * v )
    : literal_(v == nullptr ? std::string("NULL") : quoteString(v))
{}


Param::Param ( const std::string & v )
    : literal_(quoteString(v))
{}


Param::Param ( std::string_view v )
    : literal_(quoteString(v))
{}


std::string
Param::SignedLiteral ( long long v )
{
    return std::to_string(v);
}


std::string
Param::UnsignedLiteral ( unsigned long long v )
{
    if ( v > static_cast<unsigned long long>(std::numeric_limits<int64_t>::max()) )
        throw std::out_of_range("trino::Param: unsigned value " + std::to_string(v)
                                + " exceeds the BIGINT range");
    return std::to_string(v);
}


Param
Param::decimal ( std::string_view text )
{
    return Param(Raw{}, typedLiteral("DECIMAL", text));
}


Param
Param::date ( std::string_view text )
{
    return Param(Raw{}, typedLiteral("DATE", text));
}


Param
Param::time ( std::string_view text )
{
    return Param(Raw{}, typedLiteral("TIME", text));
}


/** For TIMESTAMP WITH TIME ZONE, include the zone in the text, e.g.
  * "2026-01-02 03:04:05 UTC".
 **/
Param
Param::timestamp ( std::string_view text )
{
    return Param(Raw{}, typedLiteral("TIMESTAMP", text));
}


/** X'<uppercase hex>'; any bytes are allowed. **/
Param
Param::varbinary ( std::string_view bytes )
{
    static const char hex[] = "0123456789ABCDEF";

    std::string out;
    out.reserve(bytes.size() * 2 + 3);
    out += "X'";
    for ( char ch : bytes )
    {
        unsigned char c = static_cast<unsigned char>(ch);
        out += hex[c >> 4];
        out += hex[c & 0x0F];
    }
    out += '\'';
    return Param(Raw{}, std::move(out));
}


/** TYPE '<text>' for any type with a literal form, e.g. typed("uuid", ...)
  * or typed("ipaddress", ...). The type is emitted unquoted, so it must be
  * a plain identifier: [A-Za-z][A-Za-z0-9_]*. Written in upper case.
  * @throws std::invalid_argument for any other type name.
 **/
Param
Param::typed ( std::string_view type, std::string_view text )
{
    bool ok = ! type.empty() && isAsciiAlpha(type[0]);

    for ( size_t i = 1; ok && i < type.size(); ++i )
        ok = isAsciiAlpha(type[i]) || isAsciiDigit(type[i]) || type[i] == '_';

    if ( ! ok )
        throw std::invalid_argument("trino::Param::typed: invalid type name '"
                                    + std::string(type) + "'");

    std::string upper(type);
    for ( char & c : upper )
    {
        if ( c >= 'a' && c <= 'z' )
            c = static_cast<char>(c - 'a' + 'A');
    }
    return Param(Raw{}, upper + " " + quoteString(text));
}


// ── Free functions ────────────────────────────────────────────────────────────

std::string
sqlLiteral ( const Param & p )
{
    return p.literal();
}


std::string
quoteIdentifier ( const std::string & name )
{
    if ( name.empty() )
        throw std::invalid_argument("trino::quoteIdentifier: empty name");
    if ( name.find('\0') != std::string::npos )
        throw std::invalid_argument("trino::quoteIdentifier: name contains a NUL byte");

    std::string out;
    out.reserve(name.size() + 2);
    out += '"';
    for ( char c : name )
    {
        if ( c == '"' )
            out += '"';
        out += c;
    }
    out += '"';
    return out;
}


std::string
quoteIdentifier ( const std::vector<std::string> & parts )
{
    if ( parts.empty() )
        throw std::invalid_argument("trino::quoteIdentifier: empty name list");

    std::string out;
    for ( const auto & part : parts )
    {
        if ( ! out.empty() )
            out += '.';
        out += quoteIdentifier(part);
    }
    return out;
}


/** Needed so quoteIdentifier({ "a", "b" }) isn't ambiguous: std::string
  * can also be built from two const char * (an iterator pair).
 **/
std::string
quoteIdentifier ( std::initializer_list<std::string> parts )
{
    return quoteIdentifier(std::vector<std::string>(parts));
}

} // namespace trino
