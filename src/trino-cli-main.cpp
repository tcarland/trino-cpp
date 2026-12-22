#include "trino-query.h"

extern "C" {
#include <getopt.h>
#include <signal.h>
#include <string.h>
#include <unistd.h>
}

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <optional>
#include <string>
#include <vector>

#include <curl/curl.h>

#include "util/StringUtils.h"


static void
usage ( const char * prog )
{
    std::cerr
        << "Usage: " << prog << " [-u:U:P:t:j] <catalog> <schema> <table> [limit]\n"
        << "       " << prog << " [-u:U:P:t:j] -q <query> <catalog> <schema>\n"
        << "  -h | --help              :  Show usage info and exit. \n"
        << "  -u | --uri     <uri>     :  Trino coordinator base URI  (e.g. http://localhost:8080)\n"
        << "                              Default: https://$TRINO_DOMAINNAME\n"
        << "  -U | --user    <name>    :  Username for basic authentication. Default: $TRINO_USER, else trino\n"
        << "  -P | --pwfile  <file>    :  Path to file containing the password. Default: .trino_password\n"
        << "  -q | --query   <stmt>    :  Execute custom SQL query instead of SELECT * FROM <table>\n"
        << "  -t | --timeout <seconds> :  Cancel the query if it runs longer than this. Default: none\n"
        << "  -j | --json              :  Print the raw Trino response pages instead of a table\n"
        << "   catalog                 :  Trino catalog name\n"
        << "   schema                  :  Trino schema / database name\n"
        << "   table                   :  Table to query (SELECT * FROM <table>)\n"
        << "   limit                   :  Optional maximum number of rows to return\n"
        << "  Ctrl-C cancels the running query on the server (exit status 130).\n";
}

static int maxstrlen = 1024;


/** An environment variable's value, or null when it's unset or empty. **/
static const char *
envValue ( const char * name )
{
    const char * value = ::getenv(name);
    return ( value != nullptr && *value != '\0' ) ? value : nullptr;
}


/** The coordinator URI for TRINO_DOMAINNAME. Surrounding whitespace is
  * trimmed. A value starting with http:// or https:// (any case) is used
  * as-is; otherwise "host" or "host:port" becomes https://host[:port].
  *
  * @return  the URI; empty if the value is blank or names another scheme.
 **/
static std::string
uriFromDomain ( const std::string & domain )
{
    using tcanetpp::StringUtils;

    // Trim() reads out of bounds on an all-whitespace string.
    if ( std::all_of(domain.begin(), domain.end(),
                     [] ( unsigned char c ) { return std::isspace(c); }) )
        return {};

    const std::string value = StringUtils::Trim(domain);
    const std::string lower = StringUtils::ToLowerCase(value);

    if ( StringUtils::StartsWith(lower, "http") )
        return value;
    if ( StringUtils::IndexOf(value, "://") >= 0 )
        return {};

    return "https://" + value;
}


// ── Ctrl-C ──────────────────────────────────────────────────────────────────────────

// The client SIGINT cancels; null outside the query. Client::cancel() is
// async-signal-safe, and so is loading a lock-free atomic.
static std::atomic<trino::Client *>  g_client { nullptr };

static_assert(std::atomic<trino::Client *>::is_always_lock_free,
              "the SIGINT handler needs a lock-free pointer");

static void
onInterrupt ( int )
{
    if ( trino::Client * client = g_client.load() )
        client->cancel();
}


/** Route SIGINT to `client` while in scope. The handler is one-shot
  * (SA_RESETHAND): a second Ctrl-C ends the process at once, in case the
  * cancel itself is slow.
 **/
class CancelOnInterrupt {
public:
    explicit CancelOnInterrupt ( trino::Client & client )
    {
        g_client = &client;

        struct sigaction sa {};
        sa.sa_handler = onInterrupt;
        sa.sa_flags   = SA_RESETHAND;
        sigemptyset(&sa.sa_mask);
        ::sigaction(SIGINT, &sa, &previous_);
    }

    ~CancelOnInterrupt()
    {
        ::sigaction(SIGINT, &previous_, nullptr);
        g_client = nullptr;
    }

    CancelOnInterrupt ( const CancelOnInterrupt & )             = delete;
    CancelOnInterrupt & operator= ( const CancelOnInterrupt & ) = delete;

private:
    struct sigaction  previous_ {};
};


/** Parse a positive number of seconds (fractions allowed) for --timeout. **/
static std::optional<std::chrono::milliseconds>
parseTimeout ( const std::string & text )
{
    try {
        size_t       used    = 0;
        const double seconds = std::stod(text, &used);

        // Up to about 11 days, so the milliseconds can't overflow.
        if ( used != text.size() || ! std::isfinite(seconds) || seconds <= 0 || seconds > 1e6 )
            return std::nullopt;

        const auto ms = std::chrono::milliseconds(static_cast<long long>(std::ceil(seconds * 1000)));
        return ms;
    } catch ( const std::exception & ) {
        return std::nullopt;
    }
}


static std::string
CellText ( const trino::Value & v )
{
    return v.isNull() ? std::string("NULL") : v.text();
}


/** Print a result as a bordered text table followed by a row count. **/
static void
PrintTable ( const trino::QueryResult & res )
{
    if ( res.updateType || res.columns.empty() )
    {
        // Statements without a real result set (INSERT, CREATE TABLE, USE,
        // SET SESSION, ...). Trino still sends a placeholder column for
        // these ("rows" or "result"), so check updateType first.
        std::cout << res.updateType.value_or("OK");
        if ( res.updateCount )
            std::cout << ": " << *res.updateCount << " row(s)";
        std::cout << '\n';
        return;
    }

    std::vector<size_t> widths;
    for ( const auto & col : res.columns )
        widths.push_back(col.name.size());

    for ( const auto & row : res.rows )
        for ( size_t i = 0; i < row.size() && i < widths.size(); ++i )
            widths[i] = std::max(widths[i], CellText(row[i]).size());

    std::string border = "+";
    for ( size_t w : widths )
        border += std::string(w + 2, '-') + "+";

    auto printLine = [&widths] ( const std::vector<std::string> & cells ) {
        std::cout << '|';
        for ( size_t i = 0; i < cells.size(); ++i )
            std::cout << ' ' << cells[i] << std::string(widths[i] - cells[i].size(), ' ') << " |";
        std::cout << '\n';
    };

    std::vector<std::string> cells;

    std::cout << border << '\n';
    for ( const auto & col : res.columns )
        cells.push_back(col.name);
    printLine(cells);
    std::cout << border << '\n';

    for ( const auto & row : res.rows )
    {
        cells.clear();
        for ( const auto & v : row )
            cells.push_back(CellText(v));
        printLine(cells);
    }

    std::cout << border << '\n'
              << res.rows.size() << " row(s)\n";
}


int 
main ( int argc, char * argv[] ) 
{
    int    optChar;
    char  *uristr   = nullptr;
    char  *userstr  = nullptr;
    char  *pwfile   = nullptr;
    char  *querystr = nullptr;
    char  *timeoutstr = nullptr;
    bool   rawJson  = false;
    
    std::string uri;
    std::string user = "trino";
    std::string pwf  = ".trino_password";
    std::optional<std::string> customQuery;

    int optindx = 0;
    static struct option l_opts[] = { {"help",   no_argument, 0, 'h'},
                                      {"uri",    required_argument, 0, 'u'},
                                      {"user",   required_argument, 0, 'U'},
                                      {"pwfile", required_argument, 0, 'P'},
                                      {"query",  required_argument, 0, 'q'},
                                      {"timeout", required_argument, 0, 't'},
                                      {"json",   no_argument, 0, 'j'},
                                      {0,0,0,0}
                                    };

    while ( (optChar = ::getopt_long(argc, argv, "hu:U:P:q:t:j", l_opts, &optindx)) != -1 ) {
        switch ( optChar ) {
            case 'u':
                uristr  = ::strdup(optarg);
                break;
            case 'U':
                userstr = ::strdup(optarg);
                break;
            case 'P':
                pwfile  = ::strdup(optarg);
                break;
            case 'q':
                querystr = ::strdup(optarg);
                break;
            case 't':
                timeoutstr = ::strdup(optarg);
                break;
            case 'j':
                rawJson = true;
                break;
            default:
                break;
        }
    }

    // Parse custom query if provided
    if ( querystr != nullptr && ::strnlen(querystr, maxstrlen) > 0 ) {
        customQuery = querystr;
        ::free(querystr);
    }

    std::chrono::milliseconds timeout(0);
    if ( timeoutstr != nullptr ) {
        const std::string text = timeoutstr;
        ::free(timeoutstr);

        const auto parsed = parseTimeout(text);
        if ( ! parsed ) {
            std::cerr << "Error: invalid timeout '" << text << "': expected a positive number of seconds\n";
            return EXIT_FAILURE;
        }
        timeout = *parsed;
    }

    // Check that we have the required positional arguments
    // In query mode: catalog, schema (2 args)
    // In table mode: catalog, schema, table (3 args)
    const int requiredArgs = customQuery.has_value() ? 2 : 3;
    if ( argc - optind < requiredArgs ) {
        usage(argv[0]);
        return EXIT_FAILURE;
    }

    const std::string catalog = argv[optind];
    const std::string schema  = argv[optind + 1];
    std::string table;
    
    if ( !customQuery.has_value() ) {
        table = argv[optind + 2];
    }

    // -u and -U take precedence over TRINO_DOMAINNAME and TRINO_USER.
    if ( uristr != nullptr && ::strnlen(uristr, maxstrlen) > 0 ) {
        uri = uristr;
    } else if ( const char * domain = envValue("TRINO_DOMAINNAME") ) {
        uri = uriFromDomain(domain);
        if ( uri.empty() ) {
            std::cerr << "Error: invalid TRINO_DOMAINNAME '" << domain
                      << "': expected host[:port] or an http(s):// URI\n";
            ::free(uristr);
            return EXIT_FAILURE;
        }
    }
    ::free(uristr);

    if ( uri.empty() ) {
        std::cerr << "Trino URI is a required parameter: use -u or set TRINO_DOMAINNAME" << std::endl;
        return EXIT_FAILURE;
    }

    if ( userstr != nullptr && ::strnlen(userstr, maxstrlen) > 0 )
        user = userstr;
    else if ( const char * envUser = envValue("TRINO_USER") )
        user = envUser;
    ::free(userstr);

    if ( pwfile != nullptr && ::strnlen(pwfile, maxstrlen) > 0 ) {
        pwf = pwfile;
        ::free(pwfile);
    }

    // Read password from file
    std::string password;
    {
        std::ifstream ifs(pwf);
        if ( ! ifs ) {
            std::cerr << "Error: cannot open password file '" << pwf << "'\n";
            return EXIT_FAILURE;
        }
        std::getline(ifs, password);
        if ( password.empty() ) {
            std::cerr << "Error: password file is empty\n";
            return EXIT_FAILURE;
        }
        // Trim trailing whitespace/newline
        while ( ! password.empty() && std::isspace(static_cast<unsigned char>(password.back())) )
            password.pop_back();
    }

    std::optional<int> limit;
    if ( !customQuery.has_value() && argc - optind >= 4 )
    {
        try {
            const int n = std::stoi(argv[optind + 3]);
            if (n <= 0) throw std::invalid_argument("must be a positive integer");
            limit = n;
        } catch ( const std::exception & ex ) {
            std::cerr << "Error: invalid limit value '" << argv[optind + 3]
                      << "': " << ex.what() << '\n';
            return EXIT_FAILURE;
        }
    }

    // curl_global_init must be called once before any curl handle is used.
    curl_global_init(CURL_GLOBAL_DEFAULT);

    int exitCode = EXIT_SUCCESS;
    try
    {
        trino::ClientOptions options;
        options.source       = "trinoquery";
        options.queryTimeout = timeout;

        trino::Client     client(uri, catalog, schema, user, password, options);
        CancelOnInterrupt guard(client);

        if ( rawJson ) {
            if ( customQuery.has_value() )
                std::cout << client.select(*customQuery) << '\n';
            else
                std::cout << client.selectAll(table, limit) << '\n';
        } else {
            std::string sql;
            if ( customQuery.has_value() ) {
                sql = *customQuery;
            } else {
                sql = "SELECT * FROM " + table;
                if ( limit.has_value() )
                    sql += " LIMIT " + std::to_string(*limit);
            }
            PrintTable(client.query(sql));
        }
    } catch ( const trino::QueryException & ex ) {
        std::cerr << "Query failed: " << ex.what() << '\n';
        exitCode = EXIT_FAILURE;
    } catch ( const trino::CancelledException & ex ) {
        const bool timedOut = ex.reason() == trino::CancelledException::Reason::Timeout;

        std::cerr << ( timedOut ? "Query timed out" : "Query cancelled" );
        if ( ! ex.queryId().empty() )
            std::cerr << " (query " << ex.queryId() << ")";
        if ( ! ex.confirmed() )
            std::cerr << "; it may have completed on the server";
        std::cerr << '\n';

        // 128 + SIGINT, as if the signal had ended the process.
        exitCode = timedOut ? EXIT_FAILURE : 128 + SIGINT;
    } catch ( const trino::TrinoException & ex ) {
        std::cerr << "Trino error: " << ex.what() << '\n';
        exitCode = EXIT_FAILURE;
    } catch ( const std::exception & ex ) {
        std::cerr << "Error: " << ex.what() << '\n';
        exitCode = EXIT_FAILURE;
    }

    curl_global_cleanup();
    return exitCode;
}
