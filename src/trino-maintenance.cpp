/*  Table maintenance: Client::executeTableProcedure(), the trino::iceberg
 *  wrappers and the statement helpers behind them. See
 *  docs/design-bulk-insert.md §5.7.
 *
 *  Table procedures can't take bound parameters (Trino reports
 *  INVALID_PARAMETER_USAGE), so argument values are written into the
 *  statement as Param literals. Procedure and argument names are written
 *  unquoted, so they are limited to plain identifiers.
 */
#include "trino-maintenance.h"

#include <stdexcept>

namespace trino {

// ── Helpers ───────────────────────────────────────────────────────────────────

namespace detail {

bool
isProcedureName ( const std::string & name )
{
    if ( name.empty() )
        return false;

    for ( size_t i = 0; i < name.size(); ++i )
    {
        char c     = name[i];
        bool alpha = ( c >= 'A' && c <= 'Z' ) || ( c >= 'a' && c <= 'z' ) || c == '_';
        bool digit = c >= '0' && c <= '9';

        if ( ! alpha && ! ( digit && i > 0 ) )
            return false;
    }
    return true;
}


std::string
tableProcedureSql ( const std::vector<std::string> & table,
                    const std::string              & procedure,
                    const ProcedureArgs            & args,
                    const std::string              & where )
{
    if ( ! isProcedureName(procedure) )
        throw std::invalid_argument("trino::executeTableProcedure: invalid procedure name '"
                                    + procedure + "'");

    std::string sql = "ALTER TABLE " + quoteIdentifier(table) + " EXECUTE " + procedure;

    if ( ! args.empty() )
    {
        sql += '(';
        for ( size_t i = 0; i < args.size(); ++i )
        {
            if ( ! isProcedureName(args[i].first) )
                throw std::invalid_argument("trino::executeTableProcedure: invalid argument name '"
                                            + args[i].first + "'");
            if ( i > 0 )
                sql += ", ";
            sql += args[i].first + " => " + args[i].second.literal();
        }
        sql += ')';
    }

    if ( where.find_first_not_of(" \t\r\n") != std::string::npos )
        sql += " WHERE " + where;

    return sql;
}


std::map<std::string, int64_t>
procedureMetrics ( const QueryResult & result )
{
    std::map<std::string, int64_t> metrics;

    const int nameCol  = result.columnIndex("metric_name");
    const int valueCol = result.columnIndex("metric_value");

    if ( nameCol < 0 || valueCol < 0 )
        return metrics;

    for ( const auto & row : result.rows )
    {
        const Value & name  = row.at(static_cast<size_t>(nameCol));
        const Value & value = row.at(static_cast<size_t>(valueCol));

        if ( name.isNull() || value.isNull() )
            continue;

        metrics[name.asString()] = value.asInt64();
    }
    return metrics;
}


Param
varcharMapParam ( const std::map<std::string, std::string> & m )
{
    std::string keys;
    std::string values;

    for ( const auto & kv : m )
    {
        if ( ! keys.empty() ) {
            keys   += ", ";
            values += ", ";
        }
        keys   += Param(kv.first).literal();
        values += Param(kv.second).literal();
    }
    return Param(Param::Raw{}, "MAP(ARRAY[" + keys + "], ARRAY[" + values + "])");
}

} // namespace detail


// ── Client ────────────────────────────────────────────────────────────────────

/**
  * Run a connector's table procedure and wait for it to finish:
  *
  *   ALTER TABLE <table> EXECUTE <procedure>[(<name> => <value>, ...)] [WHERE <where>]
  *
  *   client.executeTableProcedure({ "web", "events" }, "optimize",
  *                                { { "file_size_threshold", "128MB" } });
  *
  * This works for any connector's procedures (Iceberg, Delta Lake, ...);
  * trino::iceberg has named wrappers for Iceberg's.
  *
  * @param table      name parts, each one quoted (see quoteIdentifier()).
  * @param procedure  procedure name: [A-Za-z_][A-Za-z0-9_]*.
  * @param args       name => value pairs, in order; names as for
  *                   `procedure`. Values are written as Param literals
  *                   (table procedures can't take bound parameters).
  * @param where      filter, inserted as written, so it must be trusted
  *                   SQL; use sqlLiteral() for values in it. Empty: none.
  *                   Iceberg accepts only partition-column filters; others
  *                   fail with GENERIC_INTERNAL_ERROR.
  * @return  the query ID, the metric_name -> metric_value rows when the
  *          procedure returns them (Iceberg's do, except expire_snapshots
  *          and rollback_to_snapshot), and the full result.
  * @throws std::invalid_argument  for a bad table, procedure or argument
  *         name, before anything is sent.
  * @throws QueryException  if Trino reports a failure, e.g.
  *         PROCEDURE_NOT_FOUND or INVALID_PROCEDURE_ARGUMENT. Positions
  *         refer to the generated statement.
  * @throws ProtocolException, TrinoException  as for query().
 **/
ProcedureResult
Client::executeTableProcedure ( const std::vector<std::string> & table,
                                const std::string              & procedure,
                                const ProcedureArgs            & args,
                                const std::string              & where )
{
    ProcedureResult pr;

    pr.result  = query(detail::tableProcedureSql(table, procedure, args, where));
    pr.queryId = pr.result.queryId;
    pr.metrics = detail::procedureMetrics(pr.result);

    return pr;
}


// ── Iceberg ───────────────────────────────────────────────────────────────────

namespace iceberg {

namespace {

void
addOptional ( ProcedureArgs & args, const char * name, const std::optional<std::string> & value )
{
    if ( value )
        args.emplace_back(name, *value);
}


/** The catalog for the retention session properties. **/
std::string
retentionCatalog ( const Client & client, const std::string & catalog )
{
    const std::string & name = catalog.empty() ? client.catalog() : catalog;

    if ( name.empty() )
        throw std::invalid_argument("trino::iceberg: no catalog given and the client has none");

    return name;
}

} // namespace


/** Rewrite small data files into larger ones (compaction).
  *
  *   optimize[(file_size_threshold => '...')] [WHERE ...]
  *
  * Only files smaller than fileSizeThreshold are rewritten (server
  * default: 100MB). options.where restricts it to some partitions; it is
  * trusted SQL and may use partition columns only.
  * Metrics: rewritten_data_files_count, removed_delete_files_count,
  * added_data_files_count.
 **/
ProcedureResult
optimize ( Client & client, const Table & table, const OptimizeOptions & options )
{
    ProcedureArgs args;
    addOptional(args, "file_size_threshold", options.fileSizeThreshold);

    return client.executeTableProcedure(table, "optimize", args, options.where);
}


/** Rewrite the manifest files into fewer, larger ones.
  * Metrics: rewritten_manifests_count, added_manifests_count,
  * kept_manifests_count, processed_manifest_entries_count.
 **/
ProcedureResult
optimizeManifests ( Client & client, const Table & table )
{
    return client.executeTableProcedure(table, "optimize_manifests");
}


/** Remove the table's extended statistics (e.g. before a fresh ANALYZE).
  * Metrics: removed_statistics_count.
 **/
ProcedureResult
dropExtendedStats ( Client & client, const Table & table )
{
    return client.executeTableProcedure(table, "drop_extended_stats");
}


/** Make `snapshotId` (from the "<table>$snapshots" table) the current
  * snapshot. Returns no metrics. An unknown id fails with
  * GENERIC_INTERNAL_ERROR on Trino 484.
 **/
ProcedureResult
rollbackToSnapshot ( Client & client, const Table & table, int64_t snapshotId )
{
    return client.executeTableProcedure(table, "rollback_to_snapshot",
                                        { { "snapshot_id", snapshotId } });
}


/** Remove snapshots older than retentionThreshold (server default: 7d),
  * and the files only they reference. Thresholds below the catalog's
  * minimum (7d by default) fail with INVALID_PROCEDURE_ARGUMENT unless
  * setMinRetention() lowered it. Returns no metrics on Trino 484.
 **/
ProcedureResult
expireSnapshots ( Client & client, const Table & table,
                  const std::optional<std::string> & retentionThreshold )
{
    ProcedureArgs args;
    addOptional(args, "retention_threshold", retentionThreshold);

    return client.executeTableProcedure(table, "expire_snapshots", args);
}


/** Delete files in the table's location that no snapshot references and
  * that are older than retentionThreshold (server default: 7d). The
  * minimum is enforced as for expireSnapshots().
  * Metrics: processed_manifests_count, active_files_count,
  * scanned_files_count, deleted_files_count, deleted_bytes.
 **/
ProcedureResult
removeOrphanFiles ( Client & client, const Table & table,
                    const std::optional<std::string> & retentionThreshold )
{
    ProcedureArgs args;
    addOptional(args, "retention_threshold", retentionThreshold);

    return client.executeTableProcedure(table, "remove_orphan_files", args);
}


/** Register existing data files under `location` with the table, without
  * copying them. `format` is "ORC", "PARQUET" or "AVRO". Unpartitioned
  * tables only (INVALID_PROCEDURE_ARGUMENT otherwise, Trino 484).
 **/
ProcedureResult
addFiles ( Client & client, const Table & table,
           const std::string     & location,
           const std::string     & format,
           const AddFilesOptions & options )
{
    ProcedureArgs args = { { "location", location }, { "format", format } };
    addOptional(args, "recursive_directory", options.recursiveDirectory);

    return client.executeTableProcedure(table, "add_files", args);
}


/** Register the data files of a Hive table (`sourceSchema`.`sourceTable`,
  * in the target table's catalog) with the table, without copying them.
  * partitionFilter limits it to matching partitions.
 **/
ProcedureResult
addFilesFromTable ( Client & client, const Table & table,
                    const std::string              & sourceSchema,
                    const std::string              & sourceTable,
                    const AddFilesFromTableOptions & options )
{
    ProcedureArgs args = { { "schema_name", sourceSchema }, { "table_name", sourceTable } };

    if ( ! options.partitionFilter.empty() )
        args.emplace_back("partition_filter", detail::varcharMapParam(options.partitionFilter));

    addOptional(args, "recursive_directory", options.recursiveDirectory);

    return client.executeTableProcedure(table, "add_files_from_table", args);
}


/** Set <catalog>.expire_snapshots_min_retention and
  * <catalog>.remove_orphan_files_min_retention to `duration` (e.g. "1h",
  * "0s") for later statements on `client`. Trino checks the duration on
  * the next statement.
  * @param catalog  empty: the client's current catalog.
  * @throws std::invalid_argument  if there is no catalog, or it isn't a
  *         valid session property prefix.
 **/
void
setMinRetention ( Client & client, const std::string & duration, const std::string & catalog )
{
    const std::string cat = retentionCatalog(client, catalog);

    client.setSessionProperty(cat + ".expire_snapshots_min_retention", duration);
    client.setSessionProperty(cat + ".remove_orphan_files_min_retention", duration);
}


/** Undo setMinRetention(): both properties go back to the server
  * default (7d).
 **/
void
resetMinRetention ( Client & client, const std::string & catalog )
{
    const std::string cat = retentionCatalog(client, catalog);

    client.resetSessionProperty(cat + ".expire_snapshots_min_retention");
    client.resetSessionProperty(cat + ".remove_orphan_files_min_retention");
}

} // namespace iceberg
} // namespace trino
