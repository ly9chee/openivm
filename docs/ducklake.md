# DuckLake IVM Integration

OpenIVM supports materialized views over [DuckLake](https://ducklake.select/) tables. DuckLake is a lakehouse extension for DuckDB that stores metadata in DuckDB and data as Parquet files. It provides snapshot-based time travel and tracks which files were added or removed per transaction.

When base tables are in a DuckLake catalog, OpenIVM uses snapshot-based change
tracking instead of maintaining separate source-table delta copies. This enables
a more efficient join delta rule (N terms instead of 2^N - 1). Internal MV delta
tables are still created; they are distinct from source-table change tracking.

## Quick start

```sql
INSTALL ducklake;
LOAD ducklake;

-- Attach a DuckLake catalog (in-memory for testing, or a real path)
ATTACH ':memory:' AS dl (TYPE ducklake);

-- Create base tables in the DuckLake catalog
CREATE TABLE dl.products (pid INT, pname VARCHAR);
CREATE TABLE dl.sales (pid INT, qty INT, revenue INT);
INSERT INTO dl.products VALUES (1, 'Alpha'), (2, 'Beta');
INSERT INTO dl.sales VALUES (1, 10, 100), (2, 20, 400);

-- Create a materialized view over DuckLake tables
CREATE MATERIALIZED VIEW dl.product_summary AS
    SELECT p.pname, SUM(s.revenue) AS total_rev, COUNT(*) AS sale_count
    FROM dl.products p INNER JOIN dl.sales s ON p.pid = s.pid
    GROUP BY p.pname;

-- Insert new data and refresh
INSERT INTO dl.sales VALUES (1, 5, 50);
PRAGMA refresh('dl.product_summary');

SELECT * FROM dl.product_summary ORDER BY pname;
-- Alpha | 150 | 2
-- Beta  | 400 | 1
```

## Schemas, metadata, and internal tables

Materialized views are identified by catalog, schema, and SQL name. Different
schemas can contain views with the same name. Use a qualified name when refreshing
or inspecting one of those views:

```sql
-- By default, control metadata stays in the native frontend database's main schema.
SELECT view_sql_name, view_catalog, view_schema, view_name AS internal_key
FROM main.openivm_views;
PRAGMA refresh('dl.observation.product_summary');
PRAGMA openivm_files('dl.observation.product_summary');
```

Source tables also retain their catalog and schema identity. One MV can join
`dl.observation.products` with `dl.reference.products`, including repeated uses
of either source in a self-join. DuckLake sources in different attached catalogs
use independent snapshot watermarks. Qualify source names in the view definition
when the names would otherwise be ambiguous.

New views receive an internal key derived from their catalog, schema, and name.
Key allocation does not wait for other views to register their names. Existing
views retain their stored keys. First-time setup of the shared metadata and native
source-delta tables is briefly serialized; the initialization guard does not
cover view planning or initial materialization. Explicit transactions retain
rollbackable setup and DuckDB transaction-conflict semantics. Internal backing-table and compiled-file names
use these keys; use `PRAGMA openivm_files` to discover generated file paths.

For a view created as `dl.observation.product_summary`, its backing,
visible-output, and internal MV delta tables live in `dl.observation`.
Native source-table delta tables live with
their source table. Inspect actual locations rather than relying on `SHOW TABLES`
under the current search path:

```sql
SELECT database_name, schema_name, table_name
FROM duckdb_tables()
WHERE starts_with(table_name, 'openivm_')
ORDER BY database_name, schema_name, table_name;
```

For DuckLake MVs, OpenIVM's control tables (`openivm_views`,
`openivm_delta_tables`, dependency and refresh-history tables) live by default in
`main` of the native DuckDB frontend database, not as Parquet tables in DuckLake.
Start the CLI with a persistent frontend file to retain them between sessions:

```bash
./build/release/duckdb /absolute/path/to/openivm_frontend.duckdb
```

Then attach the lake and create views in its catalog as in the quick start. After
reopening the same frontend file, attach the same lake under the same catalog name
before refreshing. Starting the CLI without a filename uses an in-memory frontend;
its OpenIVM metadata will not survive closing the process. Do not move the control
tables manually.

To keep the control tables elsewhere, select a metadata catalog and schema before
creating views. The catalog can be another attached DuckDB file or a PostgreSQL
database attached with the `postgres` extension:

The [startup sequence below](#running-without-a-persistent-frontend-file) shows
the settings and attachment order for PostgreSQL control metadata.

Backing and delta tables still live in the lake. DuckLake catalogs cannot hold the
location marker, so OpenIVM records it in the frontend database: a persistent frontend
file finds the metadata again after reopening, while a process with an in-memory
frontend sets these two settings at startup, before refreshing. Views cannot be created
inside a PostgreSQL metadata catalog. DuckDB cannot commit the lake and the metadata catalog in one
transaction, so refresh uses a crash-safe three-step protocol whose data step is one
lake transaction (downstream views never see a partly refreshed backing table), and
lifecycle statements
and refreshes inside explicit transactions are rejected for these views. The PostgreSQL
metadata integration test runs against a local PostgreSQL 16 in CI; managed providers
are untested, and a client process running OpenIVM is still required. A source change
another client commits while a refresh runs is never lost: the stored watermark is a
snapshot with the source state the refresh read, and a refresh that saw a source change retries (see
[concurrency](concurrency.md#ducklake-sources-changing-during-a-refresh)). See
[metadata placement](internals/metadata-placement.md) for discovery, recovery and
multi-client semantics.

For native sources in another attached DuckDB database, refresh commits the MV
and its watermark together, then cleans up external source deltas. Rollback
cancels that cleanup. Cleanup retains changes needed by other consumers, including
MVs whose metadata lives in another native catalog. If cleanup encounters a
conflict, OpenIVM reports that the refresh committed and cleanup was deferred;
the committed watermark prevents those retained changes from being applied twice.

### Running without a persistent frontend file

Launch the built CLI without a database filename:

```bash
./build/release/duckdb
```

The frontend is now in memory. Attach your existing lake as `dl`, then attach
the persistent control database and select its metadata schema before creating
or refreshing views. For example, with PostgreSQL control metadata:

```sql
INSTALL postgres;
LOAD postgres;
ATTACH 'dbname=openivm host=localhost' AS control (TYPE postgres);
SET openivm_metadata_catalog = 'control';
SET openivm_metadata_schema = 'openivm';
SET openivm_internal_schema = 'openivm_internal';
SET openivm_archive_compiled_sql = true;
SET openivm_compiled_sql_retention = 1;
```

Replace the connection string with your control database's connection details.
On first setup, create the lake's MVs after these settings. Internal tables are
created in `openivm_internal` of the lake; user-facing MVs keep their requested
schemas. This setting does not move internal tables of existing MVs.

On subsequent startups, reattach the same lake and control database under the
same aliases and repeat the settings. Then refresh the existing MV directly:

```sql
PRAGMA refresh('dl.observation.product_summary');

SELECT view_catalog, view_schema, view_sql_name, operation, version,
       statement_count, last_outcome
FROM control.openivm.openivm_compiled_programs
WHERE view_catalog = 'dl' AND view_schema = 'observation'
  AND view_sql_name = 'product_summary'
ORDER BY operation, version;
```

The metadata and SQL archive survive closing the CLI because they are in the
control database. The in-memory frontend's discovery marker does not survive,
which is why the attachment aliases and metadata settings must be restored.
Leave `openivm_files_path` unset to avoid compiled SQL files. Run lifecycle and
refresh statements in autocommit mode when control metadata is separate from
the lake. Remote metadata still requires a client running OpenIVM; publishing
the extension does not install it in a managed service's server processes.

### Empty delta tables

DuckLake source tables do not get physical `openivm_delta_<source>` tables. Their
rows in the native `openivm_delta_tables` metadata table record source locations
and snapshot watermarks; the similarly named metadata table is not a row-change
buffer.

OpenIVM still creates `openivm_delta_<internal_key>` and, where a visible-output boundary
is used, `openivm_delta_openivm_visible_<internal_key>`. These are internal MV maintenance
objects, even for DuckLake targets. Empty contents do not mean change tracking is
broken: DuckLake changes are obtained from snapshots, and native delta buffers
can also be cleared after consumption. Keep these internal objects intact; they
are currently part of view creation and lifecycle handling. Removing unnecessary
DuckLake MV delta objects would require a code change, not manual deletion.

### Compiled SQL and file paths

SQL files are written only when `openivm_files_path` is set before the relevant
compilation. `PRAGMA openivm_files('product_summary')` shows their paths and whether
they exist. See [Inspect the generated SQL](build/building.md#inspect-the-generated-sql)
for directory setup. For automatic storage in metadata tables, set
`openivm_archive_compiled_sql = true` before CREATE or refresh. The default retains
the latest 10 distinct programs per view and operation; set
`openivm_compiled_sql_retention = 1` to retain only the latest of each kind.
No SQL artifact files are needed. See [archive controls](build/building.md#archived-compiled-sql)
and [compile-only output](build/building.md#inspect-or-save-compiled-sql-without-files).

## How it works

### Detection

OpenIVM automatically detects DuckLake tables at view creation time. When a base table
is backed by a DuckLake catalog, its entry in `openivm_delta_tables` is stored with
`catalog_type = 'ducklake'`. No user configuration is needed — DuckLake-specific
optimizations activate automatically.

When a stored view definition retains a table macro call, OpenIVM uses the
view's creation search path to resolve names inside the macro during refresh. Recreate older incremental
views whose retained macros fail to resolve so OpenIVM can record that path.

### Source delta detection (snapshot-based)

Standard DuckDB tables use separate delta tables (`openivm_delta_<table>`) with a multiplicity
column and timestamp. DuckLake tables don't need delta tables — DuckLake's built-in
change tracking provides the same information natively.

OpenIVM reads rows inserted and deleted between two snapshots directly from DuckLake.
Insertions get multiplicity `+1`; deletions get multiplicity `-1`. This produces
the same delta format as standard delta tables but without maintaining a separate copy.

The last-refreshed snapshot ID is stored in `openivm_delta_tables` and updated
after each refresh. CREATE stores the snapshot its initial load read: the load,
auxiliary state included, reads the sources in one transaction, so a write another
client commits after it is pending for the first refresh. The next refresh reads
changes between the stored snapshot and the current one. If the stored snapshot or
a later snapshot in that range has expired, OpenIVM recomputes the view once and
resumes incremental maintenance from the new checkpoint.

### N-term telescoping join rule

For joins over DuckLake tables, OpenIVM uses an N-term telescoping formula instead of
the default 2^N - 1 inclusion-exclusion terms.

**Standard inclusion-exclusion:** For N tables, generates all non-empty subsets —
2^N - 1 terms, each replacing a subset of base table scans with delta scans. Eligible
regular-table projection SQL compiled for external engines has a separate
[N-term path](operators/inner-join.md#regular-table-n-term-compilation).

**N-term telescoping** (DuckLake): For N tables, generates exactly N terms:

```
Term 0: delta(T0)   join T1_old  join T2_old  join ... join Tn_old
Term 1: T0_new      join delta(T1) join T2_old  join ... join Tn_old
Term 2: T0_new      join T1_new  join delta(T2) join ... join Tn_old
...
Term N-1: T0_new    join T1_new  join T2_new  join ... join delta(Tn)
```

Each term replaces exactly one table with its delta scan. Tables before the delta read their **current** (new) state; tables after the delta are pinned to their **old** state via `AT VERSION <snapshot_id>`. DuckLake's time travel enables reading the old state without storing a separate copy.

This is algebraically equivalent to inclusion-exclusion but avoids the exponential blowup:

| Tables | Inclusion-exclusion terms | N-term telescoping |
|---|---|---|
| 2 | 3 | 2 |
| 3 | 7 | 3 |
| 4 | 15 | 4 |
| 5 | 31 | 5 |

N-term telescoping can be disabled with `SET openivm_ducklake_nterm = false`, which falls
back to the standard 2^N - 1 inclusion-exclusion rule (also works with DuckLake tables).

### Empty-delta term skipping

When a table hasn't changed since the last refresh, its delta is empty and its term produces zero rows. OpenIVM detects this at plan time and skips generating that term entirely — avoiding the cost of plan copying, renumbering, delta scan creation, and SQL generation. Equal snapshot IDs (`last_snapshot_id == current_snapshot_id`) prove emptiness. Because snapshot IDs are catalog-wide, a changed ID may come from another table, so OpenIVM also probes `ducklake_table_insertions`/`ducklake_table_deletions` for the table itself. For inner joins, a term is also skipped when none of the delta's join keys matches the other side. These checks follow `openivm_skip_empty_deltas` (default `true`).

In a typical star schema (1 fact table + 4 dimensions), only the fact table changes between refreshes. The term count drops from 5 to 1.

If all tables are unchanged, the refresh is skipped entirely via the [empty delta skip](optimizations/empty-delta-skip.md) optimization.

## Supported operators

DuckLake-backed views support the following operator families. The refresh strategy depends on the query shape:

- Projection, filter, expressions
- Grouped and ungrouped aggregates, including AVG and STDDEV/VARIANCE decomposition
- Inner joins, cross joins, and arbitrary-predicate joins
- Joins use N-term telescoping when every join leaf is a DuckLake scan; for LEFT joins, each term demotes only the outer joins whose NULL-supplying side carries that term's delta
- Left, right, and full outer joins additionally use the standard partial-recompute/MERGE paths for NULL-padded rows
- UNION ALL
- DISTINCT
- Semi/anti joins for supported aux-state shapes
- [Window functions](operators/window-functions.md) on supported single-table and join shapes
- CTEs and decorrelated subqueries
- Chained/cascading materialized views

## Snapshot publication

```sql
CREATE MATERIALIZED VIEW dl.main.sales AS
SELECT customer_id, SUM(amount) AS total FROM dl.main.orders GROUP BY customer_id;
PRAGMA refresh('sales');
```

A new unordered DuckLake MV without a publication HAVING filter publishes a view
pinned to its committed maintenance snapshot instead of writing a second complete
table. Creation writes the result once, and each refresh moves the pin in its own
commit after the maintenance commit, so readers see the previous or the new
contents, never a partial refresh. This retains duplicate and NULL semantics,
hides maintenance columns, and uses the maintenance table's DuckLake change feed
for chained consumers. A child's stored query resolves the parent's current
publication, rather than retaining its first snapshot. While a parent's refresh
is interrupted, for example after its maintenance commit and before it moved its
pin, its children skip their refreshes with a warning and run none of their
refresh hooks; the parent's next refresh recovers, and the children then catch
up. This holds for children in any catalog, in autocommit and inside a caller's
transaction. `CREATE MATERIALIZED VIEW` over such a parent fails until the parent
has been refreshed.

`CALL ducklake_expire_snapshots(...)`, including the call `CHECKPOINT` makes with
`expire_older_than`, keeps every snapshot a materialized view is pinned to: OpenIVM
replaces the call's arguments with DuckLake's own selection minus the pinned
snapshots, so expiry removes everything else it would have removed. The snapshot a
refresh has chosen for its next pin is kept too, before the view moves to it. File cleanup
and compaction keep the files a retained snapshot reads. A refresh that publishes
moves the pin forward, so a retained snapshot is released by the next refresh that
republishes the view, and the expiry after it. A refresh that finds no source
changes, for example after writes only to other tables of the lake, advances the
view's watermarks without moving its pin, and the pinned snapshot is kept until
a later refresh republishes. Arguments that bind to constants, such as
`getvariable('expire_catalog')` or `now() - INTERVAL 1 DAY`, are evaluated
for the rewrite. An expiry OpenIVM cannot rewrite, such as a `SELECT` from
`ducklake_expire_snapshots` or a call with parameters (`$1`, `$name`), is refused
if it would remove a pinned snapshot; a dry run of such a call lists DuckLake's
own selection, pinned snapshots included. OpenIVM reads the pins from the attachment's
catalog, also for a lake attached `HIDDEN`; another connection cannot detach the
lake while the call runs (see [DETACH while a refresh runs](#detach-while-a-refresh-runs)). A dry run (`dry_run => true`) lists the snapshots the
call would expire and holds back no refresh. A reader's open transaction keeps the
result it started with across expiry. As with plain DuckLake tables, file cleanup can delete
files that only such a transaction still reads, so keep `delete_older_than`
longer than reader transactions. Another process attached
to the same catalog is not coordinated with: run expiry where the refreshes run.

HAVING and ordered/limited publication keep the physical-table path. CREATE OR
REPLACE keeps the mode of the view it replaces, and creates a new view in the
mode `openivm_snapshot_publication` selects; it is not supported for a
snapshot-published view with dependent views, or to give one a HAVING or
ORDER BY/LIMIT publication (use DROP and CREATE). A replacement swaps the
view's tables and publication before it commits the new metadata in one
transaction. If it stops in between, the view keeps its previous definition and is
marked, and the next refresh recomputes it; run the CREATE OR REPLACE again.
Because that recomputation writes the previous definition into the swapped data
table, CREATE OR REPLACE of any DuckLake materialized view (snapshot-published or
not) must keep the columns OpenIVM stores for it: the same names, order and
types, OpenIVM's hidden columns included. A replacement that adds, removes,
renames or retypes a column fails with `Cannot CREATE OR REPLACE MATERIALIZED
VIEW <name>: the new query changes the columns OpenIVM stores for the view` before
anything is swapped, and the existing view is unchanged. Run `DROP MATERIALIZED
VIEW` and `CREATE` instead. A query with other aggregates can change the hidden
columns even when the visible ones stay the same.
Snapshot-published views keep their refresh strategy instead of being
reclassified. Snapshot advancement is
performed by the native refresh executor; exported refresh SQL alone does not
perform publication, and Spark does not use snapshot publication.

`SET openivm_snapshot_publication = false` before CREATE keeps the physical copy,
for example for a parent that will be replaced in place while it has dependent
views. The setting affects future creation, not existing MVs.

## DETACH while a refresh runs

A refresh, `CREATE MATERIALIZED VIEW` and `CREATE OR REPLACE`, and an intercepted
`ducklake_expire_snapshots` read and write their catalogs by name, in several
transactions and on several connections. While one runs, `DETACH` of a database it
uses (the view's catalog, every source's catalog and the metadata catalog) is
refused, from any connection:

```
Catalog Error: Cannot DETACH 'dl': OpenIVM is using it to refresh materialized view 'dl.sales'. Retry after that has finished.
```

`ATTACH` (also `ATTACH IF NOT EXISTS` and `ATTACH OR REPLACE`) under such a name and
`ALTER DATABASE ... SET ALIAS` of such a database or to such a name are refused the
same way, also under `EXPLAIN ANALYZE`. `ATTACH` is refused even while the name holds
a database: that database can be another connection's uncommitted `ATTACH`, whose
rollback would leave the name free for this one. The check runs when the statement
executes, so a prepared statement is checked each time it runs and a plan that is
only extracted holds nothing.

A refresh holds its attachments until it ends, cascade, pipeline nodes and hooks
included, whether it succeeds or fails: those of every node from its start. A refresh
inside `BEGIN ... COMMIT`, a CREATE and an expiry hold theirs until their statement
ends; a refresh pragma that is only prepared holds nothing. Neither side waits: retry the `DETACH` once
the refresh has finished. A refresh or CREATE that starts while a `DETACH`,
`ATTACH OR REPLACE` or rename of one of its catalogs runs fails with an error naming
the catalog; retry it afterwards. The cleanup a refresh or `CREATE OR REPLACE`
inside `BEGIN ... COMMIT` defers to `COMMIT` (deleting change rows every view has
read, dropping change tables no view reads) is skipped for a catalog that holds
another database by then, and holds the catalogs it runs in until it has finished. The refresh
daemon's background refreshes count too, so a `DETACH` can be refused while the
daemon refreshes a view of that lake. Only these statements are checked: an
extension that detaches or renames a database through DuckDB's C++ API is not.

## Limitations

- **Metadata and data commit separately.** View data is published atomically in DuckLake. OpenIVM commits control
  metadata and source watermarks in a separate transaction. CREATE and `DROP VIEW` are also staged across catalogs.
  See [concurrency and operations](concurrency.md) and [metadata placement](internals/metadata-placement.md).
- **MotherDuck is unverified.** There is no integration coverage for managed DuckLake on MotherDuck; local success
  does not establish it.

- **No FK constraints.** DuckLake does not support `FOREIGN KEY` constraints, so the [FK-aware pruning](optimizations/fk-aware-pruning.md) optimization is not available. The [empty-delta term skipping](#empty-delta-term-skipping) optimization covers the most common case (unchanged dimension tables).
- **No ART indexes.** DuckLake tables don't support ART index creation. For `AGGREGATE_GROUP` views, group column identification falls back to metadata instead of the index catalog.
