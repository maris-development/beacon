# Changelog

Notable changes to Beacon. Format based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Every artifact in this repository — the `beacon-server` image, the `beacondb` Python package,
`beacon-datalake-cli`, and `@maris-development/beacon-client` — shares one version and is
released from a single `v*` tag. Releases before 2.0.0 are recorded in the
[GitHub releases](https://github.com/maris-development/beacon/releases).

## [Unreleased]

### Added

- **Virtual chunks in Icechunk tables.** `CREATE EXTERNAL TABLE ... STORED AS ICECHUNK` takes the
  option `virtual_chunk_containers`, a list of URL prefixes. The table then reads the chunks that a
  VirtualiZarr repository references in netCDF4 or HDF5 files below these prefixes. Beacon reads them
  through its own object stores, so storage secrets apply. Icechunk is now version 2.6.0. See
  [Virtual chunk references](docs/docs/2.1.0/formats/icechunk-reference.md#virtual-chunk-references).
- **Attached catalogs stay after a restart.** Beacon stores each `ATTACH` in the internal table
  `__beacon_catalogs`, and the next start attaches the catalog again. `DETACH` deletes the row. The
  row also holds the password or the token. With `BEACON_SECRETS_KEY` it is encrypted. Without the
  key it is clear text, and the log has a warning. A remote that is down does not stop the start, and
  a later query connects it. See
  [After a restart](docs/docs/2.1.0/data-sources/attach.md#after-a-restart).
- **Plugins in BeaconDB.** The `beacondb` package runs `INSTALL` and `UNINSTALL`. It keeps the
  plugins in `<home>/.beacondb/plugins/v<version>/<os>-<arch>`, and each `connect()` loads them.
  `connect()` has the new options `plugins_dir` and `plugins`. `BEACONDB_PLUGINS_DIR` replaces the
  base folder. See [Plugins in BeaconDB](docs/docs/2.1.0/sql/plugins.md#plugins-in-beacondb).
- **Live query list and cancel.** `GET /api/admin/queries` lists the queries that run now.
  `DELETE /api/admin/queries/{query_id}` stops one. `beacon.system.running_queries` gives the same
  list in SQL. Only the super-user can use the routes. The admin UI has a **Queries** page with the
  list and a stop button. The TypeScript client has `admin.listRunningQueries`,
  `admin.getRunningQuery` and `admin.cancelQuery`. See
  [See and stop the queries that run now](docs/docs/2.1.0/api/querying/index.md#see-and-stop-the-queries-that-run-now).

- **GeoParquet `geometry_encoding` option.** `'geometry_encoding' 'wkb'` writes each geometry column
  as WKB, for readers that do not read native GeoArrow. The default `geoarrow` keeps the native
  encoding. The `geoparquet` output format takes the same key, and `to_geoparquet` takes
  `encoding`. See [GeoParquet options](docs/docs/2.1.0/formats/geoparquet.md#options).
- **The query text in the log.** The `query started` log line shows the SQL text or the JSON body
  of the query, in the field `sql` or `query`. Filter the log on `query_id` to get the text and
  each other line of one query. A text of more than 4 000 characters is cut. The text is not
  masked, so a secret value in a statement such as `CREATE SECRET` is readable in the log.
- **Grid options for nd plugin tables.** `skip_unbroadcastable` skips an nd record batch whose
  columns have no common grid. `skip_inferred_unbroadcastable` keeps the grid with the most columns
  and gives null for the other columns. `read_dimensions` gives the grid as a list of dimensions.
  Enable only one of the three options.
- **`SHOW CATALOGS` and `SHOW TABLES FROM`.** `SHOW CATALOGS` lists `beacon` and the attached
  catalogs. `SHOW TABLES FROM lake` lists the tables of one catalog, and `SHOW TABLES FROM lake.public`
  lists the tables of one schema. See
  [List catalogs and tables](docs/docs/2.1.0/data-sources/attach.md#list-catalogs-and-tables).
- **Comments on the tables of an attached catalog.** `COMMENT ON TABLE lake.public.obs` and
  `COMMENT ON COLUMN lake.public.obs.depth` work. The comment stays in the local Beacon and replaces
  the comment of the remote table. It stays after a `DETACH` and a restart. `COMMENT ON ... IS NULL`
  also deletes the comments of a table that no longer exists. The
  `/api/admin/table-comments/{table}` routes take a full table name. See
  [Comments on an attached table](docs/docs/2.1.0/sql/comment-on.md#comments-on-an-attached-table).
  ([#801](https://github.com/maris-development/beacon/issues/801))
- **Dashboard in the admin UI.** The **Server** page shows charts of the finished queries, their
  duration and the rows that they read, for 1 hour to 30 days. It also lists the slowest queries.
  See [Admin Web UI](docs/docs/2.1.0/connect/web-admin-ui.md).
- **Query history in the admin UI.** The **Queries** page has a **History** tab with the finished
  queries. You can search and sort them, see the plan graph, and open a query in the editor.
  See [Admin Web UI](docs/docs/2.1.0/connect/web-admin-ui.md).
- **Server log in the admin UI.** The **Logs** tab of the **Server** page shows the newest log lines, with
  a level filter and a search. `GET /api/admin/logs` returns them as JSON. Only the super-user can read
  them. Beacon keeps at most 10,000 lines in memory, and a restart clears them.
- **Failed queries with their error.** The new table `beacon.system.failed_queries` holds each query that
  ends with an error: the caller, the time, the text, the duration and the error. The **Queries** page of
  the admin UI shows them on the **Failed** tab. Beacon does not delete old rows.
  See [Querying](docs/docs/2.1.0/api/querying/index.md).
- **Sort and filter all rows of a result in the admin UI.** A click on a column header sorts the full result on
  the server when only a part of it is loaded. Each column also has a filter.
- **Run one of many statements in the admin UI.** The SQL editor runs the selected text, or the statement
  at the cursor.
- **Column completion in the SQL editor of the admin UI.** The editor suggests the columns of the tables
  that a query names. It stays fast for a table with more than 100,000 columns. It finds names by words,
  and it puts the names that you use often first. It also suggests join conditions after `ON`, and the
  columns for `GROUP BY`.
- **Compressed table schemas.** `GET /api/table-schema` sends gzip to a client that accepts it.
- **SQL formatter in the admin UI.** Click **Format** in the query editor, or press Shift + Alt + F.
- **Create statements in the query editor of the admin UI.** Each table in the table list has a menu
  that previews its rows, and opens or copies its create statement with line breaks. The **Definition**
  tab on the **Tables** page shows the same layout, with SQL colors.
- **Error marks in the SQL editor of the admin UI.** The editor underlines the word that a syntax
  error points at, and unknown columns, tables and functions.
- **Column profiles in the admin UI.** On the **Tables** page, click a column name to see its range,
  mean, empty values and distinct values.
- **Descriptions in the admin UI.** The **Tables** page shows the comments of a table and its columns,
  and you can edit them there. The table list of the query editor shows them as tooltips.
  See [Admin Web UI](docs/docs/2.1.0/connect/web-admin-ui.md).
- **Query tabs keep their results in the admin UI.** A query continues when you open another tab or
  page. Its results stay until you close the tab, reload the browser or sign out.
- **Charts of query results in the admin UI.** The results panel has a **Chart** view with line, bar
  and scatter charts of up to 10,000 rows. An axis for a depth can go down.
  See [Admin Web UI](docs/docs/2.1.0/connect/web-admin-ui.md).
- **New results panel in the admin UI.** The query editor shows the time, the rows and bytes read, and
  the speed of a query while it runs. The grid is denser, shows the column types and has a bar in each
  number cell. You can sort the loaded rows and copy a cell or all loaded rows.
  See [Admin Web UI](docs/docs/2.1.0/connect/web-admin-ui.md).
- **Live rows and bytes read.** `GET /api/admin/queries` and `beacon.system.running_queries` have the new
  fields `input_rows` and `input_bytes`. See [Querying](docs/docs/2.1.0/api/querying/index.md).
- **Graph of a query plan in the admin UI.** **Explain** and **Analyze** show the plan as a graph with
  blocks for the stages: read, network, compute, exchange and output. The
  link width shows the rows, and a bar shows the share of the compute time. Slow operators are
  orange. The text tree stays.
  See [Admin Web UI](docs/docs/2.1.0/connect/web-admin-ui.md).

### Changed

- **New look of the admin UI.** The UI has cool gray colors with one cobalt blue, compact controls and
  one sidebar. The SQL colors fit this theme, and red is for errors only. The top bar is gone.
  Arctic is the default theme. The other themes are Lagoon, Aurora, Dune and Graphite.
- **Comments are in one internal table.** Beacon keeps all comments in `__beacon_comments`. The
  first start copies the comments of 2.1.0 or earlier. The internal table `__beacon_migrations`
  records this change. `beacon.system.comments` has the new first columns `table_catalog` and
  `table_schema`.
  ([#801](https://github.com/maris-development/beacon/issues/801))
- **Crawlers are in one internal table.** Beacon keeps the crawler definitions in
  `__beacon_crawlers`. The first start copies the crawlers of 2.1.0 or earlier. After a downgrade,
  the older version shows the crawlers from before the upgrade.
- **Short errors and plans for wide tables.** An unknown column in a query on an input with more
  than 20 columns gives a short error. The error shows the unknown name, at most 5 near names and
  the column count. Before, the error showed each column name. `EXPLAIN`, `EXPLAIN ANALYZE`,
  `/api/explain-query`, `/api/explain-analyze-query` and the stored query metrics show the first
  20 items of a long column list in a plan, then `… (N more)`. The column lists are the
  projection of a scan and the expressions of a projection. All other lists stay complete.
  `EXPLAIN VERBOSE` shows the full plans.
- **`DESCRIBE` is a read for each caller.** `DESCRIBE <table>` and `DESCRIBE <query>` need the
  grants that a `SELECT` of the table or the query needs. With grant enforcement on, `DESCRIBE`
  was for the super-user only. The result columns and values do not change. A `DESCRIBE` inside
  another statement, such as `EXPLAIN DESCRIBE t`, now fails for each caller. See
  [Access control](docs/docs/2.1.0/security/access-control.md).
- **Nd plugin tables refuse columns with no common grid.** A plugin table with `beacon.nd` columns
  of different dimensions gave the cross product of those dimensions. Such a query now fails,
  until the table has one of the grid options. The check uses the columns of the query, so
  `SELECT lat, lon` with `lat(lat)` and `lon(lon)` fails, and `COUNT(*)` fails on a table with
  columns of different grids.
- **Plugins use the Beacon memory pool.** A `MemoryReservation` in a plugin counts against the
  memory limit of Beacon. A table type gets the pool from `context.memory_pool()` and from
  `runtime_env().memory_pool`. A file format gets it in the new field `memory_pool` of
  `ScanRequest` and `WriteRequest`. Before, a plugin had its own pool without a limit. The plugin
  SDK ABI is now 8. Rebuild each native plugin with the new SDK, because Beacon refuses a plugin
  with an older SDK ABI. Plugin test code that implements `HostApi` must add `memory_pool`, and
  code that builds a `ScanRequest` or a `WriteRequest` must set the new field.
  ([#710](https://github.com/maris-development/beacon/issues/710))
- **`ATTACH` never replaces a catalog.** `ATTACH` with a name in use fails, and `ATTACH ... AS beacon`
  fails too. Before, both replaced the catalog. The same `ATTACH` again, with an equal name, URL and
  `'tls'`, connects again and reads the new list of tables. A name holds only letters, digits, `_` and `-`. See
  [ATTACH](docs/docs/2.1.0/data-sources/attach.md).
- **`ATTACH` refuses an option that it does not know.** Before, Beacon ignored such an option.
  `'tls'` takes only `'true'` or `'false'`. The new option `'type'` names the type of the catalog. The
  only type is `beacon`, and it is the default. See
  [ATTACH](docs/docs/2.1.0/data-sources/attach.md).
- **An `ATTACH` URL can hold a username, a password and a path.** Beacon connects with the username
  and the password of `beacon://analyst:…@host:port`, and stores them as it stores the options. The
  path is for a remote behind a reverse proxy. See
  [ATTACH](docs/docs/2.1.0/data-sources/attach.md).
- **The default catalog is fixed.** `SET` and `RESET` of `datafusion.catalog.default_catalog` fail.
  `DETACH beacon` stays an error. In Python, `detach("beacon")` raises instead of `False`.
- **`SHOW TABLES` lists only the catalog `beacon`.** Before, it also listed the tables of each attached
  catalog. Use `SHOW TABLES FROM <catalog>` for those.

### Fixed
- **Operator metrics of finished queries.** `node_metrics` in `beacon.system.query_metrics` held the
  numbers of one partition. It now holds the total of all partitions. Older rows keep the low numbers.
- **Decimals and dates in the admin UI.** The result grid showed a decimal without its decimal point, so
  `1.00` was `100`. It showed a date as a number of milliseconds.
- **CPU use on the Server page.** `GET /api/info` gave 100% for each CPU on Windows, and the average
  since the start of the computer on Linux. It now gives the load between two requests.

- **`DROP` deletes only its own table.** `DROP TABLE lance` deleted the data of all managed tables, and
  `DROP TABLE __materialized__` deleted the data of all materialized views. A `DROP` that cannot delete
  the definition of the table now fails, and the table stays. Before, Beacon only logged this, and the
  table came back after a restart.
- **Zarr and Icechunk arrays with the `numcodecs.zlib` codec read.** A group with such an array failed
  with `codec numcodecs.zlib is not supported`. VirtualiZarr writes this codec for the compressed
  chunks of a netCDF4 or HDF5 file.
- **A view that does not load at the start is not lost.** A view over an attached table, over
  `beacon.system`, over a table that is gone, or over a view with a later name was absent after a
  restart. The view now keeps its name and loads at a later query. A query gives the reason until then. `CREATE VIEW` with the name of
  such a view now fails, so use `CREATE OR REPLACE VIEW`. A crawler skips the name too. See
  [CREATE VIEW](docs/docs/2.1.0/sql/create-view.md).
- **Index statements and `COMPACT TABLE` accept each table name.** `CREATE INDEX`, `DROP INDEX`,
  `SHOW INDEXES` and `COMPACT TABLE` did not find a table such as `public."my-table"`, with a schema
  and a dash in its name.
- **`DETACH` removes the catalog.** The name stayed as an empty catalog in the listings.
- **`ATTACH` lists only the tables of the remote itself.** For a remote with an attached
  catalog of its own, the table `lake.public.obs` of that remote showed as its `public.obs`.
- **The catalog listings check an attached table under its full name.** `GET /api/catalogs` and the
  metadata commands of Flight SQL checked `public.obs` for the table `lake.public.obs`. A grant on
  the local table then showed the attached table, and a grant on `lake.public.obs` did not show it.
- **A table listing contacts no attached remote.** `SHOW TABLES` and `information_schema.tables`
  loaded each table of an attached Beacon. One remote that was down made them fail, and
  `GET /api/tables` and `GET /api/catalogs` then returned an empty list. The tables of an attached
  Beacon now show the type `BASE TABLE`.
- **Flight SQL `GetTables` loads the table schemas only when the client asks for them.** `ATTACH`
  uses this command. A remote server with this version no longer loads each table for an `ATTACH`.
- **A write through Flight SQL runs once.** The step that prepares a statement also ran it, so an
  `INSERT` or `UPDATE` could change the data twice. It now only makes the plan.
- **`/api/tables-with-schema` returns the table metadata.** Each entry has the new field
  `metadata` with the schema metadata of the table, for example the table comment. The endpoint
  returned only the columns, so the table comment showed only in `/api/table-schema`.
- **A long error message reaches the client.** The server cuts an error body of more than 1 MiB
  and ends it with `… (truncated)`. A JSON error body stays a valid JSON string. In 2.1.0 the
  client got only `the error response could not be read`, for example for an error that listed
  each column of a wide table.
- **A client that disconnects stops its query.** A query with an output format ran to its end after
  the client left. A heavy join also ran to its end. Both now stop.
- **The GeoParquet writer writes the geometry columns of the result.** `COPY ... STORED AS
  GEOPARQUET`, the `geoparquet` output format and `to_geoparquet` write a GeoArrow column, for
  example from `ST_Point` or from a GeoParquet file, as it is. In 2.1.0 the writer always added a
  `geometry` column, so a copy of a GeoParquet table failed with `Field "geometry" exists 2 times`.
  A column of mixed geometry types is written as WKB. The column named `geometry`, else the first
  geometry column, is the primary column. A PROJJSON CRS goes into the file. See
  [GeoParquet](docs/docs/2.1.0/formats/geoparquet.md#write-with-copy-to).
- **The GeoParquet writer finds the coordinate columns by the whole name.** The names are `lon`,
  `long`, `lng`, `longitude` and `x`, and `lat`, `latitude` and `y`, in any case. In 2.1.0 a part of
  the name was enough, so `salinity` or `platform` became the latitude. No match, or more than one
  match, is now an error.
- **`COPY ... STORED AS GEOPARQUET` reads its `OPTIONS`.** The keys are `longitude_column`,
  `latitude_column` and the new `geometry_column`. In 2.1.0 the writer ignored them. Beacon refuses
  an unknown key. The `geoparquet` output format also takes `geometry_column`, and
  `to_geoparquet` takes `geometry`.
- **A GeoParquet file without a non-null point reads back.** The writer leaves out the bounding box.
  In 2.1.0 it wrote `[null, null, null, null]`, and the read failed.

- **External tables follow the server type widening again.** An external table without the
  `type_widening` and `type_widening_on_conflict` keys uses `BEACON_TYPE_WIDENING_STRATEGY` and
  `BEACON_TYPE_WIDENING_ON_CONFLICT`, as in 2.0. In 2.1.0 such a table used `default` and `fail`, so
  a 2.0 table on a server with `numpy` or `keep_first` failed after the upgrade. A table with one of
  the keys keeps its own rule. See
  [Schema inference](docs/docs/2.1.0/sql/create-external-table.md#schema-inference).
- **A CSV table reads with its own `type_widening_on_conflict`.** In 2.1.0 a CSV table with
  `'type_widening_on_conflict' 'keep_first'` on a server with the `fail` rule failed each query with
  a parse error. The scan now reads such a file as text and gives null for a value that the first
  type cannot hold.
- **N-dimensional NetCDF output marks empty cells.** A grid cell with no row or a null value holds
  the largest value of its type, and the `_FillValue` attribute marks that value. In 2.1.0 such a
  cell held the smallest value of its type, or the NetCDF default fill, with no `_FillValue`. A
  reader then showed `-1.8e308` as data.

## [2.1.0] — 2026-12-07

### Added

- **Datasets directory cache.** `BEACON_DATASETS_CACHE_ENABLED=true` keeps the files of a mounted
  datasets directory open between reads, which makes reads from NFS and slow disks faster.
  `BEACON_DATASETS_CACHE_BLOCK_SIZE` also keeps file blocks in memory. Writes through Beacon show at
  once, and changes by other programs show after `BEACON_DATASETS_CACHE_REVALIDATE_MS`. The cache is
  off by default and has no effect on a datasets directory on S3.
- **SQL functions.** `CREATE [OR REPLACE] FUNCTION f(a BIGINT) RETURNS VARCHAR RETURN <expression>`
  makes a function from one scalar expression. Beacon puts the expression in place of each call, so
  filters on it are pushed down. `DROP FUNCTION`, `SHOW CREATE FUNCTION` and
  `COMMENT ON FUNCTION` complete the set. `SHOW FUNCTIONS` shows the argument names and the comment.
  Functions survive a restart. Only the admin can create or drop one, and any user can call it.
  ([#597](https://github.com/maris-development/beacon/issues/597))
- **ERDDAP tables (beta).** `CREATE EXTERNAL TABLE t STORED AS ERDDAP LOCATION 'https://host/erddap/tabledap/<id>'`
  reads an ERDDAP tabledap dataset. Beacon sends filters and columns to ERDDAP. The ERDDAP
  attributes are table and column metadata, and `title`, `long_name` and `units` give the comments.
- **NetCDF attributes on write.** `combine_attrs` on a `netcdf` output writes a `<variable>.<attribute>`
  or `.<attribute>` column with one unique value as a NetCDF attribute. `identical` keeps a column
  with more values as a variable, `first` keeps the first value, and `drop_conflicts` drops the
  column. In a JSON query, use `"format": { "netcdf": { "combine_attrs": "identical" } }`. The plain
  name `"netcdf"` keeps the default options. In SQL, use
  `COPY ... STORED AS NC OPTIONS ('combine_attrs' 'identical')`. Without the option, the output does
  not change.
- **NetCDF compression.** `compression: { "level": 0-9, "shuffle": true }` on a `netcdf` output
  writes each variable with deflate. `chunk_rows` sets the rows in one chunk of `obs`, with a
  default of 65536. In SQL, use the keys `compression.level`, `compression.shuffle` and
  `chunk_rows`. ([#576](https://github.com/maris-development/beacon/issues/576))
- **Ragged NetCDF files.** `STORED AS NC` and `read_netcdf` read a file with CF contiguous ragged
  arrays, for example a World Ocean Database file. Beacon gives one row for each level of each
  cast. See [Ragged files](docs/docs/2.1.0/formats/netcdf-reference.md#ragged-files).
  ([#703](https://github.com/maris-development/beacon/pull/703))
- **External table options.** `'skip_invalid_files_on_scan' 'true'` lets a query skip a file that it
  cannot open or read. `'skip_invalid_files_on_inference' 'true'` lets schema inference skip such a
  file. Beacon writes a warning for each file that it skips. `type_widening` and
  `type_widening_on_conflict` set the schema merge rule of one table. `parallel_schema_inference`
  infers the file schemas on parallel tasks. A scan error names the table, the file type and the
  file. See [CREATE EXTERNAL TABLE](docs/docs/2.1.0/sql/create-external-table.md).
- **Tables over other buckets.** A `LOCATION` with a scheme, such as `s3://other-bucket/obs/`,
  `gs://`, `az://` or `https://`, reads that store, for each table type except Delta and Iceberg,
  and for plugins. An Icechunk table takes its credentials from the environment, not from a storage
  secret. Icechunk refuses `https://` when Beacon has a datasets directory. A path with no scheme and
  an absolute path name the datasets directory. On a server,
  `file://` names the local datasets directory, also when the datasets directory is on S3. See
  [Object Storage](docs/docs/2.1.0/data-sources/object-storage.md).
- **Storage secrets.** `CREATE SECRET` with `TYPE S3`, `GCS` or `AZURE` gives the credentials of
  one bucket (`SCOPE 's3://bucket'`) or of one backend (`SCOPE 's3://'`). The longest scope wins.
  `REGION`, `ENDPOINT`, `ALLOW_HTTP` and `SKIP_SIGNATURE` work. A secret applies to the stores that
  Beacon builds after it. A store that exists keeps its old credentials after `DROP SECRET` or a
  new secret with the same name. A restart applies the change to all stores. Beacon forgets a plain secret when
  the server stops. A table over another bucket therefore needs `CREATE PERSISTENT SECRET` or the
  environment. Only a super-user can run `CREATE SECRET`. See
  [Secrets](docs/docs/2.1.0/sql/secrets.md).

### Changed

- **The upload size limit is 50 GiB.** When `BEACON_MAX_UPLOAD_BYTES` is not set, the admin API
  accepts a file of up to 53687091200 bytes. The old limit was 5 GiB. `0` still turns the limit off.
  See [Upload size limit](docs/docs/2.1.0/server/configuration.md#upload-size-limit).
- **Only a super-user can read by URL scheme.** For other callers, these sources refuse a path
  with a URL scheme, also when `BEACON_AUTH_ENFORCE` is off:
  - the `read_*` and `read_*_schema` functions, and `list_datasets()`
  - `read_delta`, `read_iceberg` and `read_icechunk`
  - the `read_<format>` function of a plugin
  - the `from` of a JSON query

  A read of a table needs only the table grant, wherever its files are.
- **An absolute path names the datasets directory.** With a datasets directory, `/obs/a.parquet` is
  `obs/a.parquet`. A full local path such as `/beacon/data/datasets/obs/a` now names
  `beacon/data/datasets/obs/a` in the datasets directory. Write paths relative to the datasets directory.
- **An absolute path in `COPY TO` writes in the local datasets directory.** With a local datasets
  store, `COPY ... TO '/x/out.parquet'` writes in that directory, not elsewhere on the disk. A plugin that parses an absolute folder with `ListingTableUrl::parse` also
  reads in that directory. A plugin uses `Host::listing_url` to resolve a folder.
- **Managed tables docs.** The managed tables page has no Iceberg text. Lance is the only engine,
  and a managed table cannot live on S3. The upgrade guide describes how to move a 1.8.0 Iceberg
  managed table. ([#663](https://github.com/maris-development/beacon/issues/663))
- **NetCDF reads through the ND framework.** The NetCDF scan runs on the ND framework. The framework
  gives the slices and the chunk prune. One large file reads on several partitions, and a filter on
  a coordinate skips chunks. Beacon decodes the CF conventions of a NetCDF variable with the ND
  framework. Some column types and values change:
  - A CF time variable is `Timestamp(Microsecond)`, not `Timestamp(Nanosecond)`.
  - Packed values (`scale_factor`, `add_offset`) get the float type of those attributes, for
    example `Float32`. Else they are `Float64`.
  - `missing_value`, with one or more values, turns the values into nulls.
  - `valid_min`, `valid_max` and `valid_range` turn the values outside the range into nulls.
  - A `_FillValue` of another type than the variable applies. Beacon casts it to the type of the
    variable.
  - A packed time variable decodes to a timestamp, not to `Float64`.
  - A NaN or infinite time value is null.
  - A time unit in singular form, as an abbreviation or with capitals (`hour`, `h`, `Days`)
    decodes. A time of day or a zone in the reference date applies. Before, Beacon ignored it.
  - Calendar `julian` decodes. Calendars such as `noleap` and `360_day` stay numbers.
  - The unit `nanoseconds since ...` stays numbers in the stored type, for example `Int64`.
    Beacon's NetCDF writer writes this unit for a `Timestamp(Nanosecond)` column, so such a file
    reads back as numbers.
  - A variable shorter than its unlimited dimension gives nulls past its length.
  - Beacon leaves out a variable that it cannot model, with its attribute columns. An example is
    `m(x, x)` with a repeated dimension. Beacon then also leaves out `m.units`.
  - A ragged NetCDF file has one dimension, `row`. With `read_dimensions`, give `['row']`. With
    another list and `skip_unbroadcastable`, Beacon skips the file with a warning.

  A stored table keeps its stored column types. Refresh each NetCDF table with a packed time
  column: use `REFRESH`, or drop the table and create it again. Else a stored `Float64` column gets
  the microseconds since 1970, with no error.

- **TIFF reads through the ND framework.** The TIFF scan runs on the ND framework. The column names
  and types do not change. One large raster reads on several partitions, and a filter on
  `geo.lat` or `geo.lon` skips tiles. `COUNT(*)` and `LIMIT` reach the scan.

  **Breaking:** A TIFF table does not support `PARTITIONED BY` now. A query on a stored partitioned
  TIFF table gives an error. Drop the table and create it again without `PARTITIONED BY`.

- **HDF5 reads through the ND framework.** The HDF5 scan runs on the ND framework, and HDF5 uses the
  NetCDF CF decode. The column names do not change: nested groups, compound members, group
  attributes and the OptoDAS convention read as before. Some column types and values change:
  - A CF time variable is `Timestamp(Microsecond)`, not `Timestamp(Nanosecond)`. The OptoDAS
    `time` column stays `Timestamp(Nanosecond)`.
  - Packed values get the float type of `scale_factor` or `add_offset`, for example `Float32`.
  - `missing_value`, `valid_min`, `valid_max` and `valid_range` turn values into nulls.
  - An attribute with more than one value gives no column.
  - `COUNT(*)` gives an error. Use `COUNT(column)`.

  **Breaking:** An HDF5 table does not support `PARTITIONED BY` now. A query on a stored
  partitioned HDF5 table gives an error. Drop the table and create it again without
  `PARTITIONED BY`. Refresh each HDF5 table with a CF time column: use `REFRESH`, or drop the
  table and create it again.

- **The server owns users and roles.** The engine has no users, no roles and no identity. The server
  checks each request, and it gives the engine the access rules of the caller. The server keeps
  users, roles and rules in `beacon-auth.json`, next to `beacon.db`. On the first start, it copies
  them from the internal tables of `beacon.db` and drops those tables. Make a backup of `beacon.db`
  before the upgrade. Include the file in your backup. `CREATE USER`,
  `CREATE ROLE`, `GRANT`, `DENY`, `REVOKE` and `ALTER ROLE` work as before on the server.
  ([#669](https://github.com/maris-development/beacon/issues/669))
- **Plugin tables read the Beacon object stores.** The table code of a plugin table type gets the
  object stores of Beacon through `runtime_env().object_store(url)`. `datasets://` is the datasets
  store, with the credentials of Beacon. Beacon resolves the `LOCATION` text for the plugin: the new
  SDK type `Host` (from `Host::of(state)`) gives the store and the path with `open`, `listing_url`
  and `resolve`, and a relative `LOCATION` is a path in the datasets directory. A plugin cannot replace
  a store of Beacon. The plugin SDK ABI is now 7. Rebuild each native plugin with the new
  SDK, because Beacon refuses a plugin with SDK ABI 6.
  ([#653](https://github.com/maris-development/beacon/issues/653))

- **File statistics belong to an external table.** Set `'use_statistics_pruning' 'true'` in the
  `OPTIONS` of a table. Beacon then keeps one statistics table for it in `beacon.db`, and a query on
  the table prunes the files that cannot match. A refresh reads only the new and changed files.
  `statistics_columns` names the columns, and a table with more than 1,000 range columns needs it.
  `statistics_refresh_interval` sets the seconds between two refreshes, 900 by default.
  `ANALYZE FILES [<table>]` starts a background refresh of one table or of each table, and returns
  at once with one row per table: `started` or `queued`.
  `table_statistics('<table>')` shows the statistics to the super-user. `DROP TABLE` deletes them.
  `BEACON_FILE_STATS_MAX_REFRESHES`, 2 by default, limits the tables that refresh at the same time.
  The `enable_statistics` option of a NetCDF, HDF5 or Zarr table now has effect. See
  [File statistics](docs/docs/2.1.0/internals/file-statistics.md).
- **Plugin functions get literal arguments as scalars.** A native plugin function gets each literal
  argument as `ColumnarValue::Scalar`, not as an array with one copy per row. So a function can
  require a constant argument, or prepare a constant one time per batch. The plugin SDK ABI is now
  4. Rebuild each native plugin with the new SDK, because Beacon refuses a plugin with SDK ABI 3. A
  body that accepts only `ColumnarValue::Array` must also accept a scalar. `invoke_arrays` still
  gives arrays. ([#612](https://github.com/maris-development/beacon/issues/612))
- **The NetCDF writer is pure Rust.** Beacon writes NetCDF and HDF5 output with oxcdf, not with the
  netCDF-C library. Beacon writes a null value of a string column as an empty string. A string
  variable has no `_FillValue`, so the value reads back as an empty string. An attribute above
  64 KiB fails the write. Beacon cuts a string value and a text attribute at the first NUL byte. A
  failed write leaves no file at the output path. ([#658](https://github.com/maris-development/beacon/issues/658))
- **NetCDF output goes through the object store.** The NetCDF and HDF5 writers write through the
  object store of the target, so a NetCDF `COPY` to a remote store uploads the file. A NetCDF or
  HDF5 `COPY` to a local or relative path now writes to that path, not under the tmp folder. Beacon
  writes the file to a temporary file in its tmp folder first, then uploads it. A failed write puts
  no new object at the target. ([#658](https://github.com/maris-development/beacon/issues/658))

### Removed

- **`COUNT(*)` on NetCDF tables.** A NetCDF query must read at least one column of the file. Use
  `COUNT(column)`.
- **`PARTITIONED BY` on NetCDF tables.** A query on a partitioned NetCDF table gives an error.
  A crawler makes NetCDF tables without partition columns.
- **Users in the embedded database.** `beacondb.connect()` has no `auth`, `username`, `password`,
  `token`, `admin_username`, `admin_password` and `anonymous` arguments. `Connection.connect_as()`,
  `as_anonymous()`, `whoami()` and `auth_enabled` are gone. The SQLAlchemy URL refuses a user name
  and a password. A process that opens a `beacon.db` file has full access to it. The user
  statements, such as `CREATE USER` and `GRANT`, fail in the embedded database. Use the Beacon
  server for users and roles. ([#669](https://github.com/maris-development/beacon/issues/669))
- **The datasets-wide file statistics.** `beacon.system.file_stats`, `beacon.system.file_stats_segments`
  and `file_statistics(path)` are gone. A query on them now fails with "not found". Use
  `table_statistics('<table>')`. The `read_*()` functions
  no longer prune on file statistics, and the schema cache is gone. `ANALYZE FILES '<prefix>'` and
  `ANALYZE FILES FORCE` are gone. The variables `BEACON_FILE_STATS_INTERVAL_SECS`,
  `BEACON_FILE_STATS_ON_STARTUP`, `BEACON_FILE_STATS_BATCH_FILES`,
  `BEACON_FILE_STATS_TARGET_GROUP_FILES`, `BEACON_FILE_STATS_MIN_GROUP_FILES`,
  `BEACON_FILE_STATS_PREFIX_DEPTH`, `BEACON_FILE_STATS_SCAN_PREFIX`,
  `BEACON_FILE_STATS_DISCOVERY_CHUNK` and `BEACON_FILE_STATS_SCHEMA_CACHE` have no effect.
- **The file statistics cache.** `view_dataset_statistics(path)`,
  `view_external_table_statistics(table_name)` and `view_statistics_cache()` are gone. No table
  filled their cache. `BEACON_STATS_CACHE_CAPACITY` has no effect. Use
  `table_statistics('<table>')`.
- **The netCDF-C reader.** Beacon reads NetCDF and HDF5 only with the pure-Rust reader.
  `BEACON_NETCDF_USE_RUST_READER` and `BEACON_HDF5_USE_RUST_READER` have no effect. The table
  option `use_rust_reader` has no effect, and Beacon logs a warning for `'false'`.
  ([#658](https://github.com/maris-development/beacon/issues/658))
- **The `static-netcdf` feature and the netCDF-C build requirement.** A build of Beacon or of
  `beacondb` needs no netCDF-C or HDF5 library. The `beacondb` wheels hold no netCDF-C or HDF5
  library. `beacon-arrow-netcdf` no longer exports `NcChar`, `NcString`, `netcdf` and `netcdf_sys`.
  ([#658](https://github.com/maris-development/beacon/issues/658))
- **BBF.** `STORED AS BBF`, `read_bbf`, `read_bbf_schema`, the JSON `bbf` source and `fromBbf` in
  the TypeScript client are gone. A stored BBF table is skipped at startup, with an error in the
  log. Convert BBF data to a different format with an earlier release before the upgrade.

### Fixed

- **`DELETE` and `UPDATE` on a managed table cast string literals.** A `WHERE` that compared a
  `TIMESTAMP` or `DATE` column with a string, such as `WHERE time = '2024-09-02T11:00:00'`,
  failed with `could not convert to literal of type 'Timestamp(...)'`. Beacon now casts the string
  to the column type, as `SELECT` does.

## [2.0.2] — 2026-10-13

Beacon 2.0.2 fixes one regression in the JSON query API. A 2.0.1 server upgrades in place.

### Fixed

- **A JSON query filter can name a select alias again.** A filter on the `alias` of a `select`
  item failed with `No field named "<alias>"` since 2.0.0. Beacon now filters on the column or the
  function behind the alias. An alias wins over a source column with the same name. See
  [JSON Query DSL](docs/docs/2.0.2/api/querying/json.md#filters).
  ([#571](https://github.com/maris-development/beacon/pull/571))

### Fixed

- **A count on a MySQL table works.** `SELECT count(*) FROM t WHERE revenue > 40` reads no column
  of `t`, so Beacon sent a `SELECT` with an empty select list. MySQL rejected it with a syntax
  error. Beacon now sends `SELECT 1` for such a `SELECT`, for every SQL database engine.
  ([#497](https://github.com/maris-development/beacon/issues/497))

## [2.0.1] — 2026-10-08

Beacon 2.0.1 adds table and column comments, role settings, and per-role limits on the CPU time
and the output rows of a query. It fixes wrong results from federated tables and from
`IS NOT NULL` filters on n-dimensional datasets. Two changes can break a setup: the GeoTIFF
coordinates move to the pixel centers, and table extensions are removed. A 2.0.0 server upgrades
in place.

### Added

- **Role settings.** `ALTER ROLE r SET key = value` and `ALTER ROLE r RESET key` store key-value
  settings on a role. Only the super-user runs them. `beacon.system.role_settings`, the `settings`
  column of `beacon.system.roles` and `GET /api/admin/auth/roles` show them. `DROP ROLE` deletes
  the settings of the role. ([#529](https://github.com/maris-development/beacon/pull/529))
- **A CPU limit for each query.** `ALTER ROLE r SET query_cpu_limit_ms = 30000` stops a query of
  that role when it uses more CPU time. The super-user has no limit. When two roles of a user set
  a limit, the larger one wins, and `0` means no limit. Beacon counts CPU time on Linux and macOS
  only. ([#530](https://github.com/maris-development/beacon/pull/530))
- **An output row limit for each query.** `ALTER ROLE r SET query_output_row_limit = 1000000`
  makes a query fail when it outputs more rows. It does not return part of the result. The rules
  are the same as for the CPU limit.
  ([#532](https://github.com/maris-development/beacon/pull/532))
- **`SELECT *` on Atlas and BBF tables with declared columns.** An external table that declares
  its columns now accepts `SELECT *`. A table that infers its columns still refuses it, and
  `count(*)` still fails. ([#549](https://github.com/maris-development/beacon/pull/549))
- **Table and column comments.** `COMMENT ON TABLE t IS '...'` and `COMMENT ON COLUMN t.c IS '...'`
  store a free-text comment. `IS NULL` deletes it. Beacon puts the comment into the Arrow schema
  under the metadata key `comment`, so `/api/table-schema` and Flight SQL show it.
  `beacon.system.comments` lists every comment. `GET`, `PUT` and `DELETE
  /api/admin/table-comments/{table}` manage the comments of one table. A comment follows `ALTER
  TABLE ... RENAME COLUMN` and `DROP COLUMN`, and `DROP TABLE` deletes it.

### Changed

- **Breaking: `geo.lon` and `geo.lat` of a GeoTIFF are pixel centers.** For a PixelIsArea file,
  the default raster type, `read_tiff` gave the top-left corner of each pixel. For a PixelIsPoint
  file it gave the center. The reader now reads `GTRasterTypeGeoKey` and gives the center for both
  types, the same as CF and `read_netcdf`. The values of a PixelIsArea file move by half a pixel,
  to the south-east for a north-up image. Queries on existing TIFF tables return the new values,
  and a filter on these columns can select other pixels. Data that you copied from a TIFF before
  this change keeps the corner values.
  ([#525](https://github.com/maris-development/beacon/issues/525))
- **A read of a table checks only the table grant.** A read of a named table or a view no longer
  applies the path rules of a role to the files of the table. A path deny no longer stops a
  `SELECT` on a granted table. Path rules still apply to the `read_*` functions, the `*_schema`
  functions, `list_datasets` and the file sources of a JSON query.
  ([#547](https://github.com/maris-development/beacon/pull/547))
- **`CREATE EXTERNAL TABLE` reports schema errors.** A schema that Beacon cannot read, or two
  types that do not merge, now make the statement fail with the cause. Before, the table got no
  columns. At startup, Beacon skips a stored table with such an error and logs it. `REFRESH`
  returns the error and keeps the last good schema. A location with no file still gives a table
  with no columns. ([#555](https://github.com/maris-development/beacon/pull/555))

### Removed

- **Breaking: table extensions are removed.** `SET EXTENSION`, `DROP EXTENSION`, `SHOW EXTENSIONS`,
  every extension, and `PUT` and `DELETE /api/admin/table-extensions/{table}` no longer exist. `GET /api/table-extensions` stays for older clients. It is deprecated and returns
  `{}` for each table. Beacon ignores existing `extensions.json` files.
  Use `COMMENT ON` for descriptions, and a view for a preset:
  `CREATE VIEW obs_shallow AS SELECT * FROM obs WHERE depth <= 10`.

### Fixed

- **`read_tiff` reads sparse GeoTIFFs.** GDAL writes a block with no data as offset 0 and byte
  count 0 (`SPARSE_OK=TRUE`). Beacon asked the object store for that empty range, and the query
  failed. Beacon now reads no bytes for a sparse tile or strip, and its pixels get the nodata value
  (or 0). ([#523](https://github.com/maris-development/beacon/issues/523))
- **The GeoTIFF reader is more stable.** A stripped file reads its strips on demand, and not the
  full file on each open. Stripped files now decode the horizontal and the floating point
  predictor, and big-endian samples. A planar band reads only its own blocks. A nodata value that
  the band type cannot hold is ignored, and not cast to a wrong value. A malformed IFD gives a
  query error, and not a panic. Overview and mask IFDs are skipped.
- **`read_tiff` reads PackBits files.** PackBits is the run-length compression of baseline TIFF.
  A file with a compression that Beacon cannot decode, or a broken file, now gives an error that
  names the file. Before, a glob failed without a clue which file was the cause.
- **`IS NOT NULL` on an n-dimensional column keeps every dataset with data.** File pruning used
  the row count of the first column for all columns, and dropped datasets that hold matches. A
  count with the filter now agrees with a count without it.
  ([#548](https://github.com/maris-development/beacon/pull/548))
- **Federated SQL-database tables apply every `WHERE` filter.** A Postgres, MySQL or ODBC table
  could lose a pushed filter and return wrong rows with no error.
  ([#541](https://github.com/maris-development/beacon/pull/541))
- **Remote Beacon tables return correct results.** The executor applies pushed filters, a bare
  `SELECT *` is federated, `COPY`, `INSERT` and `CREATE TABLE AS` stay local, an aliased subquery
  keeps its alias, and a query with no columns returns the correct row count.
  ([#538](https://github.com/maris-development/beacon/pull/538))
- **`DROP TABLE` clears the Lance caches.** A new table with the name of a dropped indexed table
  failed `COMPACT`. `INSERT`, `UPDATE` and `DELETE` on a dropped table now fail.
  ([#527](https://github.com/maris-development/beacon/pull/527))
- **The Flight SQL handshake accepts ADBC credentials.** ADBC and other Go clients send `Basic`
  credentials as base64 without padding, and Beacon refused two of three credential lengths.
  The HTTP API also accepts base64 without padding.
  ([#556](https://github.com/maris-development/beacon/issues/556))

## [2.0.0] — 2026-09-29

Beacon 2.0.0 is the first stable release of the 2.0 line. NetCDF, HDF5, Zarr, Atlas, BBF and
GeoTIFF read through an n-dimensional pipeline, so a filter and a projection run before the
broadcast. One `beacon.db` file holds the catalog, the managed tables and the users. File
statistics prune files at scan time. New readers read Iceberg and Icechunk, and pure-Rust readers
read netCDF and HDF5. SQL gets 123 spatial functions with PostGIS names, `CREATE SECRET` and
`ATTACH`.

This section covers 2.0.0-rc.2 up to 2.0.0. The 2.0.0-rc.1 section below covers the first
pre-release.

### Added

- **Atlas is readable again, on the single-file format.** Atlas replaced the directory of
  per-array files with one write-once container, `data.atlas`: one segment per variable, holding
  that array for every dataset, and a footer that names them all. Beacon's reader was written
  against the old layout and had been excluded from the build, so `STORED AS ATLAS` and
  `read_atlas` failed. It is rebuilt on the new format — container version 8, which Atlas 0.17
  writes — and registered again. A `LOCATION` now names the container rather than a marker beside
  it: `LOCATION 'obs/data.atlas'`, or a glob such as `'obs/**/data.atlas'`. A collection written
  before 0.17 is not read at all — rewrite it with `atlas create`. Three behaviour changes come
  with the rebuild. A dataset-level attribute is a column under a leading dot, `".platform"`,
  matching NetCDF and Zarr instead of the bare key. A scan reads through the shared nd pipeline,
  so one dataset is one unit of work: every partition of a query helps drain every collection,
  and a dataset is read once. And a column two datasets type in two families now refuses the
  merge by name rather than silently becoming text; `BEACON_TYPE_WIDENING_ON_CONFLICT=keep_first`
  settles it the other way. Atlas collections are also crawlable now, because a collection is
  one file whose extension is its format.

- **A predicate over an Atlas collection skips whole datasets.** Atlas records the minimum, the
  maximum and the null count of every array, so a collection can be judged before it is read.
  The first scan of a collection pivots those statistics into one index — one row per dataset,
  one typed Arrow column per column the predicate names — and evaluates the predicate over all of
  them in a single vectorised pass. Because a variable lives in one segment, gathering a column's
  statistics is one request whatever the dataset count, so a collection of a million datasets
  costs one request per column and one pass rather than a million decisions; a dataset ruled out
  is never opened. A dataset-level attribute is exact, so `WHERE ".platform" = 'p3'` prunes on it
  too, and at the same cost. Pruning only
  ever removes datasets that hold no matching row: every path falls back to reading everything,
  and the filter above the scan still decides each row. `EXPLAIN ANALYZE` reports it as
  `atlas_datasets_pruned` and `atlas_datasets_scanned`, with the time spent as `atlas_open_time`
  and `atlas_prune_time`.

- **The server root is a home page instead of a jump to Swagger.** `http://localhost:5001/` sent
  every visitor straight to the Swagger UI, which hid the admin panel, the API reference and the
  documentation from anyone who did not know their paths. The root now answers with a small page
  that links to all of them, plus the OpenAPI document and the health endpoint, and names the
  running version. The documentation link is pinned to that version, so a server two releases old
  no longer sends its operator to the newest manual. The admin card appears only when the admin UI
  is mounted. Every link carries the configured
  `BEACON_BASE_PATH`, and that root now answers in both forms: `/prefix/` redirects to `/prefix`,
  where it used to be a `404`. The page carries the colors, the type and the card layout of the
  documentation site, and it loads nothing from the network, so it also renders on a server with
  no route out. Swagger keeps its own path, so a bookmark to `/swagger` is unaffected.
- **`BEACON_TYPE_WIDENING_STRATEGY=numpy` merges schemas as numpy promotes types.** The schema
  merge widens a column inside one family: a wider integer, a finer timestamp, a longer string. It
  refuses every other pair, and it reads every integer beside a `Float32` as `Float64`, because a
  lattice holds no other answer that is free of the listing order. A collection written by numpy or
  xarray expects the rules of `numpy.result_type` instead. The new strategy applies them: a boolean
  joins the numbers (`bool` + `int8` is `int8`), `Float16` joins the floats, a narrow integer beside
  a `Float32` stays a `Float32`, a number or a boolean beside a string reads as text, and a date
  beside a timestamp is a timestamp at the finer unit. numpy resolves a set of types at once, and
  the answer differs from a chain of pairs: `int8` + `uint8` is `int16` and `int16` + `float16` is
  `float32`, yet `result_type(int8, uint8, float16)` is `float16`. The strategy therefore gathers
  the types of each column across every file and resolves the set once, so the listing order does
  not change the result. The cost is one pass over every schema, as `keep_first` pays. Four numpy
  rules stay behind, because Arrow has no cast for them: an integer beside a `timedelta64`, a
  `timedelta64` beside a `datetime64`, and a number or a text string beside a byte string are
  conflicts, and a time of day keeps the default chain. One limit is the CSV reader's: a text file
  holds no types, so it parses each column as the merged type. A number beside a string reads as
  the text of the file, and a boolean literal beside a number fails at read time, where every typed
  format casts `true` to `1`. `BEACON_TYPE_WIDENING_ON_CONFLICT` applies under either strategy.
  `default` keeps the merge every server ran before, and an unknown value logs a warning and reads
  as `default`. The strategy is an `ArrowTypeWideningStrategy` like the default one, so an embedded
  build passes `NumpyArrowTypeWidening` to `RuntimeBuilder::with_type_widening` or
  `OpenOptions::with_type_widening`. See
  [Configuration](docs/docs/2.0.2/server/configuration.md#query-engine) and
  [Troubleshooting](docs/docs/2.0.2/troubleshooting.md#a-column-has-two-types-across-the-files).
- **`BEACON_TYPE_WIDENING_ON_CONFLICT` settles a column that no type holds.** A collection can
  type one column as a number in one file and as a string in another. No type holds both, so the
  schema merge refused the whole table and the table answered no query: `Incompatible types for
  field 'platform': Int32 in 'argo/2019.nc' vs Utf8 in 'argo/2020.nc'`. That stays the default,
  under the name `fail`. `BEACON_TYPE_WIDENING_ON_CONFLICT=keep_first` keeps the type of the first
  file instead. The table reports that type, every other file casts to it, and a value the type
  cannot hold reads as null. The merge marks such a column in the merged schema, so the scan reads
  the decision and no scan needs the setting. Two costs follow, and both apply to `keep_first`
  alone. The merge reads the listing order, so it drops no repeat schema and starts no thread.
  The first type is the first in that order, so a store that lists in two orders reports two types.
  `fail` keeps the order-independent merge it always ran. A numeric pair, such as `Int32` beside
  `Float64`, widens as before under either setting. An unknown value logs a warning and
  reads as `fail`, because a server that cannot start over a typo is worse than one that names the
  column. An embedded build sets the same rule with `RuntimeBuilder::with_type_conflict`. See
  [Configuration](docs/docs/2.0.2/server/configuration.md#query-engine) and
  [Troubleshooting](docs/docs/2.0.2/troubleshooting.md#a-column-has-two-types-across-the-files).
- **A gateway can sign you in to the admin UI.** A deployment that puts nginx or oauth2-proxy in
  front of Beacon holds the super-user credentials in the gateway, and the operator had to type
  them a second time in the login screen. The UI now calls `GET /admin/api/admin/check` with no
  credentials on first load. Beacon answers `401` to a request that carries none, so a `200` proves
  a gateway adds them. The UI then starts a **proxy session**: it stores no credentials in the
  browser, it sends no `Authorization` header of its own, and the user menu reads `Proxy session`.
  The check fails safe: `401`, `403` or a network error gives the login screen. **Sign out** stops
  the detection for that browser tab, and a new tab starts a proxy session again. An injected
  header makes every caller behind the gateway a super-user, so put your own authentication in
  front of it. See
  [the admin web UI](docs/docs/2.0.2/connect/web-admin-ui.md#a-gateway-can-sign-you-in).
- **`COMPACT TABLE` reclaims what a managed table's writes leave behind.** A Lance table never
  shrinks on its own: every `INSERT` commits its own fragments, a `DELETE` writes a deletion file
  and keeps the rows, an `UPDATE` rewrites fragments, and each superseded version still holds its
  files. A table filled by a long series of small inserts therefore carries far more fragments than
  its row count justifies — and a fragment is a scan partition, so that is planning cost as well as
  disk. `COMPACT TABLE measurements` merges those fragments into target-sized ones, materializes
  the deletions, drops the versions that are old enough to go, and returns one report row:
  `fragments_removed`, `fragments_added`, `files_removed`, `files_added`, `versions_removed` and
  `bytes_removed`. The table's indexes survive — Lance remaps them onto the rewritten fragments as
  part of the same commit — which is what separates this from rebuilding a table by hand with
  `CREATE TABLE … AS SELECT`. Two options tune it, as
  `WITH ('target_rows_per_fragment' '500000', 'cleanup_older_than' '2h')`: the first sets the
  fragment size to aim for (default 1Mi rows) and thereby which fragments count as too small, the
  second the age below which a superseded version is kept. That second one defaults to `7d` and is
  a safety window, not a tuning knob: a running query reads the version it opened at planning time,
  so a cleanup that deletes those files underneath it breaks the query. `'0s'` reclaims the space
  immediately and is the right setting on a quiet instance; `'never'` compacts and cleans up
  nothing. Lance-backed tables only, and super-user only like the rest of managed-table DDL.
- **`pip install beacondb` works again.** The release workflow of the `beacondb` wheel is back,
  together with the `beacondb` entry in the version scripts. A `v*` tag publishes the wheels and
  the sdist to PyPI. A `beacondb-v*` tag publishes the wheel alone, on its own version line. The
  wheels cover manylinux x86_64 and aarch64, macOS arm64, and Windows x64. Each wheel carries its
  own netCDF, HDF5, OpenSSL and PROJ, so a machine needs none of them installed. PROJ is the
  addition: `ST_Transform` links it, and no runner holds a recent enough copy, so the build
  compiles it from source. That build keeps the CRS database of PROJ inside the compiled library,
  so the wheel stays self-contained and reads no `PROJ_DATA`. Start the workflow by hand with
  `dry_run` to build and test every wheel before a tag exists. The wheel is **AGPL-3.0**, like the
  engine it holds.
- **`PARTITIONED BY` works for netCDF, HDF5 and GeoTIFF tables.** `CREATE EXTERNAL TABLE
  observations STORED AS NC LOCATION 'obs/' PARTITIONED BY (year, month)` used to fail with a
  `NotImplemented` error naming the format and the columns; it now plans and runs, and a filter on
  a partition column still prunes whole directories out of the listing. A partition value is in the
  *path* of a file rather than inside it, and DataFusion's `FileStream` appends it per plan entry —
  which it can do only because an entry is a file. These three formats read a whole collection
  behind one entry, so each file's values now travel on the queue with that file, and the reader
  appends them itself: as one value on no axis, which broadcasts over whatever grid the file's own
  columns define, so nothing is built per row. A query for nothing but the partition column
  (`SELECT year, count(*) … GROUP BY year`) states the value over the rows of the read instead,
  because there is no other column to define a grid. `ZARR` still refuses the clause: a Zarr table
  holds groups inside one store, not files in directories, so a path holds no value to read.
- **The admin UI shows the disk space of the datasets store.** An operator sees the total space,
  the used space, the free space and the used percent on the Server page and on the Datasets page,
  and no longer opens a shell to read them. The bar turns amber at 70% and red at 85%. The values
  come from `GET /api/admin/datasets/storage`, which reads the disk that holds the datasets
  directory through `sysinfo`; `client.admin.datasetStorage()` calls it from the TypeScript SDK. An
  S3 bucket has no disk limit, so it answers with the bucket name, the total size of the objects
  and the object count, and reads `n/a` for the total space, the free space and the used percent.
  That answer needs a full bucket listing, so poll the endpoint at a low rate.
- **122 spatial functions with PostGIS names.** `ST_Distance`, `ST_Intersects`, `ST_Buffer`,
  `ST_Centroid`, `ST_Simplify` and the rest now run in SQL — 117 scalar functions, 3 aggregate
  functions (`ST_Extent`, `ST_Collect`, `ST_MemUnion`) and 2 window functions
  (`ST_ClusterKMeans`, `ST_ClusterDBSCAN`). They replace `geodatafusion`, which held a much
  smaller set. A netCDF, Zarr, CSV or Parquet table holds coordinate columns, not geometry, and
  `ST_Point(longitude, latitude)` builds a geometry from those, so the whole set reaches every
  format. A GeoParquet geometry column is a native GeoArrow column, and the functions read it
  directly.
  Each predicate runs a bounding box test before the exact test, and a constant argument gets a
  cached R-tree. This set is now the whole geospatial surface of Beacon: the two Beacon geo UDFs
  that used to sit beside it are gone (see Removed). Some functions differ from PostGIS. Measurement is
  planar, so `ST_Distance` over longitude and latitude returns degrees. The coordinate reference
  system belongs to the column, not to the row. The `&&` operator is the
  `ST_BBoxIntersects` function, and the one-argument `ST_Union` is `ST_MemUnion`. `SHOW FUNCTIONS`
  lists only the functions that take numbers or text, such as `ST_Point` and `ST_GeomFromText`: it
  reads `information_schema.parameters`, and a function that accepts any argument type states no
  argument types and so gets no row there
  ([datafusion-spatial#1](https://github.com/robinskil/datafusion-spatial/issues/1)). Every
  function runs, listed or not. See
  [the function reference](docs/docs/2.0.2/sql/function-reference.md#geospatial-functions),
  which is the full list.
- **`ST_Transform` reprojects a geometry**, and a standard build ships it. That makes 123 spatial
  functions. It links [PROJ](https://proj.org), so **a build from source now needs PROJ 9.6.2 or
  later and pkg-config**, beside the netCDF and HDF5 it already needs (`apt-get install
  libproj-dev pkg-config`, or `brew install proj pkg-config`). The image installs both, and the
  runtime image carries `proj-data` for the `proj.db` that resolves an EPSG code. Two options
  cover a machine without PROJ: `--features spatial-proj-bundled` builds PROJ from source, and
  `--no-default-features` drops `ST_Transform` and the PROJ dependency with it. The other 122
  functions need no native library either way.
- **Zarr stores supply column ranges for file pruning.** A Zarr store recorded nothing in
  `beacon.system.file_stats`, so every query opened every store. It now reports a range per
  coordinate: an array of rank 0 or rank 1 is read and measured, and an array of rank 2 or higher —
  a data grid — reports unknown, so a scan costs what it always did. An array that states its own
  `actual_range` is bounded from metadata alone, with no chunk read at all. `valid_min` and
  `valid_max` are deliberately **not** used: they state which values are valid, not which values a
  store holds, and a store may hold values outside them. `BEACON_ZARR_ENABLE_STATISTICS=false`
  (or `OPTIONS (enable_statistics 'false')` on one table) turns the whole thing off.
- **Beacon reads Apache Iceberg tables.** `CREATE EXTERNAL TABLE … STORED AS ICEBERG LOCATION
  'iceberg/obs'` registers an existing table, and `read_iceberg('iceberg/obs')` queries one
  ad-hoc; both take an optional `snapshot_id` for time travel. A table is named by its directory,
  with no catalog: Beacon finds the current metadata file from `metadata/version-hint.text`, or
  from the highest-numbered `*.metadata.json`. Every byte is read through the datasets store, so a
  table on S3 reads with no local copy and needs no separate credentials, and the absolute paths
  the metadata records are rebased onto the location you gave — a table written elsewhere and
  mounted here just reads. A registered table re-reads its metadata per query, so a snapshot or a
  column another writer commits shows on the next query without a restart. A `WHERE` clause is
  pushed into the Iceberg scan, which drops data files from the manifests' statistics. Reads only:
  no `INSERT`, `MERGE` or snapshot expiry, and no REST or Glue catalog yet. See
  [Apache Iceberg](docs/docs/2.0.2/formats/iceberg.md).
- **Icechunk repositories read through the Zarr reader.** An Icechunk repository is a Zarr v3 store
  with commits, branches and snapshots. `read_icechunk('sst/repo')` and `CREATE EXTERNAL TABLE …
  STORED AS ICECHUNK` read one version of it: the tip of a branch by default, or a fixed `tag` /
  `snapshot`, so a query reproduces after a later commit. The repository only supplies the storage
  a group is opened over — schema inference, the array handling and the chunk-level predicate
  pushdown are the same code a plain Zarr store already went through. A repository reads in place
  from the datasets store, S3, GCS or Azure, with no local copy. Reads only: no commit, no branch
  creation, no `INSERT`. Virtual chunk references — chunks that stay inside a netCDF or HDF5 file
  outside the repository, as VirtualiZarr produces — are **not** followed, because that read needs
  the credentials of a different store than the one the caller was granted.
- **Every endpoint answers on a second path below `/admin`.** `POST /admin/api/query` runs the same
  handler as `POST /api/query`, and `/admin/api/admin/crawlers` the same as `/api/admin/crawlers`.
  The whole alias sits behind the admin Basic auth gate, the client endpoints included: `/api/info`
  answers any caller, `/admin/api/info` only the super-user. The
  [admin web UI](docs/docs/2.0.2/connect/web-admin-ui.md) now calls the alias, so a deployment
  that puts its own security in front of `/api/*` keeps a working admin panel. `@beacon/client`
  reaches the alias with the new `apiPrefix: ADMIN_API_PREFIX` client option. The alias stays out of
  `/openapi.json`: publishing it would list every operation twice and repeat each operation id. See
  [the REST API reference](docs/docs/2.0.2/api/index.md#admin-path-alias).
- **See the statement that created a table.** `SHOW CREATE TABLE <table>` (and `SHOW CREATE
  VIEW`) returns the `CREATE` statement Beacon stored for the table. The new
  `GET /api/admin/table-definition` returns the same row, and the admin panel shows it in a
  **Definition** tab on the Tables page. Beacon now stores the full statement for external tables
  (with the columns, partitions and `OPTIONS` that DataFusion left out), Delta, Iceberg and
  Icechunk tables, Lance tables from `CREATE TABLE` and CTAS, views and materialized views. Secret
  option values and URL passwords are masked as `'***'` before the statement is stored. A table
  made before this change keeps the text it had, or has none. `SHOW CREATE TABLE` now opens only the
  named table, not every table in every catalog. Remote, PostgreSQL/MySQL and crawler tables still
  have no stored statement.

### Changed

- **`list_datasets` streams, and an S3 listing walks the bucket in parallel.** The listing used to
  run inside the synchronous table-function call. It held a query worker thread for the whole
  walk, during planning, and it built every row before the first one could leave. It is now a
  table with its own plan node, `DatasetsExec`, which emits rows as listing pages arrive. A
  `LIMIT` stops the walk, so `LIMIT 50` over a bucket of millions reads one page. Memory is bounded
  by one batch of rows instead of by the store. A format judges each object as it passes. Zarr
  keeps only its `zarr.json` markers and names the top-level one of each store when the walk
  ends, so a store is still one dataset. The crawler reads the same stream as the table. An S3
  store now asks for 5000 keys per page instead of the server default of 1000, and a recursive
  walk splits into one page chain per sub-directory, three levels down, 16 in flight. A recursive
  listing of a SeaweedFS bucket of 2 853 217 objects took 79.9 s and takes 19.4 s. Both the
  configured S3 datasets store and an ad-hoc `s3://` path get the wrapper. Two things change. The
  rows arrive in no fixed order, because the shards interleave; add `ORDER BY file_name` for a
  sorted result. And a listing error is an error: a timeout part-way through the walk used to end
  the listing quietly and report the rows so far as the whole answer. See
  [`list_datasets`](docs/docs/2.0.2/sql/table-functions-utility.md#list_datasets).

- **An Atlas query must name its columns.** The Atlas reader flattens each dataset on the
  dimensions of the columns the query selects, so `SELECT * FROM read_atlas(...)` and
  `SELECT count(*)` now fail at plan time with a message that says to list the columns, as BBF
  does. Count over a named column instead, and use `read_atlas_schema` to see the columns of a
  collection. A query whose columns sit on more than one grid in a dataset fails at the open;
  pass the `dimensions` argument of `read_atlas` to choose the grid, and an array on another grid
  reads as null. Two more behaviour changes come with the reader's refactor. Every `data.atlas` a
  listing finds is one collection, a nested one too. And a value the merged column type cannot
  hold reads as null instead of failing the scan, the rule every nd format follows in the shared
  adapting opener. The reader also shares one cache of open collections between every table and
  query of a runtime, reads footers in parallel when it infers a schema, releases a collection
  once its datasets are read, and stops through the query's cancellation token, including inside
  the statistics pivot that runs off the async runtime.

- **A BBF query must name its columns.** The BBF reader flattens each n-dimensional column on the
  dimensions of the columns the query selects. A scan of every column flattens on every dimension,
  so `SELECT * FROM read_bbf(...)` and a scan with no projection now fail at plan time with a
  message that says to list the columns. A scan that selects no column, such as
  `SELECT count(*)`, fails the same way: count over a named column instead. Use
  `read_bbf_schema` to see the columns of a file. The BBF source also takes a
  cancellation token: `BBFSource::set_cancellation_token` stops the open and ends every stream of
  that source with one error item, so a consumer never takes a partial result for a complete one.
  Read tasks the reader already started finish in the background. The BBF scan now maps its
  batches through the shared adapting opener, like IPC and CSV: one adapter per file instead of
  one per batch, and an entry that does not flatten is an error instead of rows that vanish.

- **BBF reads through the nd pipeline.** A BBF entry is one dataset with its own dimension
  sizes, and the scan now carries it as one `beacon.nd`-encoded row, the way Atlas, NetCDF and
  Zarr do. `NdSourceExec` decodes it and `NdBroadcastExec` broadcasts it, so a `WHERE` on a
  coordinate column runs before the broadcast and the filtered-out cross-product never exists in
  memory, and an element-wise projection sinks below the broadcast. Two things change with it.
  The `split_streams_slice` option and `BEACON_ENABLE_BBF_SPLIT_STREAMS_SLICE` are gone: the
  broadcast emits one batch per entry, so there is nothing left to slice. A table created with
  the key keeps working, because Beacon ignores a key a format does not read. And a partitioned
  BBF table (`PARTITIONED BY`) is refused at plan time, as for every nd format, because the nd
  pipeline cannot carry a partition column.

- **The scan asks the merge rule which casts read null, and the merged schema carries no mark.**
  `BEACON_TYPE_WIDENING_ON_CONFLICT=keep_first` used to mark a column that two files type in two
  families with `beacon.type_conflict` in the field metadata, and every reader looked for that mark
  to read the file of the other family as null. The mark is gone. The merge rule of the session now
  answers per file column: a file type the rule does not widen into the table type can only have
  reached the scan through `keep_first`, so that cast reads a value the type cannot hold as null,
  and every other cast stays strict. Two things change for `keep_first` alone. A CSV collection
  parses every column as text and casts it afterwards, because a CSV file states no types, so a
  value beyond the sampled rows that the type cannot hold reads as `NULL` where it failed the query
  before. And a table that declares a column narrower than a file, such as an `INT` over an `Int64`
  file, reads an overflow as `NULL` under `keep_first`; `fail` still reports it. A schema saved
  before this change loses nothing, because the scan alone read the mark.

- **A file statistics pass drains the queue, and one pass runs at a time.** A pass used to stop
  after one batch of `BEACON_FILE_STATS_BATCH_FILES` files, 10 000 by default. A fresh archive of
  a million files therefore needed 100 ticks, which is over 24 hours at the default interval of 900
  seconds, and every query before that read the schema of each file again. A pass now takes batch
  after batch until the queue is empty, so the first pass that reaches a store covers it. The batch
  still bounds the memory the pass holds. `BEACON_FILE_STATS_INTERVAL_SECS` is now the gap between
  drains, not the rate at which an archive is covered. Three things start a pass: the timer, the
  startup collection and `ANALYZE FILES`. Nothing claims a file when it leaves the queue, so two
  passes at once read the same files and pay for each read twice. A pass therefore holds a lock for
  its length. A timer tick that lands on a running pass is skipped, because the running pass drains
  exactly the same queue. The startup collection waits instead, since it runs once. `ANALYZE FILES`
  reports an error and names the query that shows the progress of the running pass, because a pass
  over a large archive runs for minutes. The timer also starts its interval again when a pass ends,
  so a pass that outruns the interval no longer fires every missed tick back to back, each
  re-listing the store for a queue the pass just emptied. See
  [File statistics](docs/docs/2.0.2/internals/file-statistics.md).
- **The GeoJSON filter of the JSON query plans `ST_Within`.** A request carries
  `longitude_column`, `latitude_column` and `geometry`. It used to build
  `st_within_point(st_geojson_as_wkt('<geojson>'), lon, lat)`. That path turned the geometry into
  WKT text, then parsed the text back. It now builds
  `ST_Within(ST_Point(lon, lat), ST_GeomFromGeoJSON('<geojson>'))`. The JSON path and the SQL path
  now state one test under one name. **The request format does not change**, and neither do the
  rows a request returns. The two functions the old expression called are removed with it; see
  Removed. Neither expression prunes GeoParquet row groups; that needs a bare geometry column.
- **File statistics are on by default.** `BEACON_FILE_STATS_ENABLE` now defaults to `true`. The
  reason for the old default is gone. netcdf-c reported no range, and the pure-Rust readers for
  netCDF and HDF5 are the default now, so a pass records a real range. The same store holds the
  schema cache. A server without that store reads the schema of each file again on each cold query,
  which was 83% of one netCDF query over 100000 files. The timer still runs its first pass one
  interval after boot. `ANALYZE FILES` fills the store at a time you choose. Set
  `BEACON_FILE_STATS_ENABLE=false` for an archive of formats that supply no range: ODV, CSV and
  TIFF record zero columns.
  `BEACON_FILE_STATS_ON_STARTUP` stays `false`. A pass at startup holds the database file while it
  reads a batch. A caller that drops a runtime and opens the same file again then gets a lock
  error. Set the flag to true after a shutdown waits for the pass.
- **An embedded database configures file statistics**, through `OpenOptions::file_stats`. It
  configures crawlers the same way. The subsystem needs a database file and a datasets store, so an
  in-memory database and a dynamic-mode database leave it off, whatever the option says.
- **The documented defaults for the pure-Rust netCDF and HDF5 readers match the code.**
  `BEACON_NETCDF_USE_RUST_READER` and `BEACON_HDF5_USE_RUST_READER` default to `true`; the pages
  and doc comments still described them as off.
- **One entry point merges every schema, and it merges in parallel.** Each format merged the
  schemas of the files behind a URL itself. The table above merged the URLs with the rule of the
  session. The applied rule therefore depended on the spelling of a `read_*`. Each format and the
  table now read the same `ArrowTypeWidening` from the session and merge with it, so
  `RuntimeBuilder::with_type_widening` sets the rule for the whole process. Because the rule is a
  lattice join, the entry point drops a schema it has seen and gives each contiguous chunk to a
  thread. A collection of 100000 files from one instrument holds few distinct schemas, so the merge
  reads few schemas. Column order still follows the listing, because `SELECT *` shows it.
- **The pure-Rust reader is the default of the library too.** `NetcdfConfig::default()` and
  `Hdf5Config::default()` select it, so an embedded caller and a `RuntimeBuilder` read a `.nc`,
  `.h5` or `.hdf5` file the way the server does. The variables keep their names:
  `BEACON_NETCDF_USE_RUST_READER=false`, `BEACON_HDF5_USE_RUST_READER=false` and
  `OPTIONS ('use_rust_reader' 'false')` still select netCDF-C, and every write still uses it.
- **An HDF5 table on netCDF-C read through the Rust reader.** The HDF5 format has no netCDF-C
  reader of its own: it hands the file to the netCDF format, which picks its own reader. That
  reader is the Rust one by default, so `BEACON_HDF5_USE_RUST_READER=false` reached it anyway
  unless netCDF was also set to `false`. The HDF5 fallback now names netCDF-C on the format it
  delegates to, so each variable decides its own format.
- **The admin UI renders a result from the Arrow columns.** The query workbench reads each record
  batch as it arrives and shows it. It no longer builds a JS object for each row first, which cost
  one object per row and one property per column — on a beacon table that carries 100K+ columns,
  the decode was the wait, not the query. The grid now reads one value as `column.get(row)`, and
  the preview and dataset pages take the same path. Duplicate column names survive, because the
  columns come from the Arrow schema and not from the keys of a decoded row. The SDK types state
  the columnar access the UI uses: `ArrowTable` and `ArrowRecordBatch` declare `schema` and
  `getChildAt`, with the new `ArrowVector`, `ArrowField` and `ArrowSchema`.
- **Minimum supported Rust is 1.94**, up from 1.91. `iceberg` and `iceberg-datafusion` 0.10 — the
  only release line built against the DataFusion 53 and Arrow 58 this workspace unifies on —
  declare `rust-version = "1.94"`, so the workspace floor follows. Beacon's own code uses no
  feature newer than 1.91. CI builds the floor leg at 1.94.
- **One product, one name.** "Beacon Data Lake" and "BeaconDB" are gone as marketed products.
  There is one thing, and it is called **Beacon**. Where the running process needs a name, the
  docs say "the Beacon server" in lowercase. The tagline is now "a query engine for scientific
  data"; "data lake" and "data lakehouse" are dropped everywhere, because Beacon reads files in
  place and does not own the storage those terms promise.
- **Crates and directories follow the name.** `beacon-datalake/` is now `beacon-server/`, with
  the crates `beacon-datalake` → `beacon-server` and `beacon-datalake-config` →
  `beacon-server-config`. The binary is `beacon-server`. Internally the `DataLake` type is now
  `Server` and its module is `crate::server`.
- **`beacon-datalake-clients/` is now `beacon-clients/`.** The `beacon-datalake-cli` package keeps
  its name, its module and its console script — only the directory above it moved.
- **`BEACON_S3_DATA_LAKE` is now `BEACON_S3_DATASETS`.** The old name still works and still turns
  the S3 datasets store on; it is deprecated and will be removed one major version after 2.0.
- **Licensing is stated in one place.** The root `LICENSE` (AGPL-3.0) covers the Rust workspace;
  the `beacon-server` crates and `beacon-db-py` restate it in their manifests because they are
  published. The clients under `beacon-clients/` remain Apache-2.0, with their own `LICENSE`.
- **Secrets are documented as an `ATTACH` mechanism only.** A server reads one datasets store,
  local or a single bucket, chosen at startup from configuration. `CREATE SECRET` covers reaching
  another Beacon server.

### Removed

- **`st_within_point` and `st_geojson_as_wkt`.** These were the two geospatial functions Beacon
  carried of its own, beside the 123 PostGIS-named ones. Both are gone, and a query that calls
  either now fails with an unknown-function error. The PostGIS set states the same tests:
  `st_within_point('<wkt>', lon, lat)` becomes
  `ST_Within(ST_Point(lon, lat), ST_GeomFromText('<wkt>'))`, and `st_geojson_as_wkt('<geojson>')`
  becomes `ST_GeomFromGeoJSON('<geojson>')`, which returns a geometry rather than text and so
  needs no second parse. One spatial vocabulary is easier to explain than two.

  This costs speed. `st_within_point` held a bounding rectangle prefilter and an LRU cache over
  the coordinate pair, and it read two ordinate columns with no geometry column in between. A
  bench measured it at 1.6 to 2.5 times the speed of the `ST_Within` expression over a whole
  query, widest on a table that repeats its coordinates — which one station reporting at many
  depths produces. The `within_point` bench that measured this is removed with the functions.
  `geo`, `geojson`, `wkt`, `ordered-float` and `anyhow` leave `beacon-functions` with them.
- **The netCDF and HDF5 reader caches, with `BEACON_NETCDF_USE_READER_CACHE`,
  `BEACON_NETCDF_READER_CACHE_SIZE`, `BEACON_HDF5_USE_READER_CACHE`, `BEACON_HDF5_READER_CACHE_SIZE`
  and the `use_reader_cache` table option.** Both formats held opened datasets in a `moka` cache
  keyed by path, modification time and reader. The schema cache
  (`BEACON_FILE_STATS_SCHEMA_CACHE`) answers the repeated inference that cost the most, so what
  remained was the second open a file takes inside one query — in exchange for two caches, four
  variables and a cache key threaded through every format, source and opener. One open now reads one
  file, and the read path is a single line from the format to the reader. Setting a removed variable
  is ignored, not an error.

  Measured on 100000 netCDF files: a query that reads a few files costs the same, an analyzed
  archive scans 11% slower, and an archive with no statistics store scans 17% slower.
  `ANALYZE FILES` is 6% faster, because a pass paid to fill a cache it never read from. The cache
  size the tuning page recommended, 16384, was slower than the default 128 on every measurement.

### Fixed

- **Beacon starts on a host with one vCPU.** Since rc5 the server never reached `listening on` on
  a single-vCPU host. It created the Lance system tables and then every thread slept, while the
  container stayed `Up`. Beacon handed Lance the CPU count as its I/O parallelism, and Lance uses
  that number as the capacity of its I/O queue. A capacity of 1 blocked the queue on the first
  table write. Beacon now passes the Lance local default of 8, on every host. `LANCE_IO_THREADS`
  still overrides it. See [#508](https://github.com/maris-development/beacon/issues/508).
- **The default table takes the name you configured.** At startup Beacon registers an empty
  stand-in table, so a JSON query without a `from` field reports no missing table. The stand-in
  ignored `BEACON_DEFAULT_TABLE` and always took the literal name `default`. A server started with
  `BEACON_DEFAULT_TABLE=observations` therefore held a table called `default`, left `observations`
  missing, and answered a `from`-less query with a missing-table error. Startup now registers the
  stand-in under the configured name. The rest of the rule is unchanged and now under test: Beacon
  fills that name only when the name is free, so your own table under it survives a restart, and a
  `CREATE` on a name a table holds still fails. That last error now names the stand-in and tells
  you to run `DROP TABLE` first, because a table nobody made is a confusing thing to collide with.
  See [Configuration](docs/docs/2.0.2/server/configuration.md#the-default-table).
- **`CREATE EXTERNAL TABLE` and `CREATE VIEW` no longer discard the table under the name.** Both
  registered straight over whatever held the name. `CREATE EXTERNAL TABLE obs STORED AS CSV
  LOCATION 'other/'` therefore repointed an existing `obs` with no warning, and a second
  `CREATE VIEW v` swapped the view a report depended on. Only `CREATE TABLE` and
  `CREATE MATERIALIZED VIEW` checked first, so the same typo either failed or destroyed a table
  depending on which statement carried it. The admin API said as much and did not do it: the
  `if_not_exists` field of `POST /api/admin/external-tables` is documented as skipping "instead of
  erroring", and nothing ever errored. Both statements now refuse a name that a table or a view
  holds, as `CREATE TABLE` does. The two modifiers the SQL reference already documented now do the
  work: `CREATE EXTERNAL TABLE IF NOT EXISTS` keeps the existing table and reports success, which
  is what that field always promised, and `CREATE OR REPLACE EXTERNAL TABLE` overwrites it.
  `CREATE OR REPLACE VIEW` swaps a view. Neither guard reaches the paths that replace a provider on
  purpose: a materialized-view `REFRESH`, an `ALTER TABLE`, and a crawler that re-registers a table
  it owns all register directly and are unchanged. A script that relied on a bare re-`CREATE` to
  repoint a table needs `OR REPLACE` added, or a `DROP TABLE` in front of it.
- **A long query no longer makes the API unreachable.** The HTTP API, Flight SQL and every query
  shared one Tokio runtime of `BEACON_WORKER_THREADS` threads. A scan holds a thread until a
  partition yields, and one query starts as many partitions as the machine has cores, so a long
  query took every thread and a login, a health check or the admin UI waited for it to finish.
  Queries now run on a runtime of their own. The API runs on a second runtime, sized by the new
  `BEACON_API_THREADS` (default `4`), so it always has a thread to answer with. The result stream
  crosses between the two over a bounded channel: a slow client holds at most a few batches ahead
  of what it has read, and a client that disconnects cancels its query at once. A panic inside a
  query reaches the client as an error instead of a result that ends early.
- **A query could lose the rows of a file that changed after its analysis.** File statistics let a
  `WHERE` drop whole files before the scan opens them, on the column ranges a background pass
  recorded. That pass compares the size, the modification time and the etag of every listed file
  against its record, and a file that changed stops being trusted. The query path made no such
  comparison: it resolved a file by its path alone, so between two passes a rewritten file still
  carried the ranges of the content it no longer held, and a predicate the new content matched
  pruned it away. The answer was short by those rows, with nothing to show for it. A scan already
  holds the metadata of every file it planned to read, so it now checks that metadata against the
  record itself. A file the record no longer describes reads as unanalyzed and is kept, which is
  the fail-open rule the rest of pruning follows. This closes a window of one pass interval
  (`BEACON_FILE_STATS_INTERVAL_SECS`, 900 seconds by default, and longer on a fresh server because
  `BEACON_FILE_STATS_ON_STARTUP` is off), and it covers a store no pass ever lists at all. Zarr and
  Icechunk plan entries that state a path and no metadata, so there the pass stays the only check
  and pruning is unchanged.
- **A spatial filter on a federated table stopped with `Unsupported scalar: Union`.** `SELECT *
  FROM lake.public.lidar WHERE ST_Within(ST_MakePoint(x, y), ST_GeomFromGeoJSON('…'))` failed at
  plan time against a remote-Beacon table and against a SQL-database table. DataFusion evaluates a
  constant call before it optimizes, so `ST_GeomFromGeoJSON` left the plan and a geometry value
  took its place. GeoArrow stores a mixed geometry as an Arrow union, and a point or a box as an
  Arrow struct. The SQL unparser has no syntax for either, so the federated sub-plan never became
  SQL. 61 of the 117 spatial functions return such a value — `ST_GeomFromText`, `ST_GeomFromWKB`,
  `ST_Buffer`, `ST_Union`, `ST_Centroid`, `ST_MakePoint` and `ST_Envelope` among them. The other 56
  return a number, a boolean or a string, and always worked. A bound parameter did not help,
  because DataFusion writes one into a literal before it optimizes. A federated sub-plan now
  rebuilds each geometry constant as `ST_GeomFromText('…')`, wrapped in `ST_SetSRID` where the
  constant carries an SRID, in the step directly before it becomes SQL. Text keeps every coordinate
  digit and the z ordinate, which GeoJSON drops. Nothing else changes: a local query still folds
  the constant once and never rebuilds it, and the plan schema stays as it was. A SQL-database
  table does this for PostgreSQL alone, because PostGIS reads both calls, while MySQL sets an SRID
  with `ST_SRID` and SQL Server over ODBC uses `geometry::STGeomFromText`. One case stays open:
  `ST_AsBinary`, `ST_AsEWKB` and `ST_Dump` fold to plain binary, which carries no GeoArrow mark, so
  a fully constant call to one of them still has no SQL form.
- **A long query in the admin UI failed after a minute.** `@beacon/client` put a 60-second deadline
  on every request, query execution included, and reported the abort as a `TimeoutError`. Analyze
  was the visible victim: `/api/explain-analyze-query` runs the query to completion before it
  answers, so a query slower than a minute never returned a plan. A query has no bounded duration,
  so the query endpoints (`/api/query`, `/api/explain-query`, `/api/explain-analyze-query`) now run
  without a deadline. Stop the work with the Stop button, which cancels it on the server too. The
  60-second default still guards the bounded endpoints — metadata, schemas, admin calls — and a new
  `queryTimeoutMs` client option puts a deadline back on query execution for a caller that wants
  one.
- **Run and Analyze fought over the query editor.** The workbench started an action without
  stopping the one before it, so an Analyze and a Run raced over the same result panel and the
  server ran the query twice. Whichever finished last won: an Analyze that failed after a Run had
  already drawn its rows replaced them with its own error, and the panel stayed on that error
  because only a *new* action clears it. The editor looked stuck. Run, Explain, Analyze and
  Download now cancel whatever is still running and take the panel for themselves, and a superseded
  action writes nothing when it ends. Switching tabs cancels the query filling the panel instead of
  leaving it to land under another tab's SQL. A second Explain or Analyze also clears the old plan,
  so the panel shows progress rather than the previous answer, and the panel header names the
  action that is running.
- **Seven statements lowercased a table name.** Beacon turns identifier normalization off, so the
  catalog holds a table under the exact name the statement writes. `INSERT`, `CREATE TABLE AS
  SELECT`, `ALTER TABLE`, `CREATE INDEX`, `DROP INDEX`, `SHOW INDEXES`, `REFRESH`, the table
  extension statements and the admin `table-config` route rebuilt the reference from a string with
  `TableReference::parse_str`, which lowercases every unquoted part. Each one asked for a name the
  catalog does not hold, so `CREATE TABLE MyManaged` was followed by `No table named 'mymanaged'`.
  `CREATE MATERIALIZED VIEW MyView` was worse: it registered `myview` but persisted `MyView`, so a
  restart renamed the view and broke every query that used the old spelling. A new `table_name`
  module builds the reference and keeps the case, and every path uses it. A new
  [identifiers page](docs/docs/2.0.2/sql/identifiers.md) states the rule and its limits.
- **`OPTIONS` on a NetCDF, HDF5, Zarr or BBF external table had no effect**
  ([#421](https://github.com/maris-development/beacon/issues/421)). DataFusion's SQL planner
  renames an `OPTIONS` key without a `.` to `format.<key>`. Those four factories read the bare key
  alone, so `CREATE EXTERNAL TABLE … OPTIONS ('read_dimensions' 'time,lat,lon')` was dropped
  without a word, and so were `use_rust_reader`, `enable_statistics`, `unify_phony_dimensions`,
  `convention` and `split_streams_slice`. The table read the default of the server instead. A
  factory now reads both spellings, as CSV, Delta, Iceberg, Icechunk and the SQL databases already
  did. A crawler passes the bare key, so a crawler option always worked; only SQL was affected.
- **`CREATE EXTERNAL TABLE` did not document `OPTIONS`**
  ([#421](https://github.com/maris-development/beacon/issues/421)). The syntax block omitted the
  clause, and no page listed the keys of a format, so a reader had to open the Rust source. The
  [create external table page](docs/docs/2.0.2/sql/create-external-table.md#options) now holds the clause, the
  rules that apply to every key, and an index of the keys of each `STORED AS` value. Each format
  page holds a table of its own keys, with a type, a default and a description. The page for a
  format that reads no key says so. Two examples also spelled an option `OPTIONS`, which does not parse: an `OPTIONS` list takes a key and a value, with no `=`.
- **A schema merge depended on the disk answer order**
  ([#377](https://github.com/maris-development/beacon/issues/377)). A table over many files merges
  their schemas into one schema, and a query plans against that schema. Beacon's own "super typing"
  widened a column that two files gave two types, and the result depended on the merge order.
  `Int32` beside `Float32` gave `Float32` in one order and `Float64` in the other. `Date32` beside
  `Float64` gave `Float64` or an error. Five formats read their schemas with `buffer_unordered`,
  which returns them in completion order: Parquet, GeoParquet, CSV, Arrow IPC and BBF. The same
  query over the same files could therefore return different types, or fail, between two runs.
  The rules are now the join of a lattice, so the schema order, the group boundaries and the repeat
  count change no result and no failure. A column widens inside one family only, and the five
  formats read their schemas in listing order, so column order is stable too. The families are the
  numbers, the timestamps (the finer unit, in one time zone), the strings (`Utf8`, `Utf8View`,
  `LargeUtf8`), the binaries (`Binary`, `BinaryView`, `LargeBinary`), the dates (`Date32`,
  `Date64`) and the times (`Time32`, `Time64`). `Null` takes the type of the other file.
  Three results changed. **A number and a string are now an error**, where super typing stringified
  the number. **A `Boolean` and a number are an error**, and so are a `Timestamp` and an integer.
  **An integer beside a `Float32` widens to `Float64`**, where the old table kept `Float32` for a
  narrow integer: a `Float32` holds no `Int32`, and a lattice cannot keep `Int8` and drop `Int32`.
  A time zone follows DataFusion: one file with a zone gives that zone, and two files with two
  zones give `UTC`. DataFusion keeps the zone of the left operand there, and a merge has no left
  operand. A merged column also keeps the field metadata of the first file that states it, and it
  is nullable unless every file holds it and every file requires it.
- **The GeoParquet scan applied only part of a pushed-down projection.** A `FileSource` that
  accepts a projection has to apply the whole of it. This one accepted a projection and then read
  only the column names out of it, which dropped everything else. Geometry is written last,
  so every query over it failed, and so did a plain `WHERE temperature > 0`. Two quieter faults
  came with it: `SELECT x AS y` found no column named `y` in the file and returned a column of
  NULLs, and a `PARTITIONED BY` value was null-filled instead of taken from the path. The scan now
  splits the projection with DataFusion's own `SplitProjection`: the reader selects the file
  columns, and `ProjectionOpener` applies the rest above it. The reader also stops decoding the
  columns it then threw away — it reads only the projected ones.
- **A large GeoParquet file returned every row once per partition.** DataFusion divides a file over
  the repartition threshold into byte ranges, one per partition, and the GeoParquet reader ignored
  the range it was given, so each partition read the whole file. The reader now takes the row groups
  whose first page starts inside its own range, which is the rule the plain Parquet reader uses.
- **A GeoParquet geometry column reached the spatial functions as a plain struct.** Merging the
  file schemas rebuilt every field from its name and type, which dropped the GeoArrow extension
  keys that mark a column as a geometry. `ST_Extent(geometry)` answered `Extension type name
  missing`. A field now keeps its own metadata whenever every file states the same metadata for it.
- **A GeoParquet scan read every row group, and reported no statistics.** A GeoParquet file states
  a bounding box per row group, in its `covering` metadata or in the coordinate columns of a native
  encoding, and Beacon read neither. A filter of `ST_Intersects`, `ST_Within`, `ST_Contains`,
  `ST_BBoxIntersects` or `ST_DWithin` with a constant distance now drops each row group whose box
  lies outside the query box, before it reads a byte. The box test is not the exact test, so the
  predicate still runs over every row the scan keeps. `EXPLAIN ANALYZE` reports
  `geoparquet_row_groups_considered`, `geoparquet_row_groups_pruned` and `geoparquet_files_pruned`.
  `infer_stats` also reads the file metadata now, through the same converter plain Parquet uses, so
  `beacon.system.file_stats` holds a row count and a range per plain column and file pruning drops
  a file before the row group step runs.
- **The admin web UI ignored the server URL prefix.** Behind `BEACON_BASE_PATH=/beacon` the page at
  `/beacon/admin` asked for `/admin/assets/*` and stayed blank. Vite wrote the prefix into every
  asset URL at build time, and one build cannot know a run time setting. The build now emits URLs
  relative to the document, and the page resolves its own root from the current URL before the
  first asset loads. The router basename and the API URL come from that same root, so the UI works
  under any prefix, including one that contains the word `admin`. The server also sends
  `{base_path}/admin` to `{base_path}/admin/`, which keeps the first load free of 404s.
- **File statistics pruned no netCDF or HDF5 file.** The ranges were recorded and then never used.
  Pruning rewrites the file list of a built scan, and it looked for that list on the plan's root
  node. A netCDF or HDF5 scan is not that node: its arrays reach the plan encoded, so the format
  returns a decode and a broadcast above the scan, and the file list sits two nodes down. Pruning
  now descends to it and rebuilds the plan over the shorter list. A `WHERE` clause on a recorded
  column drops the files it rules out, exactly as it already did for Parquet. Requires the Rust
  reader (`BEACON_HDF5_USE_RUST_READER`, `BEACON_NETCDF_USE_RUST_READER`), which is what records
  the ranges in the first place.
- **A pass on netcdf-c never said why it recorded nothing.** A `.nc`, `.h5` or `.hdf5` file read
  through netcdf-c analyzes cleanly and contributes no ranges, which reads exactly like a file that
  has none. Each pass now logs the reason once, and names the variable to set.
- **A netCDF time variable kept its `_FillValue` cells as dates.** Both netCDF readers dropped the
  `_FillValue` of a CF time variable, so a fill cell reached a query as a real timestamp:
  `units = "days since 1970-01-01"` with `_FillValue = -32768` gave `1880-03-15`. Such a value
  passed a filter and joined a group. The readers now decode the fill with the same CF arithmetic
  as the data, and the cell is NULL. Zarr already did this, so the same dataset gave two answers.
- **`read_schema(paths, format)` never existed.** The docs, and one integration test, called a
  generic function that is not registered. The real API is a per-reader counterpart —
  `read_parquet_schema`, `read_netcdf_schema`, and so on, one for every reader including
  GeoParquet, Atlas, Delta and ODV.
- **`SUMMARIZE read_netcdf(...)` does not parse.** `SUMMARIZE` takes a name or a query, so a bare
  table function needs wrapping: `SUMMARIZE (SELECT * FROM read_netcdf(...))`.
- **HDF5 was undocumented.** `read_hdf5` and `STORED AS HDF5` have always worked; they now have a
  format page and a row in the format tables.
- **Dead benchmark link.** `benchmarks/README.md` pointed at a write-up that has never existed in
  this repository.

## [2.0.0-rc.1] — 2026-07-31

The 2.0 line turns Beacon from a server into an engine you can also embed. The same SQL, readers
and catalog now run in three places: in-process from Python, behind the HTTP/Flight SQL server, and
over MCP.

### Added

- **An optional pure-Rust HDF5 reader.** `BEACON_HDF5_USE_RUST_READER=true`, or
  `OPTIONS ('use_rust_reader' 'true')` on one table, reads `.h5`/`.hdf5` without the netCDF-C
  library: no process-global lock, so scans run in parallel, and byte ranges through the object
  store, so a file in S3, GCS or Azure needs no local copy. It also reads two layouts the netCDF
  data model cannot express — a nested group, whose datasets take their path as their column name,
  and a compound dataset, whose members each become a column. Off by default; a server that leaves
  it off behaves exactly as before, and every write still uses the netCDF-C library.
- **BeaconDB — the engine as an embeddable Python package.** `pip install beacondb`, `import
  beacondb`, and the whole engine runs in-process; no server, no HTTP. Results cross into Python
  over the Arrow PyCapsule protocol, so pyarrow/pandas/polars are only needed by the methods that
  return their types. Ships `py.typed` stubs and a `beacondb://` SQLAlchemy dialect.
- **Single-file databases.** A new redb-backed object store lets one `beacon.db` hold everything
  Beacon owns — its catalog and managed data — while still referencing everything else in place.
  Copy the file and the managed lake travels with it.
- **N-dimensional execution.** Zarr and netCDF now flow through the engine as nd-encoded batches
  rather than being flattened on read, with projection and filter pushdown evaluated *before* the
  broadcast so element-wise work and `WHERE` predicates run on the compact representation.
- **`beacon-mcp`** — an MCP server exposing tables to LLM clients over streamable HTTP, including
  an `export_query` tool with guard rails for large results.
- **`@beacon/client`** — a TypeScript client for the data lake's HTTP API.
- **Object-store secrets.** `CREATE SECRET` for S3/GCS/Azure/HTTP credentials, scoped by URL
  prefix, session-only by default. `CREATE PERSISTENT SECRET` encrypts them into the database file
  (XChaCha20-Poly1305) so a copied file carries its own cloud access; it requires a master key,
  because Beacon refuses to write a plaintext credential to disk.
- **Remote catalogs.** `ATTACH` another Beacon over Arrow Flight SQL and query it as
  `name.schema.table`, joining remote tables against local files. The federation optimizer pushes
  the largest federatable sub-plan to the remote, so the heavy scan stays there.
- **Source distributions** for `beacondb`, so `pip install` works on platforms with no wheel.

### Changed

- **`beacon-cli` is now `beacon-datalake-cli`** on PyPI, with the module renamed to
  `beacon_datalake_cli`. The old package name is not updated; install the new one.
- **Minimum supported Rust is 1.91**, declared as `rust-version` in the workspace and enforced by
  Cargo rather than only by a toolchain file.
- **Releases verify rather than rewrite the version.** CI no longer stamps a version into the
  manifests from the tag; the committed manifests are authoritative and a mismatched tag fails the
  release. Bump with `scripts/bump-version.py`, commit, then tag.

### Known issues

- `beacondb` wheels are large — each embeds a full DataFusion/Lance/netCDF engine — and there is no
  minimal, feature-gated build yet.
- A source build links netCDF and HDF5 dynamically, unlike the wheels, so it needs those libraries
  present. Pass `MATURIN_PEP517_ARGS="--features static-netcdf"` for the self-contained variant.
- One handle per database file: the container is held under an exclusive lock, so
  `read_only=True` is a per-connection guarantee, not multi-process concurrency.

[Unreleased]: https://github.com/maris-development/beacon/compare/v2.1.0...HEAD
[2.1.0]: https://github.com/maris-development/beacon/compare/v2.0.2...v2.1.0
[2.0.2]: https://github.com/maris-development/beacon/compare/v2.0.1...v2.0.2
[2.0.1]: https://github.com/maris-development/beacon/compare/v2.0.0...v2.0.1
[2.0.0]: https://github.com/maris-development/beacon/compare/v2.0.0-rc1...v2.0.0
[2.0.0-rc.1]: https://github.com/maris-development/beacon/compare/v1.8.0...v2.0.0-rc1
