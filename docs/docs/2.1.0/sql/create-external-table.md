# CREATE EXTERNAL TABLE

```sql
CREATE EXTERNAL TABLE ocean_profiles
STORED AS PARQUET
LOCATION 'profiles/**/*.parquet'
```

An external table is a SQL table over data that Beacon does not own. The data can be files, a
lakehouse table, a database table or a remote server. After you create the table, you can query it
with `SELECT` and `JOIN`. A `VIEW` can also use it. Beacon reads the data on demand. It does not
copy the data. The table definition survives a restart.

This page is the full reference. The [External Tables](/docs/2.1.0/data-sources/external-tables)
guide shows the frequent tasks. For a table that Beacon owns and writes, see
[`CREATE TABLE`](/docs/2.1.0/sql/managed-tables).

## Syntax

```sql
CREATE [OR REPLACE] EXTERNAL TABLE [IF NOT EXISTS] <table_name> [(<column> <type>, ...)]
STORED AS <type>
LOCATION '<path>' | LOCATION ('<path>', ...)
[PARTITIONED BY (<column>, ...)]
[OPTIONS ('<key>' '<value>', ...)]
```

| Clause | Required | Description |
| --- | --- | --- |
| `<table_name>` | Yes | The name of the table. See [Identifiers and case](/docs/2.1.0/sql/identifiers). |
| `(<column> <type>, ...)` | No | The columns of the table. Without a list, Beacon reads the columns from the files. See [Columns](#columns). |
| `STORED AS` | Yes | The format or the table type. See [Table types](#table-types). |
| `LOCATION` | Yes | Where the data is. See [`LOCATION`](#location). |
| `PARTITIONED BY` | No | The partition columns in the folder names. See [`PARTITIONED BY`](#partitioned-by). |
| `OPTIONS` | No | The keys that tune the table. See [`OPTIONS`](#options). |

::: tip Names keep their case
`<table_name>` means exactly what you write. `MyTable` and `mytable` are two different tables.
:::

## Table types

There are two groups of table types. The group decides which clauses and which keys a table
accepts.

**A file table** reads a set of files. Beacon lists the files at `LOCATION`, and each file has the
format of `STORED AS`. A file table accepts a list of locations, a column list, `PARTITIONED BY` and
the [keys of each table](#keys-of-each-table).

| `STORED AS` | Files | Format page |
| ----------- | ----- | ----------- |
| `PARQUET` | `.parquet` | [Parquet](/docs/2.1.0/formats/parquet) |
| `GEOPARQUET` | `.geoparquet` | [GeoParquet](/docs/2.1.0/formats/geoparquet) |
| `NC` | `.nc` | [NetCDF](/docs/2.1.0/formats/netcdf) |
| `HDF5`, `H5` | `.h5`, `.hdf5` | [HDF5](/docs/2.1.0/formats/hdf5) |
| `ZARR` | Zarr v3 entry files (`zarr.json`) | [Zarr](/docs/2.1.0/formats/zarr) |
| `CSV` | `.csv`, `.tsv` | [CSV](/docs/2.1.0/formats/csv) |
| `ARROW` | Arrow IPC (`.arrow`, `.feather`) | [Arrow IPC](/docs/2.1.0/formats/arrow) |
| `TIFF` | GeoTIFF and Cloud-Optimized GeoTIFF | [GeoTIFF](/docs/2.1.0/formats/geotiff) |
| A plugin format | The files of the plugin | [Plugins](/docs/2.1.0/sql/plugins) |

**Another table type** reads one table that has its own structure. Beacon does not list files for
it. It accepts one location and its own keys only. The keys of each table have no effect on it.

| `STORED AS` | `LOCATION` | Reference |
| ----------- | ---------- | --------- |
| `DELTA` | A Delta table directory, with `_delta_log/` | [Delta Lake](/docs/2.1.0/formats/delta-lake) |
| `ICEBERG` | An Iceberg table directory, with `metadata/` | [Apache Iceberg](/docs/2.1.0/formats/iceberg) |
| `ICECHUNK` | An Icechunk repository directory | [Icechunk](/docs/2.1.0/formats/icechunk) |
| `POSTGRES`, `MYSQL` | The table name in the database | [SQL Databases](/docs/2.1.0/data-sources/sql-databases) |
| `REMOTE` | `beacon://<host>:<port>/<table>` | [Remote Tables](/docs/2.1.0/data-sources/remote-tables) |
| `ERDDAP` | The URL of a tabledap dataset | [ERDDAP](/docs/2.1.0/data-sources/erddap) (beta) |
| A plugin table type | Set by the plugin | [Plugins](/docs/2.1.0/sql/plugins) |

`DELTA` supports time travel and `INSERT INTO`. `ICEBERG` supports time travel and reads each new
snapshot. Beacon does not write it. `ICECHUNK` reads one branch, tag or snapshot.

## `LOCATION`

Beacon resolves a path with no scheme against the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). This is the directory that you mount at
`/beacon/data/datasets`, or the S3 bucket that you connect.

| Form | Example | Reads |
| --- | --- | --- |
| A file | `'cruises/cruise_001.nc'` | This one file. |
| A glob | `'cruises/**/*.nc'` | Each file that matches the pattern. |
| A list | `('north/*.csv', 'south/b.csv')` | Each file of each path. Beacon reads a file that two paths match one time. |
| An entry file | `'sst/*/zarr.json'` | Each Zarr store. A Zarr table names the `zarr.json` files, not a folder. |
| A table directory | `'delta/ocean_profiles'` | One Delta, Iceberg or Icechunk table. Give no glob and no list. |
| An absolute path | `'/obs/**/*.parquet'` | The same files as `'obs/**/*.parquet'`. A leading `/` names the datasets directory. |
| A store URL | `'s3://other-bucket/obs/**/*.parquet'` | Another bucket. See [Paths and schemes](/docs/2.1.0/data-sources/object-storage#paths-and-schemes). |
| A local URL | `'file:///obs/**/*.parquet'` | The local datasets directory of a server, also with a datasets directory on S3. |

```sql
-- A file
CREATE EXTERNAL TABLE cruise_001 STORED AS NC LOCATION 'cruises/cruise_001.nc'

-- A glob
CREATE EXTERNAL TABLE cruises STORED AS NC LOCATION 'cruises/**/*.nc'

-- A list of paths
CREATE EXTERNAL TABLE obs STORED AS CSV LOCATION ('north/*.csv', 'south/b.csv')
```

A path that ends in `/`, such as `'cruises/'`, also works. It reads each file under the folder.
Use a glob instead: the glob shows the file type that the table reads. In a glob, `*` also
crosses folders. See [Paths and globs](/docs/2.1.0/sql/paths-and-globs).

A store URL needs the credentials of that store. Give them with a scoped
[storage secret](/docs/2.1.0/sql/secrets#storage-secrets). Only a super-user can use a URL
scheme in a read function. See [Object Storage](/docs/2.1.0/data-sources/object-storage).

## Columns

Without a column list, Beacon reads the schema of each file and merges the schemas. Beacon stores
the result with the table. See [Schema inference](#schema-inference).

A column list sets the columns of a file table. Beacon then reads no schema from the files.
`SELECT *` reads only the listed columns:

```sql
CREATE EXTERNAL TABLE sst_times (time TIMESTAMP)
STORED AS NC
LOCATION 'sst/*.nc'
```

[`REFRESH`](#refresh) does not change a column list.

## `IF NOT EXISTS`

Beacon skips the statement if the table name already exists. Beacon returns no error:

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS cruises
STORED AS NC
LOCATION 'cruises/**/*.nc'
```

## `OR REPLACE`

Beacon replaces the definition of the table that has this name:

```sql
CREATE OR REPLACE EXTERNAL TABLE cruises
STORED AS NC
LOCATION 'cruises/**/*.nc'
```

## `PARTITIONED BY`

Your files can use Hive-style folders such as `year=2024/month=01/...`. Declare the partition
columns. Beacon then prunes the folders at query time:

```sql
CREATE EXTERNAL TABLE observations
STORED AS PARQUET
LOCATION 'obs/**/*.parquet'
PARTITIONED BY (year, month)
```

```sql
SELECT * FROM observations WHERE year = 2024 AND month = 6
```

The value comes from the folder name of each file. A partition column is text. A number compares
as a number, so `month = 6` matches the folder `month=06`. A text value must match the folder name:
`month = '06'` matches, but `month = '6'` does not.

`NC`, `HDF5`, `TIFF` and `ZARR` do not support this clause. A query on such a table gives an error.
A Zarr table holds groups inside one store, not files in folders, so a path holds no partition
value.

## `OPTIONS`

`OPTIONS` tunes one table. Beacon stores the keys with the table definition, so a restart keeps
them:

```sql
CREATE EXTERNAL TABLE cruises
STORED AS NC
LOCATION 'cruises/**/*.nc'
OPTIONS (
  'read_dimensions' 'time,latitude,longitude',
  'skip_invalid_files_on_scan' 'true'
)
```

A table reads two groups of keys:

- The [keys of each table](#keys-of-each-table) work on each file table. They set the schema
  inference, the file errors and the file statistics.
- The [keys of each format](#keys-of-each-format) work on one `STORED AS` type. They set how that
  format reads its data.

The rules are the same for each key:

- Quote the key and the value. Write `'true'`, not `true`.
- A key is not case sensitive. Beacon lowercases it.
- A key must appear one time. A repeated key is an error.
- A boolean key accepts `true`, `1`, `yes` and `on`, or `false`, `0`, `no` and `off`. Another value
  is an error.
- A key with a list value takes the members separated by a comma, in one string.
- Beacon ignores a key that the table does not read. It gives no error.

::: warning A misspelled key has no effect
Beacon gives no error for an unknown key, so it also gives no error for a misspelled key. Run
`SHOW CREATE TABLE` to examine the keys that Beacon stored.
:::

Some keys have a server-wide default. The
[File formats](/docs/2.1.0/server/configuration#file-formats) settings hold those defaults. A
table key wins over the default of the server.

### Keys of each table

These keys work on each [file table](#table-types). Other table types ignore them.

| Key | Type | Default | Description |
| --- | --- | ------- | ----------- |
| `skip_invalid_files_on_scan` | Boolean | `false` | Skip a file that a query cannot open or read. See [Skip invalid files](#skip-invalid-files). |
| `skip_invalid_files_on_inference` | Boolean | `false` | Skip a file that schema inference cannot read. See [Skip invalid files](#skip-invalid-files). |
| `type_widening` | `default` or `numpy` | Server setting | The rule that merges a column with two types across the files. See [Schema inference](#schema-inference). |
| `type_widening_on_conflict` | `fail` or `keep_first` | Server setting | What Beacon does with two types that the rule cannot merge. See [Schema inference](#schema-inference). |
| `parallel_schema_inference` | Boolean | `false` | Infer the schemas of the files on parallel tasks. See [Schema inference](#schema-inference). |
| `use_statistics_pruning` | Boolean | `false` | Keep the file statistics of this table, and prune the files of a query on them. See [File statistics](#file-statistics). |
| `statistics_columns` | List of columns | Each column with a range | The columns to keep a range for. A table with more than 1,000 range columns needs this key. |
| `statistics_refresh_interval` | Whole number | `900` | The seconds between two refreshes of the statistics of this table. |

A value that one of these keys cannot read is an error. `'type_widening' 'polars'` is an example.

### Keys of each format

A format key works only on the `STORED AS` types of its group. The format page of each type gives
the details and more examples.

#### Array formats: `NC`, `HDF5`, `ZARR`, `ICECHUNK`

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `read_dimensions` | List of dimensions | The default grid of each file | The dimensions that the table reads. Beacon reads a variable only if the list holds each dimension of that variable. See [Arrays to tables](/docs/2.1.0/arrays-to-tables#the-dimensions-argument). |
| `skip_unbroadcastable` | Boolean | `false` | Skip a file or a group that does not fit `read_dimensions`, with a warning. Without it, the query fails. |
| `enable_statistics` | Boolean | `true` | `NC`, `HDF5` and `ZARR` only. Compute the column ranges of each file. See [File statistics](#file-statistics). |
| `skip_invalid_files` | Boolean | `false` | `NC` only. Skip a file that the NetCDF reader cannot open. See [Skip invalid files](#skip-invalid-files). |
| `unify_phony_dimensions` | Boolean | `true` | `HDF5` only. Give each unnamed axis one name for each length, over the whole file. See [HDF5](/docs/2.1.0/formats/hdf5-reference#options). |
| `convention` | `none` or `optodas` | `none` | `HDF5` only. The vendor layout that the table reads on top of the container. |

#### `CSV`

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `delimiter` | One character | `,` | The field separator. See [CSV](/docs/2.1.0/formats/csv#as-an-external-table). |
| `infer_records` | Whole number | `1000` | The number of rows that Beacon samples for the column types. |

#### Versions: `DELTA`, `ICEBERG`, `ICECHUNK`

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `version` | Whole number | The latest version | `DELTA`. Read this version. See [Delta Lake](/docs/2.1.0/formats/delta-lake-reference#options). |
| `timestamp` | RFC 3339 time | The latest version | `DELTA`. Read the last version at or before this time. `version` wins if you set both. |
| `snapshot_id` | Whole number | The current snapshot | `ICEBERG`. Read this snapshot. See [Apache Iceberg](/docs/2.1.0/formats/iceberg-reference#options). |
| `branch` | Branch name | `main` | `ICECHUNK`. Read the tip of this branch. See [Icechunk](/docs/2.1.0/formats/icechunk-reference#options). |
| `tag` | Tag name | None | `ICECHUNK`. Read this tag. |
| `snapshot` | Snapshot id | None | `ICECHUNK`. Read this snapshot. |
| `virtual_chunk_containers` | List of URL prefixes | None | `ICECHUNK`. Read the virtual chunks below these prefixes. See [Virtual chunk references](/docs/2.1.0/formats/icechunk-reference#virtual-chunk-references). |

An Icechunk table takes one of `branch`, `tag` and `snapshot`.

#### Connections: `POSTGRES`, `MYSQL`, `REMOTE`, `ERDDAP`

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `host`, `port`, `user`, `database` | Text | None | `POSTGRES`, `MYSQL`. The connection to the database. See [SQL Databases](/docs/2.1.0/data-sources/sql-databases#options). |
| `password` | Text | None | `POSTGRES`, `MYSQL`. Beacon encrypts the password, and needs `BEACON_SECRETS_KEY` for this. |
| `sslmode` | Text | None | `POSTGRES`, `MYSQL`. The TLS mode of the connection. |
| `connection_string` | Text | None | `POSTGRES`, `MYSQL`. A full driver connection string, in place of the connection keys. |
| `tls` | Boolean | `false` | `REMOTE`. Connect over `https`. See [Remote Tables](/docs/2.1.0/data-sources/remote-tables#options). |
| `request_timeout_secs` | Whole number | `600` | `ERDDAP`. The timeout of each HTTP request, in seconds. See [ERDDAP](/docs/2.1.0/data-sources/erddap#options). |

#### Other formats

`PARQUET` reads `force_view_types` and `pushdown_filters`. See
[Parquet](/docs/2.1.0/formats/parquet). `GEOPARQUET` reads the same two keys and `enable_page_index`. See
[GeoParquet](/docs/2.1.0/formats/geoparquet#options). `ARROW` and `TIFF` read no format key. Each
of these formats reads the keys of each table.
A plugin format and a plugin table type read the keys that the plugin sets.

The server variables `BEACON_NETCDF_ENABLE_STATISTICS`, `BEACON_HDF5_ENABLE_STATISTICS`,
`BEACON_ZARR_ENABLE_STATISTICS`, `BEACON_HDF5_UNIFY_PHONY_DIMENSIONS` and `BEACON_HDF5_CONVENTION`
set the server defaults of the related keys.

The NetCDF keys of a write, such as `combine_attrs` and `compression.level`, work only in `COPY`.
See [NetCDF output options](/docs/2.1.0/formats/netcdf-reference#netcdf-output-options).

### Skip invalid files

A collection can hold a file that Beacon cannot read. A damaged file is an example. By default, that
file fails each query that reads it:

```
external table 'cruises' (netcdf): cannot read file 'cruises/2019/a.nc': ...
```

The error names the table, the file type and the file. It also tells if the open or the read of the
file failed. Two keys of each table skip such a file:

```sql
CREATE EXTERNAL TABLE cruises
STORED AS NC
LOCATION 'cruises/**/*.nc'
OPTIONS (
  'skip_invalid_files_on_inference' 'true',
  'skip_invalid_files_on_scan' 'true'
)
```

| Key | Applies to | Effect |
| --- | ---------- | ------ |
| `skip_invalid_files_on_inference` | `CREATE EXTERNAL TABLE` and [`REFRESH`](#refresh) | Beacon merges the schemas of the files that it can read. The statement fails only if Beacon can read no file. |
| `skip_invalid_files_on_scan` | Each query on the table | The file ends at its error. The query continues with the next file. |

The two keys do not depend on each other. A table with only `skip_invalid_files_on_inference` still
fails a query that reads the invalid file.

`NC` also has the format key `skip_invalid_files`. The NetCDF reader then skips a file that it cannot
open. `skip_invalid_files_on_scan` works on each format, and also skips a file that fails during the
read. Use `skip_invalid_files_on_scan` for a new table.

Beacon writes a `warn` log line for each file that it skips. The line names the file and the error.
`EXPLAIN ANALYZE` shows the number of files that a query skipped as `skipped_file_errors`.

::: warning A skip removes rows without an error
A query on a table with `skip_invalid_files_on_scan` returns no error for an invalid file. The result
does not hold the rows of that file. A read can fail after the first rows of a file. The result then
keeps those first rows. Examine the server log to find the files that Beacon skipped.
:::

A schema inference always skips an empty file. This needs no key.

### Schema inference

Beacon infers the schema of a table from its files when you create the table. It reads the schema of
each file and merges the schemas in path order. Beacon stores the result with the table definition.
[`REFRESH`](#refresh) infers the schema again. A [column list](#columns) turns inference off.

Two files can give one column two types. `type_widening` sets the rule that merges them:

- `default` widens inside one type family: a wider integer, a finer timestamp, a longer string.
- `numpy` promotes as `numpy.result_type` does. A number beside a string reads as text.

`type_widening_on_conflict` sets what Beacon does with two types that the rule cannot merge:

- `fail` refuses the table. The error names the column, the two types and the two files.
- `keep_first` keeps the type of the first file in path order. Beacon casts each other file to that
  type. A value that the type cannot hold reads as `NULL`.

```sql
CREATE EXTERNAL TABLE cruises
STORED AS NC
LOCATION 'cruises/**/*.nc'
OPTIONS ('type_widening' 'numpy', 'type_widening_on_conflict' 'keep_first')
```

A table without these two keys uses the server variables `BEACON_TYPE_WIDENING_STRATEGY` and
`BEACON_TYPE_WIDENING_ON_CONFLICT`. A change to the variables applies to that table at the next
start of the server. A table with one of the keys uses its own rule, and the variables do not change
it. A missing key then takes `default` or `fail`.
[Configuration](/docs/2.1.0/server/configuration#query-engine) gives the full rule of each
value.

By default, one task infers the schemas of the files. The file reads overlap, but the CPU work uses
one core. `'parallel_schema_inference' 'true'` gives each file its own task, so the CPU work uses
more cores. Set it for a table with many files. The merged schema does not change.

### File statistics

File statistics record the lowest and the highest value of each column in each file. A query then
skips the files that cannot hold a matching row. Three keys of each table control them:

```sql
CREATE EXTERNAL TABLE obs
STORED AS PARQUET
LOCATION 'obs/**/*.parquet'
OPTIONS ('use_statistics_pruning' 'true', 'statistics_columns' 'time,lat,lon')
```

- `use_statistics_pruning` turns the statistics on for this table. Without it, the table keeps no
  statistics.
- `statistics_columns` limits the statistics to some columns.
- `statistics_refresh_interval` sets the seconds between two refreshes.

The format key `enable_statistics` of `NC`, `HDF5` and `ZARR` sets if the format computes a range
for a file. With `'enable_statistics' 'false'`, the table records no range and prunes no file. The
key has an effect only with `use_statistics_pruning`. See
[File statistics](/docs/2.1.0/internals/file-statistics) for the full description.

## `REFRESH`

`REFRESH` lists the files of an external table again. If Beacon inferred the schema of the table, it
infers the schema again. A new column in a new file then shows in the table. Beacon stores the new
schema.

```sql
REFRESH cruises

REFRESH TABLE cruises
```

The two statements do the same refresh. Only the admin can run `REFRESH`.

## `DROP TABLE`

`DROP TABLE` removes a table from the catalog. Beacon does not delete the files. It deletes the file
statistics of the table.

```sql
DROP TABLE cruises

DROP TABLE IF EXISTS cruises
```

## Querying and inspecting

```sql
SHOW TABLES;

DESCRIBE ocean_profiles;

SHOW CREATE TABLE ocean_profiles;
```

`SHOW CREATE TABLE` returns the statement that created the table. Beacon stores the statement
when you create the table. It masks each secret option value, such as a password or an access key,
as `'***'`. The `definition` column is null for a table that has no stored statement. A table that
a crawler creates has no stored statement. Only the admin can run `SHOW CREATE TABLE`.

The HTTP API also lists the tables. See
[List and inspect tables](/docs/2.1.0/data-sources/external-tables#list-and-inspect-tables).
