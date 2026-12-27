# Create External Tables

```sql
CREATE EXTERNAL TABLE ocean_profiles
STORED AS PARQUET
LOCATION 'profiles/**/*.parquet'
```

An external table is a standard SQL table over data that Beacon does not own. After you create it,
you can run `SELECT`, `JOIN` and `DROP` on it, like any other table. Beacon reads the data on demand.
It does not copy the data. Beacon stores the table definition, so the table survives a restart.

This page shows the frequent tasks. The
[`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table) reference gives each clause and
each `OPTIONS` key.

:::tip External vs managed tables
An **external table** points at existing data. Beacon reads it in place. Beacon never writes to
files. Do you need a table that Beacon **owns** and can change with `INSERT`, `UPDATE` and `DELETE`?
Then use a [managed table](/docs/2.1.0/sql/managed-tables).
:::

:::tip Register many datasets at once
A [crawler](/docs/2.1.0/server/crawlers) finds and registers many datasets under a prefix. It
also handles partitioned layouts. You write no DDL for each dataset.
:::

## Create a table

1. Put the files in the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). Mount it at
   `/beacon/data/datasets`, or connect an S3 bucket.
2. Send the statement through a SQL interface of Beacon:
   - **HTTP**: `POST /api/query` with `{ "sql": "CREATE EXTERNAL TABLE ..." }`
   - **Arrow Flight SQL**: a Flight SQL client, such as DataGrip, ADBC or DBeaver
3. Query the table:

```sql
SELECT * FROM ocean_profiles LIMIT 10
```

:::info
DDL over the HTTP API needs the SQL interface. That interface is on by default
(`BEACON_ENABLE_SQL`). Arrow Flight SQL does not need this flag.
:::

## Choose `STORED AS` and `LOCATION`

`STORED AS` names the format of the data. `LOCATION` names the data. A path with no scheme points
into the datasets directory.

| Your data | `STORED AS` | `LOCATION` example |
| --- | --- | --- |
| [Parquet files](/docs/2.1.0/formats/parquet#as-an-external-table) | `PARQUET` | `'profiles/**/*.parquet'` |
| [GeoParquet files](/docs/2.1.0/formats/geoparquet#as-an-external-table) | `GEOPARQUET` | `'spatial/stations/*.geoparquet'` |
| [NetCDF files](/docs/2.1.0/formats/netcdf#as-an-external-table) | `NC` | `'ctd/**/*.nc'` |
| [HDF5 files](/docs/2.1.0/formats/hdf5#as-an-external-table) | `HDF5` | `'acquisition/*.hdf5'` |
| [Zarr v3 stores](/docs/2.1.0/formats/zarr#as-an-external-table) | `ZARR` | `'sst/*/zarr.json'` |
| [CSV files](/docs/2.1.0/formats/csv#as-an-external-table) | `CSV` | `'metadata/stations/*.csv'` |
| [Arrow IPC files](/docs/2.1.0/formats/arrow#as-an-external-table) | `ARROW` | `'cruises/**/*.arrow'` |
| [GeoTIFF files](/docs/2.1.0/formats/geotiff#as-an-external-table) | `TIFF` | `'rasters/elevation.tif'` |
| [A Delta Lake table](/docs/2.1.0/formats/delta-lake#as-an-external-table) | `DELTA` | `'delta/ocean_profiles'` |
| [An Apache Iceberg table](/docs/2.1.0/formats/iceberg#as-an-external-table) | `ICEBERG` | `'iceberg/ocean_profiles'` |
| [An Icechunk repository](/docs/2.1.0/formats/icechunk#as-an-external-table) | `ICECHUNK` | `'sst/repo'` |
| [A PostgreSQL or MySQL table](/docs/2.1.0/data-sources/sql-databases#as-an-external-table) | `POSTGRES`, `MYSQL` | `'public.orders'` |
| [A table on another Beacon server](/docs/2.1.0/data-sources/remote-tables#as-an-external-table) | `REMOTE` | `'beacon://other-beacon:32011/orders'` |
| [An ERDDAP tabledap dataset](/docs/2.1.0/data-sources/erddap#as-an-external-table) (beta) | `ERDDAP` | `'https://host/erddap/tabledap/<id>'` |

Each link opens the external table section of that type. The section gives the `LOCATION` rules,
the `OPTIONS` keys and examples. See
[Table types](/docs/2.1.0/sql/create-external-table#table-types) for the full list, and
[`LOCATION`](/docs/2.1.0/sql/create-external-table#location) for each form of a path.

Two groups of types need a special path:

- A Zarr table names the `zarr.json` entry files, not a folder.
- A Delta, Iceberg or Icechunk table names the table directory. Give no glob of files.

:::info ODV ASCII
ODV ASCII is not a table format. There is no `STORED AS ODV`. Read an ODV file with the
[`read_odv_ascii()`](/docs/2.1.0/sql/table-functions#read-odv-ascii) table function.
:::

## Set table options

`OPTIONS` tunes one table. A table reads two groups of keys:

- **Keys of each table** work on each file table. They set the schema inference, the file errors and
  the file statistics.
- **Keys of each format** work on one `STORED AS` type. For example, `read_dimensions` selects the
  grid of a NetCDF table.

```sql
CREATE EXTERNAL TABLE cruises
STORED AS NC
LOCATION 'cruises/**/*.nc'
OPTIONS (
  'read_dimensions' 'time,latitude,longitude',
  'skip_invalid_files_on_scan' 'true'
)
```

[`OPTIONS`](/docs/2.1.0/sql/create-external-table#options) lists each key of the two groups in
one place. Beacon gives no error for an unknown key, so check the spelling of each key.

The sections below show the frequent options.

### Skip damaged files

A file that Beacon cannot read fails each query that reads it. Skip such a file on create and on
query:

```sql
CREATE EXTERNAL TABLE cruises
STORED AS NC
LOCATION 'cruises/**/*.nc'
OPTIONS (
  'skip_invalid_files_on_inference' 'true',
  'skip_invalid_files_on_scan' 'true'
)
```

The result then does not hold the rows of a skipped file. Beacon writes a `warn` log line for each
skipped file. See [Skip invalid files](/docs/2.1.0/sql/create-external-table#skip-invalid-files).

### Select the grid of an array format

A NetCDF, HDF5, Zarr or Icechunk table reads variables on a grid of dimensions. Name the grid
with `read_dimensions`:

```sql
CREATE EXTERNAL TABLE sst
STORED AS ZARR
LOCATION 'sst/*/zarr.json'
OPTIONS ('read_dimensions' 'time,lat,lon', 'skip_unbroadcastable' 'true')
```

`skip_unbroadcastable` skips a file or a group that does not fit the grid. See
[Arrays to tables](/docs/2.1.0/arrays-to-tables) for the grid rule.

### Merge columns with two types

Two files can give one column two types. By default, Beacon widens inside one type family, and
refuses two types that it cannot merge. Change the rule for one table:

```sql
CREATE EXTERNAL TABLE cruises
STORED AS NC
LOCATION 'cruises/**/*.nc'
OPTIONS ('type_widening' 'numpy', 'type_widening_on_conflict' 'keep_first')
```

See [Schema inference](/docs/2.1.0/sql/create-external-table#schema-inference).

### Prune files with statistics

File statistics let a query skip the files that cannot match its `WHERE` clause:

```sql
CREATE EXTERNAL TABLE obs
STORED AS PARQUET
LOCATION 'obs/**/*.parquet'
OPTIONS ('use_statistics_pruning' 'true')
```

See [File statistics](/docs/2.1.0/internals/file-statistics).

### Read a fixed version

A Delta, Iceberg or Icechunk table can read one version of the table:

```sql
CREATE EXTERNAL TABLE profiles_v12
STORED AS DELTA
LOCATION 'delta/ocean_profiles'
OPTIONS ('version' '12')
```

Iceberg uses `snapshot_id`. Icechunk uses `branch`, `tag` or `snapshot`. See
[Delta Lake](/docs/2.1.0/formats/delta-lake-reference#options),
[Apache Iceberg](/docs/2.1.0/formats/iceberg-reference#options) and
[Icechunk](/docs/2.1.0/formats/icechunk-reference#options).

## Read other places

### Another bucket

A `LOCATION` with a scheme names its own store. Give the credentials of that bucket with a scoped
[storage secret](/docs/2.1.0/sql/secrets#storage-secrets):

```sql
CREATE PERSISTENT SECRET other (
    TYPE S3,
    KEY_ID 'your-access-key',
    SECRET 'your-secret-key',
    REGION 'eu-central-1',
    SCOPE 's3://other-bucket'
);

CREATE EXTERNAL TABLE other_obs
STORED AS PARQUET
LOCATION 's3://other-bucket/obs/**/*.parquet';
```

A caller with the table grant reads `other_obs`. The caller needs no other grant. Beacon forgets
a plain secret when the server stops. Use `CREATE PERSISTENT SECRET` or the environment of the
server. Delta, Iceberg and Icechunk tables have other rules. See
[Read another bucket](/docs/2.1.0/data-sources/object-storage#read-another-bucket).

### Local files

On a server, `file://` names the local datasets directory, `BEACON_DATA_DIR/datasets`. This is
also true when the datasets directory is an S3 bucket:

```sql
CREATE EXTERNAL TABLE local_obs
STORED AS PARQUET
LOCATION 'file:///obs/**/*.parquet';
```

With a datasets directory on S3, `LOCATION 'obs/**/*.parquet'` reads the bucket, and `LOCATION 'file:///obs/**/*.parquet'` reads
the local directory. See [Local paths](/docs/2.1.0/data-sources/object-storage#local-paths).

### Partitioned folders

Your files can use Hive-style folders such as `year=2024/month=01/...`. Declare the partition
columns. Beacon then prunes the folders at query time:

```sql
CREATE EXTERNAL TABLE observations
STORED AS PARQUET
LOCATION 'obs/**/*.parquet'
PARTITIONED BY (year, month)
```

NetCDF, HDF5, TIFF and Zarr tables do not support `PARTITIONED BY`. See
[`PARTITIONED BY`](/docs/2.1.0/sql/create-external-table#partitioned-by).

## Change or remove a table

- `CREATE OR REPLACE EXTERNAL TABLE` replaces the definition of an external table.
- `REFRESH cruises` lists the files again and infers the schema again. See
  [`REFRESH`](/docs/2.1.0/sql/create-external-table#refresh).
- `DROP TABLE cruises` removes the table from the catalog. Beacon does **not** delete the files. See
  [`DROP TABLE`](/docs/2.1.0/sql/create-external-table#drop-table).

## List and inspect tables

List each registered table:

```http
GET /api/tables
```

Inspect the columns and data types of a table:

```http
GET /api/table-schema?table_name=ocean_profiles
```

The SQL statements `SHOW TABLES`, `DESCRIBE` and `SHOW CREATE TABLE` give the same information. See
[Querying and inspecting](/docs/2.1.0/sql/create-external-table#querying-and-inspecting).

## Related pages

- [Remote Tables (Federation)](/docs/2.1.0/data-sources/remote-tables) pushes a query down to
  another Beacon server.
- [Views](/docs/2.1.0/server/view) hold a persistent SQL query over external tables. The page
  also covers `UNION ALL BY NAME` for datasets with different schemas.
