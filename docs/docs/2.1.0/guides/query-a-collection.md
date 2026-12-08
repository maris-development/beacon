---
description: Query a folder of NetCDF, Zarr or Parquet files as one external table.
---

# Query a File Collection

::: info Applies to: Beacon server and BeaconDB
This guide is SQL only. Send the SQL to a server, or run it with `con.sql()` in
[BeaconDB](/docs/2.1.0/beacondb/). On a server, a path is relative to the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). In
BeaconDB, a path is relative to the `datasets` directory of `connect()`, or to the current directory.
:::

This guide makes one table from a folder of files. The example is a folder of CTD casts in NetCDF:

```text
ctd/
  2024/01/  cast_001.nc  cast_002.nc
  2024/02/  cast_003.nc  cast_004.nc
```

## 1. Examine the files

Read the columns and the types. This reads the metadata only:

```sql
SELECT * FROM read_netcdf_schema('ctd/**/*.nc');
```

## 2. Create the table

```sql
CREATE EXTERNAL TABLE ctd
STORED AS NC
LOCATION 'ctd/**/*.nc';
```

`**` matches each subfolder, so the table holds all the files. Beacon merges the schemas of the
files and stores the result with the table.

## 3. Query the table

```sql
SELECT station, time, depth, temperature
FROM ctd
WHERE time >= '2024-02-01' AND depth < 100;
```

Name only the columns that you need, and filter on coordinates such as `time` and `depth`. Beacon
then reads less data.

The attributes of a variable are columns too. Quote these names, because they contain a dot:

```sql
SELECT DISTINCT "temperature.units" FROM ctd;
```

## 4. Handle files that differ

Set the options of the table for a collection with differences:

```sql
CREATE OR REPLACE EXTERNAL TABLE ctd
STORED AS NC
LOCATION 'ctd/**/*.nc'
OPTIONS (
  'read_dimensions' 'time,depth',
  'skip_invalid_files_on_scan' 'true'
);
```

- `read_dimensions` reads only the variables on these dimensions. See
  [Arrays to tables](/docs/2.1.0/arrays-to-tables).
- `skip_invalid_files_on_scan` skips a damaged file and writes a warning.

See [`OPTIONS`](/docs/2.1.0/sql/create-external-table#options) for each key.

To combine two tables with different columns, use
[`UNION ALL BY NAME`](/docs/2.1.0/sql/union-by-name):

```sql
SELECT time, temperature FROM ctd
UNION ALL BY NAME
SELECT time, temperature FROM gliders;
```

## 5. Add new files

Put new files in the folder. Then list the files again:

```sql
REFRESH ctd;
```

On a server, only the admin can run `REFRESH`.

## 6. Make it faster

For a large collection, turn on
[file statistics](/docs/2.1.0/internals/file-statistics). A query then skips the files that
cannot match its `WHERE` clause:

```sql
CREATE OR REPLACE EXTERNAL TABLE ctd
STORED AS NC
LOCATION 'ctd/**/*.nc'
OPTIONS ('use_statistics_pruning' 'true');
```

See [Speed Up Slow Queries](/docs/2.1.0/guides/speed-up-queries) and
[External Tables](/docs/2.1.0/data-sources/external-tables).
