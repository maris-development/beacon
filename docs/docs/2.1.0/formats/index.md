---
description: Every file format that Beacon reads and writes, with its read function, its STORED AS name and its COPY TO support.
---

# All formats

Each format has a short page. That page shows the three ways to use the format: a table function, an
external table and `COPY TO`. A long format also has a reference page with the details.

| Format | Read function | `STORED AS` | `COPY TO` | Files |
| --- | --- | --- | --- | --- |
| [Parquet](/docs/2.1.0/formats/parquet) | `read_parquet` | `PARQUET` | Yes | `.parquet` |
| [GeoParquet](/docs/2.1.0/formats/geoparquet) | `read_geoparquet` | `GEOPARQUET` | Yes | `.geoparquet` |
| [CSV / TSV](/docs/2.1.0/formats/csv) | `read_csv` | `CSV` | Yes | `.csv`, `.tsv` |
| [Arrow IPC](/docs/2.1.0/formats/arrow) | `read_arrow` | `ARROW` | Yes | `.arrow`, `.feather` |
| [ODV ASCII](/docs/2.1.0/formats/odv) | `read_odv_ascii` | None | No | `.txt` |
| [NetCDF](/docs/2.1.0/formats/netcdf) | `read_netcdf` | `NC` | Yes | `.nc`, `.nc3`, `.nc4`, `.netcdf` |
| [HDF5](/docs/2.1.0/formats/hdf5) | `read_hdf5` | `HDF5`, `H5` | Yes | `.h5`, `.hdf5` |
| [Zarr](/docs/2.1.0/formats/zarr) | `read_zarr` | `ZARR` | Yes | `zarr.json` entry file |
| [GeoTIFF / COG](/docs/2.1.0/formats/geotiff) | `read_tiff` | `TIFF` | No | `.tif`, `.tiff` |
| [Delta Lake](/docs/2.1.0/formats/delta-lake) | `read_delta` | `DELTA` | No, use `INSERT INTO` | Table directory |
| [Apache Iceberg](/docs/2.1.0/formats/iceberg) | `read_iceberg` | `ICEBERG` | No | Table directory |
| [Icechunk](/docs/2.1.0/formats/icechunk) | `read_icechunk` | `ICECHUNK` | No | Repository directory |

A [plugin format](/docs/2.1.0/server/plugins) adds a row to this list.

## Three ways to use a format

```sql
-- 1. A table function reads files for one query
SELECT * FROM read_parquet('profiles/*.parquet') LIMIT 10;

-- 2. An external table gives the files a stable name
CREATE EXTERNAL TABLE profiles STORED AS PARQUET LOCATION 'profiles/**/*.parquet';
SELECT * FROM profiles LIMIT 10;

-- 3. COPY TO writes a query result to a file
COPY (SELECT * FROM profiles) TO 'exports/profiles.nc' STORED AS NC;
```

See [Table functions](/docs/2.1.0/sql/table-functions),
[`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table) and
[`COPY TO`](/docs/2.1.0/sql/copy-to).

A path is relative to the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). A glob such as `ctd/**/*.nc` covers many files, and Beacon
merges their schemas. See [Object Storage](/docs/2.1.0/data-sources/object-storage).

## Table keys

Each format page lists its own options. These keys work on a table of each file format: Parquet,
GeoParquet, CSV, Arrow, NetCDF, HDF5, Zarr and TIFF. Delta Lake, Iceberg and Icechunk ignore them.

| Key | Values | Default | What it does |
| --- | --- | --- | --- |
| `skip_invalid_files_on_scan` | `true`, `false` | `false` | Skip a file that a query cannot open or read. |
| `skip_invalid_files_on_inference` | `true`, `false` | `false` | Skip a file that schema inference cannot read. |
| `type_widening` | `default`, `numpy` | `default` | The rule that merges two types of one column. |
| `type_widening_on_conflict` | `fail`, `keep_first` | `fail` | What Beacon does with two types that the rule cannot merge. |
| `parallel_schema_inference` | `true`, `false` | `false` | Infer the file schemas on parallel tasks. |
| `use_statistics_pruning` | `true`, `false` | `false` | Keep file statistics and skip the files that cannot match. |
| `statistics_columns` | Column names, with commas | Each column with a range | The columns to keep a range for. |
| `statistics_refresh_interval` | Seconds, a whole number | `900` | The time between two refreshes of the statistics. |

A boolean also accepts `1`/`0`, `yes`/`no` and `on`/`off`. See
[`OPTIONS`](/docs/2.1.0/sql/create-external-table#options) for the rules.

## Array formats

NetCDF, HDF5, Zarr, GeoTIFF and Icechunk hold arrays with dimensions. Beacon changes each array into
rows. See [Arrays to tables](/docs/2.1.0/arrays-to-tables).

## Before you query

Use `DESCRIBE` to see the columns and the types of a read, for example
`DESCRIBE SELECT * FROM read_netcdf('ctd/**/*.nc')`. It reads no data. Each read function also has
a `_schema` function, which gives the same rows as a table. See
[Inspect a schema](/docs/2.1.0/formats/inspect-a-schema).
