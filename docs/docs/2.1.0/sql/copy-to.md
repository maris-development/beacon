# COPY TO

```sql
COPY (SELECT time, depth, temperature FROM ctd WHERE depth < 100)
TO 'exports/ctd_top.parquet'
STORED AS PARQUET
```

`COPY ... TO` writes the result of a query to a file in the storage of Beacon. The file stays on
the server. To send a result to a client, use an
[output format](/docs/2.1.0/api/querying/#output-formats) of the HTTP API instead. See
[Export Query Results](/docs/2.1.0/guides/export-results).

## Syntax

```sql
COPY (<query>) TO '<path>'
STORED AS <format>
[OPTIONS ('<key>' '<value>', ...)]
```

| Clause | Description |
| --- | --- |
| `(<query>)` | The query that gives the rows. A table name also works: `COPY ctd TO ...`. |
| `TO '<path>'` | The file or the folder to write. See [Paths](#paths). |
| `STORED AS` | The format of the file. See [Formats](#formats). |
| `OPTIONS` | The write keys of the format. See [Options](#options). |

The statement returns one row with the number of rows that it wrote.

## Formats

| `STORED AS` | Writes | Format page |
| --- | --- | --- |
| `PARQUET` | A Parquet file | [Parquet](/docs/2.1.0/formats/parquet) |
| `GEOPARQUET` | A GeoParquet file with the geometry columns of the result, or a point geometry | [GeoParquet](/docs/2.1.0/formats/geoparquet) |
| `CSV` | A CSV file with a header row | [CSV / TSV](/docs/2.1.0/formats/csv) |
| `ARROW` | An Arrow IPC file | [Arrow IPC](/docs/2.1.0/formats/arrow) |
| `NC` | A NetCDF-4 file | [NetCDF](/docs/2.1.0/formats/netcdf) |
| `HDF5` | A NetCDF-4 file, which is an HDF5 file | [HDF5](/docs/2.1.0/formats/hdf5) |
| `ZARR` | A Zarr v3 store, as a folder | [Zarr](/docs/2.1.0/formats/zarr) |
| A plugin format | The file of the plugin, if the plugin has a writer | [Plugins](/docs/2.1.0/sql/plugins) |

These formats have no writer: `TIFF`, `DELTA`, `ICEBERG`, `ICECHUNK` and ODV ASCII. Beacon refuses a
`COPY` to them. The HTTP API can give an ODV archive. See
[output formats](/docs/2.1.0/api/querying/#output-formats).

To add rows to a Delta table, use `INSERT INTO`. See
[Delta Lake](/docs/2.1.0/formats/delta-lake-reference#write-with-insert-into).

## Paths

- A path is relative to the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). `'exports/a.parquet'` and `'/exports/a.parquet'` name
  the same file.
- With a mounted datasets directory, an absolute path writes in the local datasets directory. It does not
  write elsewhere on the disk.
- A path that ends with `/` names a folder. Beacon can then write more than one file in it.

## Options

`GEOPARQUET` writes the geometry columns of the result as they are. Without a geometry column, it
makes a point column from a longitude and a latitude column. It reads these keys:

| Key | Default | Description |
| --- | --- | --- |
| `longitude_column` | Not set | The column with the longitude (x) of the point. Without the key, Beacon looks for `lon`, `long`, `lng`, `longitude` or `x`. |
| `latitude_column` | Not set | The column with the latitude (y) of the point. Without the key, Beacon looks for `lat`, `latitude` or `y`. |
| `geometry_column` | `geometry` | The name of the primary geometry column. |
| `geometry_encoding` | `geoarrow` | `geoarrow` or `wkb`. With `wkb`, Beacon writes each geometry column as WKB. |

```sql
COPY (SELECT name, east, north FROM stations) TO 'exports/stations.geoparquet'
STORED AS GEOPARQUET
OPTIONS ('longitude_column' 'east', 'latitude_column' 'north')
```

See [GeoParquet](/docs/2.1.0/formats/geoparquet#write-with-copy-to) for the order in which the
writer finds the geometry.

`NC` reads these keys:

| Key | Default | Description |
| --- | --- | --- |
| `combine_attrs` | Not set | Write the attribute columns as NetCDF attributes. See [Attributes in a NetCDF output](/docs/2.1.0/formats/netcdf-reference#attributes-in-a-netcdf-output). |
| `compression.level` | Not set | The deflate level of each variable, from `0` to `9`. Without it, Beacon does not compress. |
| `compression.shuffle` | `true` | Use the shuffle filter before deflate. |
| `chunk_rows` | `65536` | The number of rows in one chunk of the `obs` dimension. |

```sql
COPY (SELECT * FROM ctd) TO 'exports/ctd.nc'
STORED AS NC
OPTIONS ('compression.level' '4', 'compression.shuffle' 'true')
```

See [NetCDF output options](/docs/2.1.0/formats/netcdf-reference#netcdf-output-options) for
each key. The other formats use their default options.

## Permissions and limits

- On a server, only a super-user can run `COPY`. Other users get a permission error.
- The output row limit of a role applies. The file never holds more rows than the limit. See
  [Query limits](/docs/2.1.0/security/access-control#query-limits).
