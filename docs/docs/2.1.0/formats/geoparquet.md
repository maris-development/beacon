---
description: Read GeoParquet files with read_geoparquet() or an external table, and write them with COPY TO.
---

# GeoParquet

A GeoParquet file (`.geoparquet`) is a Parquet file with geometry columns and a `geo` metadata key.
Beacon decodes the geometry columns to native [GeoArrow](https://geoarrow.org/). Beacon reads a file
without geometry as ordinary Parquet, so a mixed folder works.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_geoparquet` | `GEOPARQUET` | Yes |

## Read with a table function

```sql
SELECT name, geometry
FROM read_geoparquet('spatial/**/*.geoparquet')
WHERE ST_Intersects(geometry, ST_GeomFromText('POLYGON((3 51, 5 51, 5 53, 3 53, 3 51))'));
```

See [`read_geoparquet`](/docs/2.1.0/sql/table-functions#read-geoparquet) and
[spatial filters](/docs/2.1.0/formats/geoparquet-reference#spatial-filters).

## As an external table

```sql
CREATE EXTERNAL TABLE stations
STORED AS GEOPARQUET
LOCATION 'spatial/stations/*.geoparquet';
```

See [Options](#options) and [`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write with COPY TO

```sql
COPY (SELECT name, lon, lat FROM stations)
TO 'exports/stations.geoparquet'
STORED AS GEOPARQUET;
```

The writer gets the geometry of the file in this order:

1. **A geometry column of the result.** A column from a spatial function or from a GeoParquet file
   is a geometry column. Beacon writes each geometry column as it is, and adds no point column. Use
   an alias to set the name of the column.
2. **The `longitude_column` and `latitude_column` options.** Beacon makes a point column from the
   two named columns.
3. **The column names.** Without a geometry column and without the options, Beacon looks for one
   longitude column and one latitude column. The longitude names are `lon`, `long`, `lng`,
   `longitude` and `x`. The latitude names are `lat`, `latitude` and `y`. The name must match as a
   whole, in any case. Beacon refuses the `COPY` when it finds no column, or more than one column,
   for an axis.

Make a point column with `ST_Point`, or name the coordinate columns with the options:

```sql
COPY (SELECT name, ST_Point(east, north) AS geometry FROM stations)
TO 'exports/stations.geoparquet'
STORED AS GEOPARQUET;

COPY (SELECT name, east, north FROM stations)
TO 'exports/stations.geoparquet'
STORED AS GEOPARQUET
OPTIONS ('longitude_column' 'east', 'latitude_column' 'north');
```

The primary geometry column of the file is the column named `geometry`. Without that column, it is
the first geometry column. A point, line or polygon column keeps its native GeoArrow encoding. A
column of mixed geometry types, for example from `ST_GeomFromText`, is written as WKB. To write
each geometry column as WKB, set `'geometry_encoding' 'wkb'`. Some older readers read only WKB.

A file without a non-null geometry has no bounding box in its `geo` metadata.

The writer takes the coordinate reference system (CRS) from the geometry column:

| CRS of the column | CRS in the file |
| --- | --- |
| None | Not set. The GeoParquet default is `OGC:CRS84`. |
| PROJJSON | The same PROJJSON |
| SRID 4326, `EPSG:4326` or `OGC:CRS84` | Not set. The GeoParquet default is `OGC:CRS84`. |
| Another SRID, for example from `ST_SetSRID` or `ST_Transform` | `null`, which means an unknown CRS |

See [`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

The read reads five keys. Set them on an external table. `read_geoparquet` takes no option. The
[table keys](/docs/2.1.0/formats/#table-keys) also work on a GeoParquet table, for example
`use_statistics_pruning`.

| Key | Default | Description |
| --- | --- | --- |
| `force_view_types` | Not set | Read string and binary columns as view types. The value is `true` or `false`. |
| `pushdown_filters` | `true` | With `true`, the scan filters rows while it decodes. It decodes the other columns only for the rows that pass. A filter that reads only columns of the files is done in full in the scan. A spatial filter, or a filter on a partition column, still runs after the scan. With `false`, every filter runs after the scan. The scan still skips row groups. |
| `enable_page_index` | `false` | With `true`, the scan reads the page index of each file. The row filter then reads only the pages that hold rows it keeps. A file without a page index still opens. |
| `row_group_read_ahead` | `false` | With `true`, the scan requests the next row groups of a file while it decodes the current row group. It reads ahead only the row groups that are left after pruning, up to 8 row groups and 64 MiB. A column that the scan reads page by page is not read ahead. |
| `lead_column_read_ahead` | `true` | Applies only when `row_group_read_ahead` is `true`. With `true`, the scan always reads the filter columns ahead. It reads the other columns ahead only while the filter keeps rows in at least half of the row groups. With `false`, the scan reads all its columns ahead. |

A view type points to the data in the file and does not copy each value. The modes are the same as
for [Parquet](/docs/2.1.0/formats/parquet):

- Not set: a `large_string` column reads as `Utf8View`. Each other column keeps its type.
- `true`: each string column reads as `Utf8View`, and each binary column as `BinaryView`. A geometry
  column stays a geometry column. A scan or a filter on strings gets faster. A group by on a string
  column with many values can get slower.
- `false`: each column keeps its type, also `LargeUtf8`.

```sql
CREATE EXTERNAL TABLE stations
STORED AS GEOPARQUET
LOCATION 'spatial/stations/*.geoparquet'
OPTIONS ('force_view_types' 'true');
```

To turn off the row filter of a table, set `pushdown_filters` to `false`:

```sql
CREATE EXTERNAL TABLE stations
STORED AS GEOPARQUET
LOCATION 'spatial/stations/*.geoparquet'
OPTIONS ('pushdown_filters' 'false');
```

Set `pushdown_filters` to `false` when the filters keep almost every row. The row filter then
drops few rows, and a filter column that the query also selects is decoded two times.

Set `enable_page_index` to `true` for files in a remote store, such as S3, when the filters keep
few rows. Each page that the scan does not read saves network time. On local files, keep the
default: the page index makes scans with many partitions slower.

```sql
CREATE EXTERNAL TABLE argo
STORED AS GEOPARQUET
LOCATION 's3://bucket/argo/*.geoparquet'
OPTIONS ('enable_page_index' 'true');
```

Set `row_group_read_ahead` to `true` for files in a remote store, such as S3. Each request to the
store waits for one round trip. With the read-ahead, the scan sends the requests for the next row
groups before it needs them. On local files, keep the default: the read-ahead gives no gain there.

Set `lead_column_read_ahead` to `false` when the filter keeps rows in most row groups. The scan
then also reads the other columns ahead, and waits less for each row group.

```sql
CREATE EXTERNAL TABLE argo
STORED AS GEOPARQUET
LOCATION 's3://bucket/argo/*.geoparquet'
OPTIONS ('row_group_read_ahead' 'true', 'lead_column_read_ahead' 'false');
```

The write reads these keys. The HTTP API `geoparquet` output format takes the same keys. Beacon
refuses an unknown key.

| Key | Default | Description |
| --- | --- | --- |
| `longitude_column` | Not set | The column with the longitude (x) of the point. |
| `latitude_column` | Not set | The column with the latitude (y) of the point. |
| `geometry_column` | `geometry` | The name of the primary geometry column. With the coordinate columns, Beacon gives this name to the point column. With geometry columns in the result, the key selects the primary column. |
| `geometry_encoding` | `geoarrow` | The encoding of the geometry columns. `geoarrow` writes a point, line or polygon column as native GeoArrow, and a mixed column as WKB. `wkb` writes each geometry column as WKB. In the HTTP API, write the value in lowercase. |

When you set only one of the two coordinate keys, Beacon looks for the other column by name.

## Learn more

The [GeoParquet reference](/docs/2.1.0/formats/geoparquet-reference) gives the details:

- [Geometry columns](/docs/2.1.0/formats/geoparquet-reference#geometry-columns)
- [Spatial filters](/docs/2.1.0/formats/geoparquet-reference#spatial-filters)
- [What the scan skips](/docs/2.1.0/formats/geoparquet-reference#what-the-scan-skips)
