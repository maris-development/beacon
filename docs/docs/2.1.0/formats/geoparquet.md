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

Beacon finds the longitude and latitude columns by name and writes a point geometry. See
[`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

GeoParquet has no format option for a read or a write. The
[table keys](/docs/2.1.0/formats/#table-keys) work on a GeoParquet table, for example
`use_statistics_pruning`.

## Learn more

The [GeoParquet reference](/docs/2.1.0/formats/geoparquet-reference) gives the details:

- [Geometry columns](/docs/2.1.0/formats/geoparquet-reference#geometry-columns)
- [Spatial filters](/docs/2.1.0/formats/geoparquet-reference#spatial-filters)
- [What the scan skips](/docs/2.1.0/formats/geoparquet-reference#what-the-scan-skips)
