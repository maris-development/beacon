---
description: Read GeoTIFF and Cloud-Optimized GeoTIFF rasters with read_tiff() or an external table.
---

# GeoTIFF / COG

Beacon reads GeoTIFF and Cloud-Optimized GeoTIFF (COG) rasters (`.tif`, `.tiff`). Each pixel
becomes a row with its coordinates. On object storage, Beacon reads only the COG tiles that a query
needs. Beacon does not write GeoTIFF.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_tiff` | `TIFF` | No |

## Read with a table function

```sql
SELECT * FROM read_tiff('rasters/elevation.tif') LIMIT 100;
```

See [`read_tiff`](/docs/2.1.0/sql/table-functions#read-tiff).

## As an external table

```sql
CREATE EXTERNAL TABLE elevation
STORED AS TIFF
LOCATION 'rasters/elevation.tif';
```

TIFF tables do not support `PARTITIONED BY`. See [Options](#options) and
[`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write a result

`COPY TO` does not write GeoTIFF. Write a raster result as [NetCDF](/docs/2.1.0/formats/netcdf)
or [Zarr](/docs/2.1.0/formats/zarr). See [`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

GeoTIFF has no format option. The [table keys](/docs/2.1.0/formats/#table-keys) work on a TIFF
table.

## Learn more

The [GeoTIFF reference](/docs/2.1.0/formats/geotiff-reference) gives the details:

- [Pixel coordinates](/docs/2.1.0/formats/geotiff-reference#pixel-coordinates) and the
  [row count](/docs/2.1.0/formats/geotiff-reference#row-count)
- [Supported layouts](/docs/2.1.0/formats/geotiff-reference#supported-layouts)
- [Columns](/docs/2.1.0/formats/geotiff-reference#columns), with the TIFF tags
