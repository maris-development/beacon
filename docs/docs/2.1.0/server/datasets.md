---
description: Where Beacon finds your data files, and how to read them with SQL.
---

# Datasets & Formats

Beacon reads files in place from its datasets directory. You copy no data into Beacon. Put the
files in the datasets directory, and query them at once.

## The datasets directory

The datasets directory is the place where Beacon finds your files. It is one of two places. You
select it at startup:

| Datasets directory | How to set it | `'ctd/cast_001.nc'` reads |
| --- | --- | --- |
| A mounted directory (default) | Mount a volume at `/beacon/data/datasets` | `/beacon/data/datasets/ctd/cast_001.nc` |
| A connected S3 bucket | Set `BEACON_S3_DATASETS=true` and `BEACON_S3_BUCKET` | `s3://<bucket>/ctd/cast_001.nc` |

```bash
# A mounted directory
docker run -v ./my-data:/beacon/data/datasets ghcr.io/maris-development/beacon:v2.1.0
```

A path with no scheme, such as `'ctd/**/*.nc'`, is relative to the datasets directory. The same SQL
thus works on both. Beacon never copies or converts a file, so a new file is available at once.

See [Configuration](/docs/2.1.0/server/configuration#s3-object-storage) for the S3 settings and
[Object Storage](/docs/2.1.0/data-sources/object-storage) for a table over another bucket.

## Read the files

Use a table function for one query. Use an external table for a set of files that many queries
read.

```sql
SELECT * FROM read_netcdf('ctd/**/*.nc') LIMIT 10;

CREATE EXTERNAL TABLE ctd STORED AS NC LOCATION 'ctd/**/*.nc';
```

Write a query result to a file with [`COPY TO`](/docs/2.1.0/sql/copy-to).

## Formats

[All formats](/docs/2.1.0/formats/) lists every format with its read function, its `STORED AS`
name and its `COPY TO` support. Each format page shows the three uses with an example:

- Table files: [Parquet](/docs/2.1.0/formats/parquet),
  [GeoParquet](/docs/2.1.0/formats/geoparquet), [CSV / TSV](/docs/2.1.0/formats/csv),
  [Arrow IPC](/docs/2.1.0/formats/arrow), [ODV ASCII](/docs/2.1.0/formats/odv)
- Array files: [NetCDF](/docs/2.1.0/formats/netcdf), [HDF5](/docs/2.1.0/formats/hdf5),
  [Zarr](/docs/2.1.0/formats/zarr), [GeoTIFF / COG](/docs/2.1.0/formats/geotiff)
- Versioned tables: [Delta Lake](/docs/2.1.0/formats/delta-lake),
  [Apache Iceberg](/docs/2.1.0/formats/iceberg), [Icechunk](/docs/2.1.0/formats/icechunk)

## Next

- [Inspect a schema](/docs/2.1.0/formats/inspect-a-schema): see the columns before you query.
- [External tables](/docs/2.1.0/data-sources/external-tables): give a set of files a stable
  name.
- [Crawlers](/docs/2.1.0/server/crawlers): create many tables under a prefix in one step.
- [Performance Tuning](/docs/2.1.0/server/performance-tuning): make a scan faster.
