---
description: Query Parquet, Zarr and other files on the bucket a Beacon server is configured for, or on a public bucket over anonymous access.
---

# Query Data on S3

A Beacon server reads its datasets from one store: a local directory, or one S3-compatible bucket.
The bucket is chosen at startup, not per query.

**Your SQL does not change either way.** Paths are relative to the datasets root:

```sql
SELECT * FROM read_parquet('obs/*.parquet') LIMIT 10;
```

On a local server `obs/` is a directory. On a bucket-backed server it is a key prefix. You write the
same thing.

::: info A scheme names another store
A path with no scheme always names the datasets store. `read_parquet('s3://my-bucket/obs/*.parquet')`
reads the bucket `my-bucket`. Only a super-user can use a scheme in a `read_*` function. See
[Paths and schemes](/docs/2.1.0-rc4/data-sources/object-storage#paths-and-schemes).
:::

## Point the server at your bucket

Credentials come from the standard `AWS_*` environment chain:

```bash
docker run -d --name beacon -p 5001:5001 \
  -e BEACON_S3_DATASETS=true \
  -e BEACON_S3_BUCKET=my-bucket \
  -e AWS_ACCESS_KEY_ID=… \
  -e AWS_SECRET_ACCESS_KEY=… \
  -e AWS_REGION=eu-west-1 \
  ghcr.io/maris-development/beacon:v2.1.0-rc4
```

For a public bucket, drop the keys and set `AWS_SKIP_SIGNATURE=true`.

See [Object Storage](/docs/2.1.0-rc4/data-sources/object-storage) for every setting, and
[Configuration](/docs/2.1.0-rc4/server/configuration) for the full list.

::: info Credentials of other buckets
The datasets store takes its credentials from the configuration. A bucket that a `LOCATION` names
with a scheme takes the credentials of a
[storage secret](/docs/2.1.0-rc4/sql/secrets#storage-secrets). See
[Read another bucket](/docs/2.1.0-rc4/data-sources/object-storage#read-another-bucket).
:::

## Make it fast

Object storage has a high latency. Fetch as few bytes as possible:

- **Use cloud-optimized formats.** Parquet,
  [Zarr](/docs/2.1.0-rc4/formats/zarr),
  [Atlas](/docs/2.1.0-rc4/formats/atlas) and Cloud-Optimized GeoTIFF support
  range requests. Beacon then fetches only the chunks that it needs.
- **Select only the columns that you need.** Projection pushdown turns a narrow `SELECT` into fewer
  bytes.
- **Filter early.** A predicate prunes row groups and chunks before any transfer.
- **NetCDF and HDF5 read byte ranges.** Beacon reads them from a private bucket with no local
  copy. See [NetCDF](/docs/2.1.0-rc4/formats/netcdf).

## Register a prefix as a table

A stable name is better than a repeated glob. This is the same as with local files, because the
path is relative either way:

```sql
CREATE EXTERNAL TABLE remote_obs
STORED AS PARQUET
LOCATION 'obs/';
```

See [External Tables](/docs/2.1.0-rc4/data-sources/external-tables).
