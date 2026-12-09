---
description: A Beacon server reads a datasets directory, a local directory or one S3-compatible bucket. A super-user can also register tables over other buckets. Clients then query those tables by name.
---

# Object Storage (S3)

A Beacon server reads object storage in two ways:

- **The [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory).** This is a local directory or one S3-compatible bucket. You choose it at
  startup. A path with no scheme always names it, and each client can read it by path.
- **Tables over other buckets.** A super-user registers an external table with a URL scheme, such
  as `LOCATION 's3://other-bucket/obs/**/*.parquet'`. Clients then query the table by name. One server can
  thus serve tables from many buckets.

| | Super-user | Other clients |
| --- | --- | --- |
| Read the datasets directory by path | Yes | Yes. Path grants apply when enforcement is on. |
| Read another bucket by URL, such as `read_parquet('s3://…')` | Yes | No |
| Register a table over another bucket | Yes | No |
| Query a table over another bucket | Yes | Yes. The table grant is sufficient. |

A client thus never names a bucket and never holds its credentials. See
[Paths and schemes](#paths-and-schemes) for the rules and
[Read another bucket](#read-another-bucket) for the procedure.

To serve data on S3, you do not need a datasets directory on a bucket. A table over the bucket is
sufficient. The guide [Query Data on S3](/docs/2.1.0/guides/query-s3) gives the steps.

:::tip BeaconDB
BeaconDB has no users. Each query can thus read a bucket by URL. See
[Read from S3](/docs/2.1.0/beacondb/s3).
:::

## Queries do not name the store

This is the part that matters when you write SQL. **A path with no scheme is relative to the
datasets directory.** The same query text works on a local server and on a bucket-backed one:

```sql
SELECT * FROM read_parquet('obs/*.parquet') LIMIT 10;
```

On a local server, `obs/` is a directory. On a bucket, `obs/` is a key prefix. The query text does
not change. The client does not know which one it reads.

The same holds for [external tables](/docs/2.1.0/data-sources/external-tables):

```sql
CREATE EXTERNAL TABLE ocean_profiles
STORED AS PARQUET
LOCATION 'obs/**/*.parquet';
```

This design is deliberate. An operator decides where the bytes live. That decision happens once, in
the configuration. Every client then gets the same names and the same paths. A query on a test
server runs without change on the production server. You can move an archive from disk to a bucket.
No saved query breaks.

## Paths and schemes

Beacon uses one rule for each table `LOCATION` and for each path in a `read_*` function:

| Path | Store |
| --- | --- |
| `obs/a.parquet` | The datasets directory |
| `/obs/a.parquet` | The datasets directory. Beacon removes the leading `/`. |
| `s3://other-bucket/obs/*.parquet` | The bucket `other-bucket` |
| `gs://bucket/obs/*.parquet`, `az://container/obs/*.parquet` | That Google Cloud Storage bucket or Azure container |
| `https://host/obs/a.parquet` | That web server |
| `file:///obs/a.parquet` | The local datasets directory. See [Local paths](#local-paths). |

An absolute path is a path in the datasets directory. `/beacon/data/datasets/obs/a` names
`beacon/data/datasets/obs/a` in the datasets directory, not `obs/a`. Write `obs/a`.

Beacon does not read plain `http://` URLs. Use `https://`.

A glob in a URL follows the same rules as a glob in the datasets directory. See
[Paths and globs](/docs/2.1.0/sql/paths-and-globs).

A Delta or Iceberg table is an exception. With a datasets directory, Beacon removes the scheme of its
`LOCATION` and reads the rest in the datasets directory.

An Icechunk table is also an exception. It opens `s3://`, `gs://` and `az://` with the credentials
of the environment, not with a storage secret. With a datasets directory, it refuses `https://` and
`file://`. See [Icechunk](/docs/2.1.0/formats/icechunk-reference#storage).

Who can use a scheme:

| | Table (`CREATE EXTERNAL TABLE … LOCATION`) | `read_*` functions |
| --- | --- | --- |
| Path with no scheme | The datasets directory | The datasets directory. Path grants apply when enforcement is on. |
| Path with another scheme | Allowed | Super-user only, also when enforcement is off |
| Who creates it | A super-user | |
| Who reads it | A caller with the table grant, or each caller when enforcement is off | |

A table is a decision that a super-user makes one time. A `read_*` call lets the caller choose the
target at query time. Only a super-user can point the credentials and the network of the server at
a new target. For other callers, a `read_*` path with a scheme fails with this error:

```text
permission denied: only a super-user can read by URL scheme; use a path relative to the datasets directory
```

This rule applies to each source that reads files by path:

- the `read_*` and `read_*_schema` functions, and `list_datasets()`
- `read_delta`, `read_iceberg` and `read_icechunk`
- the `read_<format>` function of a plugin
- the `from` of a [JSON query](/docs/2.1.0/api/querying/json)

The embedded database has no users, so it allows each scheme.

## Point a server at a bucket

Set the bucket and give credentials through the standard `AWS_*` environment chain:

```bash
docker run -d --name beacon -p 5001:5001 \
  -e BEACON_S3_DATASETS=true \
  -e BEACON_S3_BUCKET=your-bucket-name \
  -e AWS_ENDPOINT=https://s3.amazonaws.com \
  -e AWS_REGION=eu-west-1 \
  -e AWS_ACCESS_KEY_ID=your-access-key \
  -e AWS_SECRET_ACCESS_KEY=your-secret-key \
  -v ./tables:/beacon/data/tables \
  -v ./plugins:/beacon/data/plugins \
  ghcr.io/maris-development/beacon:v2.1.0
```

Beacon then finds every file in that bucket automatically, exactly as it does in a local directory.

Only the datasets go to the bucket. `beacon.db`, the users and the plugins stay on the local disk.
Keep the `./tables` and `./plugins` volumes. See
[What each volume keeps](/docs/2.1.0/getting-started#what-each-volume-keeps).

| Variable | Purpose |
| --- | --- |
| `BEACON_S3_DATASETS` | Set to `true` to put the datasets directory on object storage. Replaces `BEACON_S3_DATA_LAKE`, which still works. |
| `BEACON_S3_BUCKET` | The bucket name. Required. Beacon never derives it from the endpoint. |
| `AWS_ENDPOINT` | The endpoint URL, for example `https://s3.amazonaws.com` or `http://minio:9000`. |
| `AWS_REGION` | The region. Beacon does not use `AWS_DEFAULT_REGION`. |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | The credentials, if the store needs them. |
| `AWS_SKIP_SIGNATURE` | Set to `true` for a public or anonymous bucket. |

Beacon exits at startup when `BEACON_S3_DATASETS` has no bucket. It does not wait for the first
query to fail.

See [Configuration](/docs/2.1.0/server/configuration#s3-object-storage) for every option. It
also covers virtual-hosted addressing and plain HTTP endpoints for a local MinIO.

## Read another bucket

A super-user can create a table over a bucket that is not the datasets directory. Give the credentials
of that bucket with a [storage secret](/docs/2.1.0/sql/secrets#storage-secrets). Only a
super-user can run `CREATE SECRET` and `CREATE PERSISTENT SECRET`.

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

A caller with a grant on `other_obs` reads the table. The caller needs no grant on the bucket.

A super-user can also read the bucket directly, for example to examine the files before the table
exists:

```sql
SELECT * FROM read_parquet('s3://other-bucket/obs/*.parquet') LIMIT 10;
```

### Serve many buckets

Create one secret for each bucket, with the bucket as its `SCOPE`. Then create the tables. Clients
query and join the tables by name. They do not know that the data is in different buckets:

```sql
CREATE PERSISTENT SECRET archive_store (
    TYPE S3, KEY_ID '…', SECRET '…', REGION 'eu-west-1', SCOPE 's3://ocean-archive'
);
CREATE PERSISTENT SECRET model_store (
    TYPE S3, KEY_ID '…', SECRET '…', REGION 'us-east-1', SCOPE 's3://model-output'
);

CREATE EXTERNAL TABLE ctd   STORED AS PARQUET LOCATION 's3://ocean-archive/profiles/**/*.parquet';
CREATE EXTERNAL TABLE model  STORED AS PARQUET LOCATION 's3://model-output/run-2026/**/*.parquet';
```

```sql
-- A client query. It names tables, not buckets.
SELECT a.platform, a.temperature, m.temperature AS model_temperature
FROM ctd a
JOIN model m ON a.cell_id = m.cell_id;
```

### A public bucket

A public bucket needs no keys. `SKIP_SIGNATURE 'true'` sends anonymous requests. This example
registers the bathymetry of the public [Overture Maps](https://docs.overturemaps.org/) release:

```sql
CREATE PERSISTENT SECRET overture (
    TYPE S3, SKIP_SIGNATURE 'true', REGION 'us-west-2', SCOPE 's3://overturemaps-us-west-2'
);

-- Overture deletes a release after about 60 days. Use a current release name.
CREATE EXTERNAL TABLE bathymetry
STORED AS GEOPARQUET
LOCATION 's3://overturemaps-us-west-2/release/2026-11-18.0/theme=base/type=bathymetry/*.parquet';
```

### Notes

- A bucket without a secret uses the `AWS_*` environment of the server.
- Beacon does not find the region of a bucket. Give `REGION` in the secret of a bucket in another
  region.
- Beacon forgets a plain secret when the server stops. A table over another bucket then fails
  after a restart. Use `CREATE PERSISTENT SECRET`, or give the credentials in the environment.
- A secret applies to the stores that Beacon builds after it. A store that exists keeps its old
  credentials after `DROP SECRET` or a new secret with the same name. A restart applies the change
  to all stores.
- An Icechunk table uses the environment, not a storage secret.

## Local paths

On a server, `file://` names the **local datasets directory**, `BEACON_DATA_DIR/datasets`. A
`file://` path never leaves that directory.

- With a mounted datasets directory, `file:///obs/a.nc` and `obs/a.nc` name the same file.
- With a datasets directory on S3, they name **different places**. `obs/a.nc` is in the bucket.
  `file:///obs/a.nc` is in the local datasets directory. Use this for a volume that you mount into
  the container next to the bucket.
- A `file://` URL with a host, such as `file://localhost/obs`, fails.
- [Icechunk](/docs/2.1.0/formats/icechunk-reference#storage) refuses `file://` when Beacon has a datasets
  directory.

The embedded database with a datasets directory on S3 has no local datasets directory. There, a
`file://` path fails with this error:

```text
local paths are not available: this runtime has no local datasets directory; use a path with no scheme
```

## Data that a server does not own

To read data that another Beacon server owns, query that **server**:

```sql
ATTACH 'beacon://wod.example.org:32011' AS wod;

SELECT * FROM wod."easy-wod" LIMIT 10;
```

The remote server runs its own scan. It then streams the result back. See
[ATTACH](/docs/2.1.0/data-sources/attach) and
[Remote Tables](/docs/2.1.0/sql/remote-tables).

## Performance notes

- **Cloud-optimized formats are faster.** Parquet,
  [Zarr](/docs/2.1.0/formats/zarr) and Cloud-Optimized GeoTIFF support
  range requests. Beacon fetches only the chunks that a query needs.
- **NetCDF and HDF5 read byte ranges.** The reader fetches byte ranges through the object store,
  so a private bucket works and Beacon makes no local copy. See
  [NetCDF](/docs/2.1.0/formats/netcdf) and [HDF5](/docs/2.1.0/formats/hdf5).
- **A large bucket is slow to list.** Register a [crawler](/docs/2.1.0/server/crawlers). It
  builds the file list before a query needs it.
- **Use narrow filters.** Predicate and projection pushdown reduce the bytes Beacon fetches. See
  [Performance Tuning](/docs/2.1.0/server/performance-tuning).
