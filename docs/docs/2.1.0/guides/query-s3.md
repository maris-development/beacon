---
description: Query Parquet, Zarr and other files on S3. On a Beacon server, a super-user registers a table over a bucket and clients query the table. In BeaconDB, each query reads a bucket by URL.
---

# Query Data on S3

::: info Applies to: Beacon server and BeaconDB
Steps 1 to 4 are for the server. For the Python package, go to [In BeaconDB](#in-beacondb).
:::

On a server, data on S3 follows one rule:

- **A super-user names the bucket.** The super-user registers an external table over the files.
- **Clients query the table by name.** A client gives no bucket name and holds no credentials.

| | Super-user | Other clients |
| --- | --- | --- |
| Register a table over a bucket | Yes | No |
| Read a bucket by URL, such as `read_parquet('s3://…')` | Yes | No |
| Query a table over a bucket | Yes | Yes |

Run the statements of steps 1 to 3 as the super-user. Use the query editor of the
[Web Admin UI](/docs/2.1.0/connect/web-admin-ui), or any [client](/docs/2.1.0/connect/python).

## 1. Give the credentials of the bucket

A [storage secret](/docs/2.1.0/sql/secrets#storage-secrets) holds the credentials of one
bucket. The `SCOPE` names the bucket:

```sql
CREATE PERSISTENT SECRET obs_store (
    TYPE S3,
    KEY_ID 'your-access-key',
    SECRET 'your-secret-key',
    REGION 'eu-west-1',
    SCOPE 's3://my-bucket'
);
```

A persistent secret stays after a restart. It needs the `BEACON_SECRETS_KEY` setting on the
server. See [Session or persistent](/docs/2.1.0/sql/secrets#session-or-persistent). For a
quick test, use `CREATE SECRET` with no `PERSISTENT`. Beacon forgets that secret when the server
stops.

Always give the `REGION` of the bucket. Beacon does not find the region of a bucket.

## 2. Look at the files

Only the super-user can read a bucket by URL. Use this to examine the files before you register
them:

```sql
SELECT * FROM read_parquet_schema('s3://my-bucket/obs/*.parquet');

SELECT * FROM read_parquet('s3://my-bucket/obs/*.parquet') LIMIT 10;
```

## 3. Register a table

```sql
CREATE EXTERNAL TABLE obs
STORED AS PARQUET
LOCATION 's3://my-bucket/obs/**/*.parquet';
```

The table holds the location, not the data. Beacon reads the files on S3 for each query. See
[External Tables](/docs/2.1.0/data-sources/external-tables) for the other formats and for
partitions.

## 4. Query the table

Each client can now query the table:

```sql
SELECT platform, avg(temperature) AS t
FROM obs
WHERE depth < 100
GROUP BY platform;
```

With [access control](/docs/2.1.0/security/access-control) on, give a role a grant on the
table. The role needs no grant on the bucket:

```sql
GRANT SELECT ON TABLE obs TO ROLE reader;
```

A client that calls `read_parquet('s3://…')` gets a "permission denied" error. A client can thus
not send the server to an address that the client chooses.

## More buckets

Repeat steps 1 and 3 for each bucket. One server then serves tables from many buckets, and one
query can join them:

```sql
CREATE PERSISTENT SECRET model_store (
    TYPE S3, KEY_ID '…', SECRET '…', REGION 'us-east-1', SCOPE 's3://model-output'
);

CREATE EXTERNAL TABLE model STORED AS PARQUET LOCATION 's3://model-output/run-2026/**/*.parquet';
```

```sql
-- A client query. It names tables, not buckets.
SELECT o.platform, o.temperature, m.temperature AS model_temperature
FROM obs o
JOIN model m ON o.cell_id = m.cell_id;
```

## A public bucket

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

## An S3-compatible service

For a service such as SeaweedFS or Ceph, add `ENDPOINT`. A service on plain HTTP also needs
`ALLOW_HTTP`:

```sql
CREATE PERSISTENT SECRET lab (
    TYPE S3, KEY_ID '…', SECRET '…',
    ENDPOINT 'http://seaweedfs:8333', ALLOW_HTTP 'true',
    SCOPE 's3://lab-bucket'
);
```

## In BeaconDB

BeaconDB has no users, so each query can read a bucket by URL. Create the secret, then use an
`s3://` path in a reader:

```python
import beacondb

con = beacondb.connect("beacon.db")
con.execute("""
    CREATE SECRET obs_store (TYPE S3, KEY_ID '…', SECRET '…', REGION 'eu-west-1',
                             SCOPE 's3://my-bucket')
""")
con.sql("SELECT * FROM read_parquet('s3://my-bucket/obs/*.parquet') LIMIT 10").df()
```

The `CREATE EXTERNAL TABLE` statement of step 3 works there too. See
[Read from S3](/docs/2.1.0/beacondb/s3) for more examples.

## Make it fast

Object storage has a high latency. Fetch as few bytes as possible:

- **Use cloud-optimized formats.** Parquet,
  [Zarr](/docs/2.1.0/formats/zarr) and Cloud-Optimized GeoTIFF support
  range requests. Beacon then fetches only the chunks that it needs.
- **Select only the columns that you need.** Projection pushdown turns a narrow `SELECT` into fewer
  bytes.
- **Filter early.** A predicate prunes row groups and chunks before any transfer.
- **NetCDF and HDF5 read byte ranges.** Beacon reads them from a private bucket with no local
  copy. See [NetCDF](/docs/2.1.0/formats/netcdf).

## The datasets directory on a bucket

A server can also keep its whole [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory) on one bucket. An operator sets this at startup.
Each client can then read that bucket by a relative path. This is a deployment decision, and you
do not need it to query S3. See
[Object Storage](/docs/2.1.0/data-sources/object-storage#point-a-server-at-a-bucket).
