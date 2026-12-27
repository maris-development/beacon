---
description: Answers to common Beacon questions. Fix credentials, schema mismatches, slow queries and frequent errors.
---

# FAQ

This page answers common questions. It also lists the errors that people hit most. The sections
follow your task.

## Choose and start

### Do I have to run a server to try Beacon?

No. Query a public node first. Install the Python client, point it at the node and run SQL. See
[Query the public node](/docs/2.1.0/quickstart#query-the-public-node).

Run your own server when the data is yours, or when you need access control, a web UI or crawlers.

### Do I need to import or convert my files first?

No. Beacon reads files in place. Point a
[`read_*()` function](/docs/2.1.0/formats/) or an
[external table](/docs/2.1.0/data-sources/external-tables) at a path. Then query it.
Beacon copies nothing.

### Which formats are supported?

Parquet, GeoParquet, CSV, TSV, Arrow IPC, NetCDF, HDF5, Zarr, Icechunk, GeoTIFF, COG,
Delta Lake, Apache Iceberg and ODV ASCII. Each format has its own chapter in
[File Formats](/docs/2.1.0/formats/).

### The container reports Permission denied on a mounted folder

The log shows this error, but the host folders have mode `777`:

```text
Failed to list table directory: ... /beacon/data/tables: Permission denied (os error 13)
```

SELinux blocks the container. The host folders have no container label. File permissions do not
cause this error, because the container runs as root. Run `getenforce` on the host. The output
`Enforcing` tells you that SELinux is active.

Add the `:z` flag to each bind mount. Docker then gives the folder a label that containers can read:

```bash
-v ./datasets:/beacon/data/datasets:z \
-v ./tables:/beacon/data/tables:z
```

In `docker-compose.yml`, add `:z` to each entry below `volumes`, for example
`./tables:/beacon/data/tables:z`. Use `:Z` when only one container uses the folders. For a
filesystem without labels, such as NFS, use `--security-opt label=disable`.

::: warning
Do not add `:z` or `:Z` to a system folder, such as `/home` or `/usr`. Docker changes the label of
each file in the folder. Other programs on the host can then lose access.
:::

## Read files

### How do I see what columns and types a file has?

[`read_<format>_schema()`](/docs/2.1.0/sql/table-functions-utility#read-format-schema) returns the
schema. It reads no data:

```sql
SELECT * FROM read_netcdf_schema('ctd/**/*.nc');
```

Each `read_*` function has a `_schema` function, such as `read_parquet_schema` or
`read_iceberg_schema`. [`SUMMARIZE`](/docs/2.1.0/sql/summarize) also shows the value range of each
column.

### My files have different columns

The query fails or returns nulls. Use
[`UNION BY NAME`](/docs/2.1.0/sql/union-by-name) to combine the files by column name,
not by position. Beacon sets a missing column to null. The columns stay aligned.

Some NetCDF collections mix variables with different dimensions. Give an explicit dimension list.
Beacon then returns only the compatible variables:

```sql
SELECT * FROM read_netcdf('ctd/**/*.nc', ['time', 'depth']);
```

### Beacon does not find my Zarr store

Beacon supports **Zarr v3**. A `zarr.json` entry file marks a v3 store. Beacon does not find version
2 stores. A version 2 store uses `.zarray`, `.zgroup` and `.zattrs` files. Point at the `zarr.json`
marker, not at the store directory or the chunks.

### Why does Beacon not find my ODV, Delta Lake or Iceberg data?

These three formats are the exception. Beacon finds every other format in the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory)
automatically. Beacon does not find ODV ASCII, Delta Lake and Apache Iceberg. Point
[`read_odv_ascii()`](/docs/2.1.0/formats/odv) or
[`read_delta()`](/docs/2.1.0/formats/delta-lake) or
[`read_iceberg()`](/docs/2.1.0/formats/iceberg) at the data. For Delta and Iceberg,
you can also create an external table with `CREATE EXTERNAL TABLE … STORED AS DELTA|ICEBERG`.

### Is there a `STORED AS ODV`?

No. ODV ASCII has no external table form. Read it with `read_odv_ascii()`. Wrap the call in a
[view](/docs/2.1.0/server/view) to get a stable name.

## Object storage and credentials

### How do I query files on S3?

A super-user registers a table over the bucket. Clients then query the table by name:

```sql
CREATE PERSISTENT SECRET obs_store (
    TYPE S3, KEY_ID '…', SECRET '…', REGION 'eu-west-1', SCOPE 's3://my-bucket'
);

CREATE EXTERNAL TABLE obs STORED AS PARQUET LOCATION 's3://my-bucket/obs/**/*.parquet';
```

For a public bucket, use `SKIP_SIGNATURE 'true'` in place of the keys. See
[Query Data on S3](/docs/2.1.0/guides/query-s3).

A server can also keep its whole datasets directory on one bucket. Set `BEACON_S3_DATASETS=true` and
`BEACON_S3_BUCKET` at startup. A path with no scheme then names that bucket. See
[Object Storage](/docs/2.1.0/data-sources/object-storage#point-a-server-at-a-bucket).

### What does a scheme such as `s3://` in a path do?

A scheme selects a store other than the datasets directory. `s3://other-bucket/obs/` names the bucket
`other-bucket`. `/obs/` names `obs/` in the datasets directory. On a server,
`file://` names the local datasets directory.

Only a super-user can use a scheme in a `read_*` function, also when enforcement is off. Other
callers get "permission denied: only a super-user can read by URL scheme". A table `LOCATION` can
hold a scheme, and each caller with the table grant reads the table. See
[Paths and schemes](/docs/2.1.0/data-sources/object-storage#paths-and-schemes).

### Can I query a second bucket with `CREATE SECRET`?

Yes. Create a storage secret with the scope of the bucket. Then create a table with
`LOCATION 's3://other-bucket/…'`. Only a super-user can run `CREATE SECRET` and create a table.
Give `REGION` when the bucket is in another region. Beacon forgets a plain secret when the server
stops. Use `CREATE PERSISTENT SECRET`. See
[Read another bucket](/docs/2.1.0/data-sources/object-storage#read-another-bucket) and
[Secrets](/docs/2.1.0/sql/secrets#storage-secrets).

### Beacon ignores my region setting

Beacon reads `AWS_REGION`. It does **not** use `AWS_DEFAULT_REGION`.

### My NetCDF files on S3 fail to read, but Parquet works

Check the credentials and the region of the server. Beacon reads NetCDF and HDF5 through the
object store, with the same credentials as Parquet. If Parquet works on the same bucket, look at
the error message for the file that fails. See [NetCDF](/docs/2.1.0/formats/netcdf).

### `CREATE PERSISTENT SECRET` fails

A persistent secret needs a master key. Set the key with `BEACON_SECRETS_KEY`. Beacon never writes
a persistent secret as plaintext. A plain `CREATE SECRET` needs no key. That secret lives only until
the server stops.

### I rotated `BEACON_SECRETS_KEY` and my SQL database tables stopped working

Beacon decrypts a persistent credential with the same key only. If you lose or change the key, drop
the affected tables. Then create them again with the new key.

## Queries and performance

### My query is slow

Run `EXPLAIN` first. It shows if your filter and column list reach the scan. A predicate above the
scan prunes nothing.

The usual fixes come in this order of impact. Select fewer columns. Filter on coordinate columns. Do
not put a predicate inside a function that the reader cannot interpret. Turn on
[file statistics](/docs/2.1.0/internals/file-statistics) for a large collection. See
[Speed Up Slow Queries](/docs/2.1.0/guides/speed-up-queries) for the full detail.

### My spatial filter on GeoParquet prunes nothing

Five predicates state a bounding box, and only those skip row groups: `ST_Intersects`, `ST_Within`,
`ST_Contains`, `ST_BBoxIntersects`, and `ST_DWithin` with a constant distance. A filter such as
`ST_Distance(geometry, …) < 100` states no box, so the scan reads every row group.

Rewrite the filter as one of the five. `EXPLAIN ANALYZE` reports `geoparquet_row_groups_pruned`,
which tells you if the rewrite worked. See
[what the scan skips](/docs/2.1.0/formats/geoparquet).

### My query runs out of memory

Do not collect the whole result. Read batches instead:

```python
import adbc_driver_flightsql.dbapi as flight_sql

conn = flight_sql.connect("grpc+tls://beacon.example.com:32011")
cursor = conn.cursor()
cursor.execute("SELECT * FROM obs")

while (batch := cursor.fetch_record_batch().read_next_batch()) is not None:
    process(batch)
```

On the server, a query can spill to disk. The spill goes to the OS temp area. Put that area on fast
storage with free space. See
[Performance Tuning](/docs/2.1.0/server/performance-tuning).

## Data and storage

### Can two servers share a data directory?

No. A server keeps its state in `tables/beacon.db`, below `BEACON_DATA_DIR`. It holds that file
under an **exclusive lock**, so a second server cannot open it. Run one
[server](/docs/2.1.0/getting-started) and connect every client to it.

### How do I back up or move a server?

Stop the server. Then copy the `tables` folder and the `plugins` folder, below `BEACON_DATA_DIR`.
They hold everything that the server **owns**:

- `tables/beacon.db`: the catalog, the managed table data and the persistent secrets.
- `tables/beacon-auth.json`: the users, the roles and the grants.
- `plugins/`: the installed plugins.

These folders do not hold your data files. The new server must reach the same datasets directory. A
persistent secret also needs the same `BEACON_SECRETS_KEY`. See
[Storage internals](/docs/2.1.0/internals/storage).

### When should I use a managed table instead of an external table?

Use an external table to read data that you already have. Use a managed table when Beacon owns the
rows. A managed table also gives you `INSERT`, `UPDATE` and `DELETE`. For a cached result with a
periodic refresh, use a
[materialized view](/docs/2.1.0/sql/create-materialized-view).

### How do I export a large result?

Ask the server for a file format, such as `"output": { "format": "parquet" }`. The server streams
the file to you, and its memory use stays flat. It also writes CSV, NetCDF, Arrow IPC and ODV. Do
you query the result again? Then keep it on the server as a managed table. See
[Export Query Results](/docs/2.1.0/guides/export-results).

## Server and security

### Do I need to enable SQL on the server?

SQL is **on by default**. The setting is `BEACON_ENABLE_SQL=true`. Set it to `false` to switch off
the raw SQL interface. The JSON query API stays available. This flag does not change Arrow Flight
SQL.

### Anyone can read my data even though I set an admin password

The `BEACON_ADMIN_*` credentials protect the admin UI and the write operations. They do not protect
reads. To control who reads data, set `BEACON_AUTH_ENFORCE=true`. See
[Access Control](/docs/2.1.0/security/access-control).

### My remote table fails with an authentication error

A remote table connects **anonymously** and stores no credentials. The remote server must allow
anonymous Flight SQL access. Set `BEACON_FLIGHT_SQL_ALLOW_ANONYMOUS=true` on the remote server. For
an authenticated connection, use [`ATTACH`](/docs/2.1.0/data-sources/attach). It accepts
a user name and password, a token or a secret.

### My remote table still shows the old columns

Beacon reads the schema of a remote table once, at creation time. Beacon then pins the schema into
the table definition. Drop the remote table and create it again to get the new schema.

### Beacon does not push my `st_*` filter down to the remote

A custom function must exist on **both** sides. Beacon pushes a predicate with a UDF down only if the
remote server has the same function. If not, Beacon runs the predicate locally. Use standard SQL
comparisons in the predicates that must push down.

### Beacon does not find new files automatically

Beacon does not watch storage for changes. It reads no local file system events and no S3 events.
Use a [crawler](/docs/2.1.0/server/crawlers) with a schedule to find new files.

## Clients

### Which Python package do I install?

`beacon-api` is the client. It talks to a running server over HTTP:

```bash
pip install beacon-api
```

See [Python client](/docs/2.1.0/connect/python). For a terminal instead of a notebook, install
[`beacon-datalake-cli`](/docs/2.1.0/connect/cli).

### Can I connect a SQL tool instead?

Yes. The server speaks Arrow Flight SQL and JDBC. See
[DataGrip / JDBC](/docs/2.1.0/connect/datagrip) and
[Python ADBC](/docs/2.1.0/connect/python-adbc).

---

Do you still have a problem? Open an issue on
[GitHub](https://github.com/maris-development/beacon). Or read
[Concepts](/docs/2.1.0/concepts) for the full picture.
