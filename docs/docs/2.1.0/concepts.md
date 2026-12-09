---
description: The Beacon concepts. The query engine, the beacon.db file, catalogs, tables, formats, secrets and SQL.
---

# Concepts

These concepts apply everywhere in Beacon. Each later chapter shows how one part of the server
exposes them.

## The query engine

Beacon uses **Rust**, **Apache Arrow** and **DataFusion**. Arrow holds columnar data in memory.
DataFusion plans and runs the SQL. The engine filters, projects, joins and aggregates Arrow batches,
then streams the result out. The engine reads columnar formats directly. It can therefore push
filters and projections down into the files that it scans.

## Read files *in place*

Beacon needs no load step. The **reader table functions** open your existing files and expose them as
tables at query time. The files can be local or on S3. The functions include
[`read_parquet`](/docs/2.1.0/sql/table-functions), `read_netcdf`, `read_zarr`,
`read_csv` and `read_hdf5`. Supported formats include NetCDF, Zarr, Parquet, GeoParquet, CSV, ODV
ASCII, GeoTIFF, Arrow IPC and Delta Lake. See
[Supported formats](/docs/2.1.0/server/datasets).

```sql
SELECT time, latitude, longitude, temperature
FROM read_netcdf('ctd/*.nc')
WHERE temperature > 20;
```

## The datasets directory

A server reads its files from the
[datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). This is the directory
that you mount into the server, or the S3 bucket that you connect at startup. **Every path in a
query is relative to the datasets directory.** The same SQL thus runs against a test server and
against the production server:

```sql
SELECT * FROM read_parquet('obs/*.parquet') LIMIT 10;
```

## Catalogs, schemas, and tables

Beacon has a catalog with an information schema. There are several table types. You query all of
them in the same way:

- **Reader table functions**: Beacon reads the files in place. See the section above.
- **External tables**: a named definition over files, Delta tables or a remote SQL database. Use
  `CREATE EXTERNAL TABLE … STORED AS PARQUET LOCATION …`. Remote databases include Postgres, MySQL
  and ODBC sources.
- **Managed tables**: data that Beacon *owns*. Beacon can write to them with `CREATE TABLE … AS …`,
  `INSERT`, `UPDATE` and `DELETE`. Lance holds the data.
- **Views** and **materialized views**: saved queries.
- **Remote tables and catalogs**: tables on *another* Beacon. Beacon reaches them over Flight SQL and
  pushes filters, joins and aggregates down. See
  [`ATTACH`](/docs/2.1.0/sql/remote-tables).

A path in a read function suits an ad-hoc query. For anything you run twice, give the data a name:

| Kind | What it is | Beacon stores |
|---|---|---|
| [External table](/docs/2.1.0/data-sources/external-tables) | A name over files in the datasets directory or in another bucket | The definition |
| [View](/docs/2.1.0/sql/create-view) | A saved query | The definition |
| [Materialized view](/docs/2.1.0/sql/create-materialized-view) | A saved query, with its result kept and refreshed | The definition and the rows |
| [Managed table](/docs/2.1.0/sql/managed-tables) | A table Beacon owns and writes | The rows |

```sql
CREATE EXTERNAL TABLE obs STORED AS PARQUET LOCATION 'obs/**/*.parquet';
CREATE VIEW warm AS SELECT * FROM obs WHERE temperature > 20;
CREATE MATERIALIZED VIEW warm_cached AS SELECT * FROM obs WHERE temperature > 20;
CREATE TABLE curated AS SELECT * FROM obs WHERE qc_flag = 1;
```

Only a managed table accepts `INSERT`, `UPDATE` and `DELETE`. The other three read from files that
stay exactly as they are.

## The `beacon.db` file

Beacon holds its state in one file, `beacon.db`. The file holds everything that Beacon *owns*: its
catalog and its managed data. The file *references* everything else: files on disk or S3, remote
databases and remote Beacon servers. The file is one portable container, a redb object store. Copy
the file and the owned state goes with it. See
[Storage internals](/docs/2.1.0/internals/storage).

## Secrets

Beacon holds the credentials for another Beacon server as a named **secret**. Use `CREATE SECRET`,
then name it in [`ATTACH`](/docs/2.1.0/data-sources/attach). A storage secret holds the
credentials of a bucket that a path names with a scheme, such as `s3://other-bucket/`. Beacon
encrypts a persistent secret into the `beacon.db` file. See [Secrets](/docs/2.1.0/sql/secrets).

The [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory) takes no secret. A server reads it from one place, local or one bucket, chosen
at startup from [configuration](/docs/2.1.0/server/configuration).

A server can also serve tables from other buckets. A super-user creates a storage secret and an
external table for each bucket. Clients then query the tables by name. See
[Read another bucket](/docs/2.1.0/data-sources/object-storage#read-another-bucket).

## SQL and JSON

You can write every query in **SQL**. The server also accepts an equal **JSON** query form over its
HTTP API. The web UI and the SDKs send this payload. Both forms compile to the same plan. See the
[SQL reference](/docs/2.1.0/sql/) and the
[querying guide](/docs/2.1.0/api/querying/).

## Auth

Beacon has role-based access control with users, roles and grants. It controls who reads which
table and which path. Grants deny first: a deny always wins over a grant. The server keeps the
users, roles and grants in a second file, `beacon-auth.json`, next to `beacon.db`. See
[Access Control](/docs/2.1.0/security/access-control).
