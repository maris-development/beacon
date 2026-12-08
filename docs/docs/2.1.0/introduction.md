---
description: Beacon is a query engine for scientific data, in two forms. The Beacon server lets many clients query NetCDF, Zarr, Parquet, GeoTIFF and more in place. BeaconDB runs the same engine inside a Python process.
---

# Introduction

Beacon is a query engine for scientific data. It reads NetCDF, Zarr, Parquet, CSV, ODV, GeoTIFF and
more. There is no import step. There is no conversion into a proprietary format. Beacon reads the
files *in place*. It uses Rust, [Apache Arrow](https://arrow.apache.org/) and
[DataFusion](https://datafusion.apache.org/).

Beacon comes in two forms:

- The **Beacon server**. You run one server over an archive, and everyone who needs that data
  queries it with SQL.
- **BeaconDB** <Badge type="warning" text="beta" />. The same engine runs inside your Python
  process, as the `beacondb` package. You start no server.

Both forms read the same formats and run the same SQL. See
[Server or BeaconDB?](/docs/2.1.0/server-or-beacondb) to choose.

Many clients reach one server at the same time. A client is a notebook, a portal, a dashboard, a BI
tool or a terminal. All clients share one catalog, one set of paths and one set of
[grants](/docs/2.1.0/security/access-control). You therefore decide in one place what each user
may read. File copies no longer decide it.

The server solves one problem. An institution holds an archive. Many people need parts of it.
Nobody needs to download the whole archive.

New here? Go to the **[Quick Start](/docs/2.1.0/quickstart)** for the server, or to
**[Getting started with BeaconDB](/docs/2.1.0/beacondb/getting-started)**. Each takes a few
minutes.

## How it fits together

One engine sits between your data and your tools. It reads files, object storage, SQL databases and
other Beacon servers in place. You query all of them with the same SQL. The server adds the
network interfaces, the access control and the admin UI around the engine. BeaconDB is the engine
alone, in your process.

<EngineDiagram />

The rest of this page describes the server. For the Python package, see
[BeaconDB](/docs/2.1.0/beacondb/).

:::info Open source
Beacon uses AGPL-3.0; the clients are Apache-2.0. Find the source here:
[github.com/maris-development/beacon](https://github.com/maris-development/beacon)
:::

## Where the data is

A server reads data from two kinds of places.

**The [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory).** This is the directory that you mount into the server, or the S3 bucket that you connect at startup. **Every path
in a query is relative to the datasets directory**, so the same SQL runs against a test server and
against the production one:

```sql
SELECT * FROM read_parquet('obs/*.parquet') LIMIT 10;
```

**S3 buckets.** A super-user registers an external table over the files in a bucket. Clients query
that table by name. They never name the bucket and never hold its credentials. One server can thus
serve tables from many buckets:

```sql
CREATE EXTERNAL TABLE obs STORED AS PARQUET LOCATION 's3://my-bucket/obs/**/*.parquet';
```

See [Query Data on S3](/docs/2.1.0/guides/query-s3) for the steps. An operator can also put
the whole datasets directory on one bucket. See
[Object Storage](/docs/2.1.0/data-sources/object-storage).

## Four ways to name data

Reading files by path suits an ad-hoc query. For anything you run twice, give it a name. Beacon has
four kinds, and you query all of them the same way:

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

## What Beacon owns

Beacon reads most data in place. It does own some state, and most of that state lives in one
`beacon.db` file:

- **The catalog.** Every external table, view and materialized view definition above.
- **Managed table rows.** The only data Beacon holds itself.
- **Persistent secrets.** Credentials for other buckets and for other Beacon servers, encrypted
  at rest. See [CREATE SECRET](/docs/2.1.0/sql/secrets).

The server keeps the **users, roles and grants** in a second file, `beacon-auth.json`, next to
`beacon.db`. See [Access Control](/docs/2.1.0/security/access-control).

Everything else stays where it is. Beacon never copies your source files. See
[Storage internals](/docs/2.1.0/internals/storage).

## One SQL, every source

One SQL dialect covers every source. A local NetCDF file, a Parquet prefix in S3, a Postgres table
and a table on another Beacon server all read the same way. You join across them in one statement.

```sql
SELECT a.platform, a.temperature, b.station_name
FROM read_netcdf('ctd/**/*.nc') AS a
JOIN remote_wod.stations AS b ON a.platform = b.platform
WHERE a.temperature > 20;
```

Read the [SQL reference](/docs/2.1.0/sql/) for the full dialect.

<QueryFlow />

## Where to go next

**Run a server**

| You want to… | Read |
|---|---|
| Deploy one with Docker | [Getting Started](/docs/2.1.0/getting-started) |
| Set ports, storage and limits | [Configuration](/docs/2.1.0/server/configuration) |
| Register your data as tables | [Server Setup](/docs/2.1.0/server/) |
| Decide who may read what | [Access Control](/docs/2.1.0/security/access-control) |
| Make a slow query fast | [Performance Tuning](/docs/2.1.0/server/performance-tuning) |

**Query a server**

| You want to… | Read |
|---|---|
| Run your first query against a live server | [Quick Start](/docs/2.1.0/quickstart) |
| Query from Python | [Python SDK](/docs/2.1.0/connect/python) |
| Understand how a file becomes rows | [Arrays to tables](/docs/2.1.0/arrays-to-tables) |
| Replace an xarray loop with SQL | [Coming from xarray](/docs/2.1.0/coming-from-xarray) |
| See which formats support what | [File formats](/docs/2.1.0/formats/) |
| Query the server of another institution | [ATTACH](/docs/2.1.0/data-sources/attach) |

**Use BeaconDB**

| You want to… | Read |
|---|---|
| Choose between the server and BeaconDB | [Server or BeaconDB?](/docs/2.1.0/server-or-beacondb) |
| Install the package and run a query | [Getting started with BeaconDB](/docs/2.1.0/beacondb/getting-started) |
| Read a bucket from Python | [Read from S3](/docs/2.1.0/beacondb/s3) |

See [Concepts](/docs/2.1.0/concepts) for the engine, the `beacon.db` file, catalogs and tables.
