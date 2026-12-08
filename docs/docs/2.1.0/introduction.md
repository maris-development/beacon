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

## Query files as tables

A read function opens files as one table. This query reads three NetCDF files with one glob:

```sql
SELECT time, temperature, salinity
FROM read_netcdf(['**/float_*.nc'])
WHERE depth = 5
ORDER BY time LIMIT 5;
```

| time | temperature | salinity |
|---|---|---|
| 2023-11-05 08:00:00 | 16.3 | NULL |
| 2024-03-02 14:00:00 | 9.1 | 35.1 |
| 2024-03-14 10:00:00 | 8.4 | 34.6 |
| 2024-06-11 13:15:00 | 12.8 | 35.0 |
| 2024-06-20 09:30:00 | 15.2 | 34.5 |

Beacon decodes the CF time. One file has no salinity, so its row shows `NULL`. The files are the
[sample data](/docs/2.1.0/sql/sample-data).

## One SQL, every source

One SQL dialect covers every source. A local NetCDF file, a Parquet prefix in S3, a Postgres table
and a table on another Beacon server all read the same way. You join across them in one statement.

```sql
SELECT a.platform, a.temperature, b.station_name
FROM read_netcdf('ctd/**/*.nc') AS a
JOIN remote_wod.stations AS b ON a.platform = b.platform
WHERE a.temperature > 20;
```

<QueryFlow />

For anything you run twice, give the data a name: an external table, a view or a managed table.
See [Concepts](/docs/2.1.0/concepts#catalogs-schemas-and-tables).

## How it fits together

One engine sits between your data and your tools. It reads files, object storage, SQL databases and
other Beacon servers in place. The server adds the network interfaces, the access control and the
admin UI around the engine. BeaconDB is the engine alone, in your process.

<EngineDiagram />

:::info Open source
Beacon uses AGPL-3.0; the clients are Apache-2.0. Find the source here:
[github.com/maris-development/beacon](https://github.com/maris-development/beacon)
:::

## Where to go next

- [Quick Start](/docs/2.1.0/quickstart): deploy a server and run a first query.
- [Getting started with BeaconDB](/docs/2.1.0/beacondb/getting-started): query from Python with no server.
- [Server or BeaconDB?](/docs/2.1.0/server-or-beacondb): choose between the two forms.
- [Concepts](/docs/2.1.0/concepts): the engine, the datasets directory, tables and the `beacon.db` file.
