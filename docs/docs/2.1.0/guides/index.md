---
description: Step-by-step guides for Beacon. Query a NetCDF collection, read data on S3, export results and make a slow query faster.
---

# Guides

These guides are short. Each guide solves one problem from start to end. Each guide also links to
the reference chapters. A note at the top of each guide says if it applies to the Beacon server, to
BeaconDB or to both.

| Guide | What it covers | Applies to |
| --- | --- | --- |
| [Query a File Collection](/docs/2.1.0/guides/query-a-collection) | Make one table from thousands of NetCDF or Parquet files | Server and BeaconDB |
| [Query Data on S3](/docs/2.1.0/guides/query-s3) | Register a table over a bucket for your clients. Public buckets and S3-compatible services | Server and BeaconDB |
| [Export Query Results](/docs/2.1.0/guides/export-results) | Write results to Parquet, CSV, NetCDF, GeoParquet or ODV | Server |
| [Speed Up Slow Queries](/docs/2.1.0/guides/speed-up-queries) | Diagnose with `EXPLAIN`. Then fix with pushdown, file statistics or a materialized view | Server and BeaconDB |
| [Best Practices](/docs/2.1.0/guides/best-practices) | Short do and avoid rules for paths, filters, file layout and credentials | Server and BeaconDB |
| [Write a Plugin](/docs/2.1.0/guides/write-a-plugin) | Add functions, file formats or table types. Then pack, test and release the plugin | Server |

BeaconDB has its own task pages:

| Page | What it covers |
| --- | --- |
| [Read from S3](/docs/2.1.0/beacondb/s3) | Public and private buckets, and tables that stay in the database file |
| [Querying](/docs/2.1.0/beacondb/querying) | Read files, stream large results and write files from Python |
| [Bring data in](/docs/2.1.0/beacondb/data-in) | Use a dataframe as a table, and add rows to a managed table |

New to Beacon? Start with the [Quick Start](/docs/2.1.0/quickstart) for the server, or with
[Getting started with BeaconDB](/docs/2.1.0/beacondb/getting-started). Then read
[How It Works](/docs/2.1.0/how-it-works).
