---
description: Short definitions of the Beacon terms, such as datasets directory, external table, managed table, crawler, super-user, broadcast and beacon.db. Each term links to its full page.
---

# Glossary

Each term has a short definition and a link to its full page. The terms are in A to Z order.

| Term | Definition |
| --- | --- |
| **`ATTACH`** | A statement that shows the whole catalog of a remote Beacon server under a local name. You query each remote table as `name.schema.table`. See [ATTACH](/docs/2.1.0/data-sources/attach). |
| **Attribute column** | A column for one attribute of a NetCDF, HDF5 or Zarr file. A variable attribute becomes `variable.attribute`, such as `"time.units"`. A global attribute becomes `.attribute`. See [Arrays to tables](/docs/2.1.0/arrays-to-tables#attribute-columns). |
| **`beacon.db`** | The one file that holds the state of Beacon: the catalog, the managed tables, the persistent secrets and the file statistics. See [Concepts](/docs/2.1.0/concepts#the-beacon-db-file). |
| **BeaconDB** | Beacon as a Python package. It runs in your process, with no server and no users. See [Server or BeaconDB?](/docs/2.1.0/server-or-beacondb). |
| **Broadcast** | The rule that repeats a variable with fewer dimensions onto the grid. A `lat(lat)` variable repeats once for each `time` and `lon`. See [Arrays to tables](/docs/2.1.0/arrays-to-tables). |
| **Crawler** | A job that finds the datasets under a prefix and registers an external table for each of them. It can run on a schedule. See [Crawlers](/docs/2.1.0/server/crawlers). |
| **Datasets directory** | The storage that Beacon reads by default: a directory that you mount at `/beacon/data/datasets`, or one S3 bucket. A path with no scheme is relative to it. See [The datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). |
| **Dimension** | A named axis of an array file, such as `time`, `depth` or `lat`. The dimensions of the largest variable give the grid. See [Arrays to tables](/docs/2.1.0/arrays-to-tables). |
| **External table** | A named table over data that Beacon does not own: files, a Delta or Iceberg table, or a remote database. Beacon reads the data at query time and copies nothing. See [External tables](/docs/2.1.0/data-sources/external-tables). |
| **File statistics** | The lowest and the highest value of each column in each file of an external table. A query skips the files that cannot match. See [File statistics](/docs/2.1.0/internals/file-statistics). |
| **Glob** | A path with wildcards, such as `ctd/*.nc`. In Beacon, `*` also matches across folders. See [Paths and globs](/docs/2.1.0/sql/paths-and-globs). |
| **Grid** | The dimensions of the variable with the largest data volume. Each row of the result is one point on the grid. See [Arrays to tables](/docs/2.1.0/arrays-to-tables#the-rule). |
| **Managed table** | A table that Beacon owns and stores in `beacon.db`. It takes `INSERT`, `UPDATE` and `DELETE`. See [CREATE TABLE](/docs/2.1.0/sql/managed-tables). |
| **Materialized view** | A view that stores its result as a Parquet file. A query reads the stored result. `REFRESH` runs the query again. See [CREATE MATERIALIZED VIEW](/docs/2.1.0/sql/create-materialized-view). |
| **Plugin** | A package that adds functions, file formats or table types to a running server or to BeaconDB. It is in beta. See [Plugins](/docs/2.1.0/server/plugins). |
| **Read function** | A table function that reads files in a `FROM` clause, such as `read_netcdf('ctd/*.nc')`. You create no table first. See [Table functions](/docs/2.1.0/sql/table-functions). |
| **Remote table** | An external table that points at one table on another Beacon server. Beacon sends filters, joins and aggregates to that server. See [Remote tables](/docs/2.1.0/data-sources/remote-tables). |
| **Secret** | A named credential, such as the keys of an S3 bucket. A statement uses the name, so the keys never show in a query or a log. See [Secrets](/docs/2.1.0/sql/secrets). |
| **Super-user** | The one user that the configuration defines. Only the super-user writes data, runs DDL and manages users and roles. See [Access control](/docs/2.1.0/security/access-control). |
| **View** | A saved `SELECT` statement with a name. Beacon runs the query each time that you use the view. See [CREATE VIEW](/docs/2.1.0/sql/create-view). |

## If you come from another tool

| You know | In Beacon |
| --- | --- |
| A Postgres foreign table | An external table, or a remote table for another Beacon server |
| A Postgres table | A managed table |
| An xarray `Dataset` | One file or one glob in a read function. See [Coming from xarray](/docs/2.1.0/coming-from-xarray). |
| An ERDDAP dataset | An external table. See [Coming from ERDDAP](/docs/2.1.0/coming-from-erddap). |
| A DuckDB `ATTACH` | `ATTACH` of a remote Beacon catalog |
