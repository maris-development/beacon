---
description: Short rules for fast and correct Beacon queries. Use a glob with the file extension, name the columns, filter on raw coordinates, avoid many small files and turn on file statistics.
---

# Best practices

Each rule is short and links to the page with the details. The rules apply to the server and to
BeaconDB.

## Paths

**Use a glob with the file extension.** Write `'ctd/*.nc'`, not `'ctd/'`. A folder reads each file
under it. One file of a different type, such as a `notes.txt`, then stops the query. See
[Paths and globs](/docs/2.1.0/sql/paths-and-globs).

**Remember that `*` crosses folders.** `'obs/*.parquet'` also reads `obs/2024/a.parquet`. To read
one folder only, name a pattern that the deeper files do not match, or give a list. See
[Paths and globs](/docs/2.1.0/sql/paths-and-globs#example).

**Grant `**` for the files that a glob reads.** In a grant, `*` stays in one folder. A grant on
`obs/*` therefore does not cover a read of `obs/*.parquet` that reaches `obs/2024/a.parquet`. See
[Access control](/docs/2.1.0/security/access-control#how-beacon-checks-a-read).

## Columns and filters

**Name the columns that you need.** `SELECT *` on a NetCDF file also returns one column for each
attribute. A file with 200 variables can give about 600 columns. See
[Arrays to tables](/docs/2.1.0/arrays-to-tables#attribute-columns).

**Filter on a raw coordinate column.** Write `WHERE time >= '2024-01-01'`. Avoid a function around
the column, such as `WHERE date_trunc('year', time) = '2024-01-01'`. A reader cannot use that
filter to skip data. See [Speed up slow queries](/docs/2.1.0/guides/speed-up-queries#_3-filter-on-the-columns-that-prune).

**Count a column of the file on NetCDF.** `count(*)` with no other column gives an error. Use a
column that spans the grid, such as `count(temperature)`. See
[Arrays to tables](/docs/2.1.0/arrays-to-tables#a-projection-can-change-the-row-count).

**Sort before you page.** A query with no `ORDER BY` can return its rows in a different order each
time. `LIMIT` and `OFFSET` then give different pages. See
[SELECT](/docs/2.1.0/sql/select#limit-and-offset).

## File layout

**Avoid very many small files.** The cost of each file dominates. A merge into fewer, larger files
helps more than a change to a query. See
[Speed up slow queries](/docs/2.1.0/guides/speed-up-queries#_4-fix-the-layout).

**Store codes as text.** A CSV reader infers the column types. A code with only digits, such as
`6900001`, becomes a number, and it loses its leading zeros. Use Parquet, or check the types with
`read_csv_schema`. See [CSV](/docs/2.1.0/formats/csv).

**Use a cloud-optimized format on object storage.** Each read on S3 is a network request. See
[Query data on S3](/docs/2.1.0/guides/query-s3).

## Repeated queries

**Turn on file statistics for a large collection.** Set `use_statistics_pruning` on the external
table. A query then skips the files whose value ranges cannot match. See
[File statistics](/docs/2.1.0/internals/file-statistics).

**Compute an expensive aggregate once.** Use a materialized view, and run `REFRESH` when the data
changes. See [CREATE MATERIALIZED VIEW](/docs/2.1.0/sql/create-materialized-view).

**Read a large result in batches.** Do not collect millions of rows in the client. See
[Speed up slow queries](/docs/2.1.0/guides/speed-up-queries#_7-stream-instead-of-collect).

## Credentials

**Give credentials with a secret.** Create a [secret](/docs/2.1.0/sql/secrets) for each bucket.
The keys then never show in a query, a view definition or a log.
