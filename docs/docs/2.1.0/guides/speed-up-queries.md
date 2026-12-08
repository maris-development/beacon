---
description: Diagnose a slow Beacon query with EXPLAIN. Then fix it with pushdown, a better file layout, file statistics, a materialized view or a managed table.
---

# Speed Up Slow Queries

::: info Applies to: Beacon server and BeaconDB
Steps 1 to 6 are SQL and apply to both. Step 7 and the server-side tuning apply to the server
only. In BeaconDB, read a large result in batches with
[`record_batch()`](/docs/2.1.0/beacondb/querying#stream-large-results).
:::

A slow query usually reads more bytes than necessary. Help the engine to skip data. A faster read is
not the answer.

## 1. Find the cause

Run `EXPLAIN` first. It shows what the planner pushes down into the scan:

```sql
EXPLAIN SELECT count(*) FROM read_parquet('obs/*.parquet') WHERE depth < 50;
```

Look for the filter and the column list at the scan node. A predicate *above* the scan runs after
the read. Such a predicate prunes nothing.

## 2. Read fewer columns

`SELECT *` on a file with hundreds of variables decodes hundreds of columns. Name only the columns
that you need. Projection pushdown then does the rest:

```sql
-- reads a handful of columns instead of everything
SELECT time, latitude, temperature FROM read_netcdf('ctd/**/*.nc');
```

This helps most on a wide scientific file. It also helps on object storage, because each extra
column adds network traffic.

::: details A measured example
The test collection has 120 Parquet files, one for each day of 2024 from January 1. Each file has
20,000 rows and 44 columns: `time`, `depth`, `temperature`, `salinity` and 40 other columns. Both
queries read the 20,000 rows of 1 March, with BeaconDB 2.1.0-rc.4 on a local SSD:

```sql
SELECT * FROM obs WHERE time >= '2024-03-01' AND time < '2024-03-02';
SELECT time, temperature FROM obs WHERE time >= '2024-03-01' AND time < '2024-03-02';
```

| Query | `bytes_scanned` | Median time of 7 runs |
| --- | --- | --- |
| `SELECT *` | 8.66 M | 158 ms |
| `SELECT time, temperature` | 360.2 K | 71 ms |

The two named columns read 24 times fewer bytes. `bytes_scanned` comes from `EXPLAIN ANALYZE`.
:::

## 3. Filter on the columns that prune

A filter on a coordinate column lets a reader skip row groups, chunks and whole files. The
coordinate columns are time, depth, latitude and longitude:

```sql
SELECT time, temperature
FROM read_zarr('sst/*/zarr.json')
WHERE time >= '2024-01-01' AND time < '2024-02-01';
```

Use a plain comparison on a raw column. A predicate inside a function that the reader cannot
interpret runs after the read. It therefore prunes nothing.

## 4. Fix the layout

- **Partition** the files Hive-style, for example `year=2024/month=01/`. Declare the partition
  columns with `PARTITIONED BY`. Beacon then skips whole directories. See
  [`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).
- **Do not use very many small files.** The cost of each file dominates. A merge into fewer files
  helps more than any change to a query.
- **Use a cloud-optimized format** for data on object storage. See
  [Query Data on S3](/docs/2.1.0/guides/query-s3).

## 5. Prune files with statistics

Do you query a large collection often? Then turn on
[file statistics](/docs/2.1.0/internals/file-statistics) for its external table. Beacon records
the value range of each column in each file. A query then skips the files that cannot match its
`WHERE` clause.

```sql
CREATE EXTERNAL TABLE obs
STORED AS PARQUET
LOCATION 'obs/**/*.parquet'
OPTIONS ('use_statistics_pruning' 'true');
```

::: details A measured example
The test collection is the one of step 2: 120 daily Parquet files. `obs_plain` is the same table
without `use_statistics_pruning`. The query reads one day:

```sql
EXPLAIN ANALYZE
SELECT count(*) AS n, avg(temperature) AS avg_temp
FROM obs
WHERE time >= '2024-03-01' AND time < '2024-03-02';
```

These are the metrics of the scan node, from BeaconDB 2.1.0-rc.4 on a local SSD:

| Metric | `obs_plain` | `obs`, with statistics |
| --- | --- | --- |
| `statistics_files_considered` | none | 120 |
| `statistics_files_pruned` | none | 119 |
| `row_groups_pruned_statistics` | 120 total → 1 matched | 1 total → 1 matched |
| `files_opened` | 143 | 24 |
| `bytes_scanned` | 360.2 K | 360.2 K |

Without statistics, Beacon reads the footer of each of the 120 files to find the one file that
matches. `files_opened` counts byte ranges, so it is higher than the file count. With statistics,
Beacon drops 119 files before it opens one. It reads only one footer.

The data bytes are the same, and on this local SSD the median time of 7 runs is the same too:
72 ms and 71 ms. The gain grows with the cost of each file open. On object storage, each footer
read is at least one request.
:::

## 6. Compute once, query many times

Does the same expensive aggregate run often? Then compute it once.

A [materialized view](/docs/2.1.0/sql/create-materialized-view) caches the result. You
refresh it on demand:

```sql
CREATE MATERIALIZED VIEW monthly_means AS
SELECT date_trunc('month', time) AS month, avg(temperature) AS t
FROM read_netcdf('ctd/**/*.nc')
GROUP BY 1;

REFRESH MATERIALIZED VIEW monthly_means;
```

Use a [managed table](/docs/2.1.0/internals/storage) for a working subset
that you also change:

```sql
CREATE TABLE hot_profiles AS
SELECT * FROM read_netcdf('ctd/**/*.nc') WHERE temperature > 25;
```

## 7. Stream instead of collect

A query can plan fast but return slowly. The client then holds too much data. Read batches instead
of the whole result:

```python
from beacon_api import Client

client = Client("https://beacon.example.com")
reader = client.sql_query("SELECT * FROM obs").execute_streaming()

for batch in reader:   # each batch is a pyarrow.RecordBatch
    process(batch)
```

`execute_streaming()` is in the [Python SDK](/docs/2.1.0/connect/python)
(`pip install beacon-api`). It returns a `pyarrow.RecordBatchStreamReader`. The reader gets the
batches from the server one at a time, so the memory of the client stays small.

See [Export Query Results](/docs/2.1.0/guides/export-results).

## Server-side tuning

The server adds more settings. They cover concurrency, memory, disk spill, reader caches and
object store listings.
[Performance Tuning](/docs/2.1.0/server/performance-tuning) documents them.
