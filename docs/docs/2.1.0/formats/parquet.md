---
description: Read Parquet files with read_parquet() or an external table, and write them with COPY TO.
---

# Parquet

Parquet stores data by column. Beacon reads `.parquet` files with full column pruning and predicate
pushdown, and it writes Parquet files. Beacon reads the files of DuckDB, Spark, pandas and similar
tools.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_parquet` | `PARQUET` | Yes |

## Read with a table function

```sql
SELECT * FROM read_parquet('obs/**/*.parquet') LIMIT 100;
```

See [`read_parquet`](/docs/2.1.0/sql/table-functions#read-parquet). This query reads
`obs/profiles.parquet` of the [sample data](/docs/2.1.0/sql/sample-data):

```sql
SELECT platform_code, time, depth, temperature
FROM read_parquet('obs/**/*.parquet')
ORDER BY platform_code, time, depth
LIMIT 3;
```

```text
+---------------+---------------------+-------+-------------+
| platform_code | time                | depth | temperature |
+---------------+---------------------+-------+-------------+
| 6900001       | 2024-03-14T10:00:00 | 5.0   | 8.4         |
| 6900001       | 2024-03-14T10:00:00 | 50.0  | 8.1         |
| 6900001       | 2024-06-20T09:30:00 | 5.0   | 15.2        |
+---------------+---------------------+-------+-------------+
```

Parquet keeps the column types of the writer, so `platform_code` stays text.

## As an external table

```sql
CREATE EXTERNAL TABLE obs
STORED AS PARQUET
LOCATION 'obs/**/*.parquet';
```

In a glob, `*` also crosses folders. See [Paths and globs](/docs/2.1.0/sql/paths-and-globs).
Hive-style folders such as `year=2024/` work with
`PARTITIONED BY`. See [Options](#options) and
[`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write with COPY TO

```sql
COPY (SELECT * FROM obs WHERE depth < 100)
TO 'exports/obs_top.parquet'
STORED AS PARQUET;
```

See [`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

Set a read option in `CREATE EXTERNAL TABLE ... OPTIONS (...)`. Parquet has no write option.

| Option | Use | Values | Default | What it does |
| --- | --- | --- | --- | --- |
| `force_view_types` | Read | `true`, `false` | Not set | Read string and binary columns as view types. |
| `pushdown_filters` | Read | `true`, `false` | `true` | Apply the filters of a query while Beacon decodes the file. |
| `row_group_read_ahead` | Read | `true`, `false` | `false` | Request the next row groups of a file while Beacon decodes the current row group. |
| `lead_column_read_ahead` | Read | `true`, `false` | `true` | With the read-ahead, read the columns after a filter ahead only while the filter keeps rows in at least half of the row groups. |

A view type points to the data in the file and does not copy each value:

- Not set: a `large_string` column, as pandas writes it, reads as `Utf8View`. Each other column
  keeps its type.
- `true`: each string column reads as `Utf8View`, and each binary column as `BinaryView`. A scan or a
  filter on strings gets faster. A group by on a string column with many values can get slower.
- `false`: each column keeps its type, also `LargeUtf8`.

```sql
CREATE EXTERNAL TABLE obs
STORED AS PARQUET
LOCATION 'obs/**/*.parquet'
OPTIONS ('force_view_types' 'true');
```

With `pushdown_filters`, Beacon decodes the filter columns first. It decodes the other columns
only for the rows that pass. This makes a selective filter faster. A filter that keeps most rows
can become slower, so turn it off for such a table:

```sql
CREATE EXTERNAL TABLE obs
STORED AS PARQUET
LOCATION 'obs/**/*.parquet'
OPTIONS ('pushdown_filters' 'false');
```

Set `row_group_read_ahead` to `true` for files in a remote store, such as S3. Each request to the
store waits for one round trip. With the read-ahead, each partition of the scan has up to 8 row
groups and 64 MiB of requests in flight. Beacon does not know which row groups the scan skips, so
it reads ahead fewer row groups when the scan skips some. A column that the scan reads page by
page is not read ahead. On local files, keep the default: the read-ahead gives no gain there.

With `lead_column_read_ahead`, Beacon always reads the filter columns ahead. It reads the other
columns ahead only while the filter keeps rows in at least half of the row groups. Set it to
`false` when the filter keeps rows in most row groups. Beacon then reads all columns ahead.

```sql
CREATE EXTERNAL TABLE obs
STORED AS PARQUET
LOCATION 's3://bucket/obs/**/*.parquet'
OPTIONS ('row_group_read_ahead' 'true', 'lead_column_read_ahead' 'false');
```

The [table keys](/docs/2.1.0/formats/#table-keys) also work on a Parquet table, for example
`use_statistics_pruning`.
