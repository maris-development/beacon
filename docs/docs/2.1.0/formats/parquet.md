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

The [table keys](/docs/2.1.0/formats/#table-keys) also work on a Parquet table, for example
`use_statistics_pruning`.
