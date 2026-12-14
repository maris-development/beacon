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

Parquet has no format option for a read or a write. The
[table keys](/docs/2.1.0/formats/#table-keys) work on a Parquet table, for example
`use_statistics_pruning`.
