---
description: SUMMARIZE profiles a table or a query. It returns one row per column with the minimum, maximum, distinct count, average and null share.
---

# SUMMARIZE

`SUMMARIZE` profiles a table or a query. It returns **one row for each column**. Run it first on a
new dataset. The examples use the [sample data](/docs/2.1.0/sql/sample-data).

```sql
SUMMARIZE ocean_profiles;
```

```text
+---------------+---------------+---------------------+---------------------+----------+-----------+------------+-------+-----------------+
| column_name   | column_type   | min                 | max                 | distinct | avg       | std        | count | null_percentage |
+---------------+---------------+---------------------+---------------------+----------+-----------+------------+-------+-----------------+
| platform_code | Utf8          | 6900001             | 6900003             | 3        | NULL      | NULL       | 12    | 0.0             |
| time          | Timestamp(ns) | 2023-11-05T08:00:00 | 2024-06-28T07:45:00 | 6        | NULL      | NULL       | 12    | 0.0             |
| latitude      | Float64       | 45.2                | 57.6                | 6        | 51.683333 | 5.196298   | 12    | 0.0             |
| longitude     | Float64       | -20.4               | 3.4                 | 6        | -7.383333 | 10.171156  | 12    | 0.0             |
| depth         | Float64       | 5.0                 | 500.0               | 4        | 127.5     | 188.311879 | 12    | 0.0             |
| temperature   | Float64       | 8.1                 | 18.9                | 11       | 12.027273 | 3.479106   | 11    | 8.333333        |
| salinity      | Float64       | 34.5                | 35.9                | 10       | 35.183333 | 0.476413   | 12    | 0.0             |
| quality_flag  | Int32         | 1                   | 9                   | 3        | 1.75      | 2.301185   | 12    | 0.0             |
+---------------+---------------+---------------------+---------------------+----------+-----------+------------+-------+-----------------+
```

Beacon returns the columns in the order of the source.

## Forms

```sql
SUMMARIZE ocean_profiles;                                      -- a table
SUMMARIZE public.ocean_profiles;                               -- schema-qualified
SUMMARIZE SELECT depth FROM ocean_profiles WHERE depth > 5;    -- any query
SUMMARIZE (SELECT * FROM read_parquet('obs/*.parquet'));       -- a query in brackets
```

A query profiles only its own columns and rows:

```sql
SUMMARIZE SELECT depth FROM ocean_profiles WHERE depth > 5;
```

```text
+-------------+-------------+------+-------+----------+-------+------------+-------+-----------------+
| column_name | column_type | min  | max   | distinct | avg   | std        | count | null_percentage |
+-------------+-------------+------+-------+----------+-------+------------+-------+-----------------+
| depth       | Float64     | 50.0 | 500.0 | 3        | 250.0 | 204.939015 | 6     | 0.0             |
+-------------+-------------+------+-------+----------+-------+------------+-------+-----------------+
```

::: warning A table function needs a query
`SUMMARIZE` takes a **name** or a **query**. A bare
[table function](/docs/2.1.0/sql/table-functions) is neither, so this does not parse:

```sql
SUMMARIZE read_netcdf('ctd/*.nc');   -- error
```

```text
Error during planning: a request holds one SQL statement; found `(` at Line: 1, Column: 22 after it
```

Wrap it in a query instead:

```sql
SUMMARIZE (SELECT temperature FROM read_netcdf('ctd/*.nc'));
```

```text
+-------------+-------------+-----+------+----------+------+----------+-------+-----------------+
| column_name | column_type | min | max  | distinct | avg  | std      | count | null_percentage |
+-------------+-------------+-----+------+----------+------+----------+-------+-----------------+
| temperature | Float64     | 8.1 | 15.2 | 7        | 10.7 | 2.629322 | 7     | 12.5            |
+-------------+-------------+-----+------+----------+------+----------+-------+-----------------+
```
:::

## What each column means

- **min / max**: for columns with an order, such as numbers, strings and timestamps. Beacon returns them as text.
- **distinct**: the exact number of distinct non-null values.
- **avg / std**: for numeric columns only. Other columns get `NULL`.
- **count**: the number of non-null values.
- **null_percentage**: the share of `NULL` values, from `0` to `100`.

## Notes

`SUMMARIZE` becomes an ordinary aggregate query with one pass. It therefore works on a
read-only connection. It needs no special
privileges. It scans the source once.
