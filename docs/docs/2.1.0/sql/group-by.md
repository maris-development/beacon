# GROUP BY

The examples use the [sample data](/docs/2.1.0/sql/sample-data). Each result comes from that data.

`GROUP BY` aggregates the rows into groups:

```sql
SELECT
    DATE_TRUNC('month', time) AS month,
    AVG(temperature)          AS avg_temp,
    MIN(temperature)          AS min_temp,
    MAX(temperature)          AS max_temp,
    COUNT(*)                  AS observations
FROM ocean_profiles
WHERE depth < 10
GROUP BY DATE_TRUNC('month', time)
ORDER BY month
```

```text
+---------------------+-----------+----------+----------+--------------+
| month               | avg_temp  | min_temp | max_temp | observations |
+---------------------+-----------+----------+----------+--------------+
| 2023-11-01T00:00:00 | 16.3      | 16.3     | 16.3     | 1            |
| 2024-03-01T00:00:00 | 8.75      | 8.4      | 9.1      | 2            |
| 2024-06-01T00:00:00 | 15.633333 | 12.8     | 18.9     | 3            |
+---------------------+-----------+----------+----------+--------------+
```

## Group by several columns

```sql
SELECT
    DATE_TRUNC('year', time) AS year,
    FLOOR(latitude / 10) * 10 AS lat_band,
    AVG(temperature) AS avg_temp
FROM ocean_profiles
GROUP BY year, lat_band
ORDER BY year, lat_band
```

```text
+---------------------+----------+----------+
| year                | lat_band | avg_temp |
+---------------------+----------+----------+
| 2023-01-01T00:00:00 | 40.0     | 13.75    |
| 2024-01-01T00:00:00 | 40.0     | 14.95    |
| 2024-01-01T00:00:00 | 50.0     | 10.7     |
+---------------------+----------+----------+
```

`AVG` skips a `NULL`. The 2024 band at 50° has 8 rows, but `AVG` uses the 7 temperatures that
are not `NULL`.

## HAVING

`HAVING` filters the groups after the aggregation. `WHERE` filters the rows before it:

```sql
SELECT
    FLOOR(latitude / 5) * 5 AS lat_bin,
    AVG(temperature)        AS avg_temp,
    COUNT(*)                AS observations
FROM ocean_profiles
GROUP BY lat_bin
HAVING COUNT(*) > 2
ORDER BY lat_bin
```

```text
+---------+----------+--------------+
| lat_bin | avg_temp | observations |
+---------+----------+--------------+
| 45.0    | 14.35    | 4            |
| 50.0    | 10.85    | 4            |
| 55.0    | 10.5     | 4            |
+---------+----------+--------------+
```

## Common aggregate functions

| Function | Description |
| -------- | ----------- |
| `COUNT(*)` | The number of rows in the group |
| `COUNT(col)` | The number of non-null values in the group |
| `SUM(col)` | The sum |
| `AVG(col)` | The mean |
| `MIN(col)` | The minimum |
| `MAX(col)` | The maximum |
| `STDDEV(col)` | The standard deviation |
| `MEDIAN(col)` | The median |

See [Function Reference](/docs/2.1.0/sql/function-reference#aggregate-functions) for the full list.
