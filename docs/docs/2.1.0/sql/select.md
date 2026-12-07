# SELECT

The examples use the [sample data](/docs/2.1.0/sql/sample-data). Each result comes from that data.

## Basic select

Name the columns that you need. Use `*` for all columns:

```sql
SELECT time, latitude, longitude, temperature
FROM ocean_profiles
LIMIT 3
```

```text
+---------------------+----------+-----------+-------------+
| time                | latitude | longitude | temperature |
+---------------------+----------+-----------+-------------+
| 2024-03-14T10:00:00 | 52.1     | 3.2       | 8.4         |
| 2024-03-14T10:00:00 | 52.1     | 3.2       | 8.1         |
| 2024-06-20T09:30:00 | 52.3     | 3.4       | 15.2        |
+---------------------+----------+-----------+-------------+
```

```sql
SELECT * FROM ocean_profiles LIMIT 100
```

## Expressions and aliases

```sql
SELECT
    time,
    latitude,
    longitude,
    temperature + 273.15 AS temperature_k,
    ROUND(salinity, 0)   AS salinity_psu
FROM ocean_profiles
LIMIT 3
```

```text
+---------------------+----------+-----------+---------------+--------------+
| time                | latitude | longitude | temperature_k | salinity_psu |
+---------------------+----------+-----------+---------------+--------------+
| 2024-03-14T10:00:00 | 52.1     | 3.2       | 281.55        | 35.0         |
| 2024-03-14T10:00:00 | 52.1     | 3.2       | 281.25        | 35.0         |
| 2024-06-20T09:30:00 | 52.3     | 3.4       | 288.35        | 35.0         |
+---------------------+----------+-----------+---------------+--------------+
```

## ORDER BY

```sql
SELECT time, latitude, longitude, temperature
FROM ocean_profiles
ORDER BY time DESC, depth ASC
LIMIT 3
```

```text
+---------------------+----------+-----------+-------------+
| time                | latitude | longitude | temperature |
+---------------------+----------+-----------+-------------+
| 2024-06-28T07:45:00 | 45.5     | -20.1     | 18.9        |
| 2024-06-28T07:45:00 | 45.5     | -20.1     | 11.0        |
| 2024-06-20T09:30:00 | 52.3     | 3.4       | 15.2        |
+---------------------+----------+-----------+-------------+
```

You can sort on a column that the `SELECT` list does not show, such as `depth`.

## LIMIT and OFFSET

`OFFSET` skips rows before `LIMIT` counts them. Sort the rows first, so that each page holds the
same rows:

```sql
SELECT platform_code, time, depth
FROM ocean_profiles
ORDER BY platform_code, time, depth
LIMIT 3 OFFSET 2
```

```text
+---------------+---------------------+-------+
| platform_code | time                | depth |
+---------------+---------------------+-------+
| 6900001       | 2024-06-20T09:30:00 | 5.0   |
| 6900001       | 2024-06-20T09:30:00 | 50.0  |
| 6900002       | 2024-03-02T14:00:00 | 5.0   |
+---------------+---------------------+-------+
```

## DISTINCT

```sql
SELECT DISTINCT platform_code FROM ocean_profiles ORDER BY platform_code
```

```text
+---------------+
| platform_code |
+---------------+
| 6900001       |
| 6900002       |
| 6900003       |
+---------------+
```
