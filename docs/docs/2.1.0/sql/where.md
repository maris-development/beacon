# WHERE

The examples use the [sample data](/docs/2.1.0/sql/sample-data). Each result comes from that data.

Add a `WHERE` clause after `FROM` to filter the rows:

```sql
SELECT *
FROM ocean_profiles
WHERE latitude  BETWEEN 50 AND 60
  AND longitude BETWEEN -10 AND 10
  AND time >= '2024-01-01'
  AND temperature IS NOT NULL
ORDER BY platform_code, time, depth
```

```text
+---------------+---------------------+----------+-----------+-------+-------------+----------+--------------+
| platform_code | time                | latitude | longitude | depth | temperature | salinity | quality_flag |
+---------------+---------------------+----------+-----------+-------+-------------+----------+--------------+
| 6900001       | 2024-03-14T10:00:00 | 52.1     | 3.2       | 5.0   | 8.4         | 34.6     | 1            |
| 6900001       | 2024-03-14T10:00:00 | 52.1     | 3.2       | 50.0  | 8.1         | 34.8     | 1            |
| 6900001       | 2024-06-20T09:30:00 | 52.3     | 3.4       | 5.0   | 15.2        | 34.5     | 1            |
| 6900001       | 2024-06-20T09:30:00 | 52.3     | 3.4       | 50.0  | 11.7        | 34.7     | 2            |
| 6900002       | 2024-03-02T14:00:00 | 57.4     | -5.1      | 5.0   | 9.1         | 35.1     | 1            |
| 6900002       | 2024-03-02T14:00:00 | 57.4     | -5.1      | 200.0 | 9.6         | 35.3     | 1            |
| 6900002       | 2024-06-11T13:15:00 | 57.6     | -5.3      | 5.0   | 12.8        | 35.0     | 1            |
+---------------+---------------------+----------+-----------+-------+-------------+----------+--------------+
```

Float `6900003` is at longitude -20, so the filter drops it. The filter also drops the row with a
`NULL` temperature.

## Comparison operators

`=`, `!=`, `<`, `>`, `<=` and `>=` work on numbers, strings and timestamps:

```sql
WHERE quality_flag = 1
WHERE depth <= 200
WHERE time > '2024-01-01'
```

## BETWEEN

`BETWEEN` includes both limits:

```sql
WHERE depth BETWEEN 0 AND 200
WHERE time BETWEEN '2024-01-01' AND '2024-12-31'
WHERE latitude BETWEEN -60 AND 60
```

## IN

`IN` matches a value against a list:

```sql
SELECT platform_code, time, depth, quality_flag
FROM ocean_profiles
WHERE quality_flag IN (2, 9)
ORDER BY time
```

```text
+---------------+---------------------+-------+--------------+
| platform_code | time                | depth | quality_flag |
+---------------+---------------------+-------+--------------+
| 6900002       | 2024-06-11T13:15:00 | 200.0 | 9            |
| 6900001       | 2024-06-20T09:30:00 | 50.0  | 2            |
+---------------+---------------------+-------+--------------+
```

```sql
WHERE platform_code IN ('6900001', '6900002', '6900003')
```

## LIKE

`LIKE` matches a pattern. `%` matches any number of characters. `_` matches one character:

```sql
SELECT platform_code, platform_name
FROM platform_metadata
WHERE platform_name LIKE '%float'
ORDER BY platform_code
```

```text
+---------------+-----------------+
| platform_code | platform_name   |
+---------------+-----------------+
| 6900001       | North Sea float |
| 6900002       | Hebrides float  |
+---------------+-----------------+
```

```sql
WHERE platform_code LIKE '69000__'
```

## IS NULL / IS NOT NULL

A comparison with `NULL` is never true. Use `IS NULL` to find the missing values:

```sql
SELECT platform_code, time, depth, temperature, quality_flag
FROM ocean_profiles
WHERE temperature IS NULL
```

```text
+---------------+---------------------+-------+-------------+--------------+
| platform_code | time                | depth | temperature | quality_flag |
+---------------+---------------------+-------+-------------+--------------+
| 6900002       | 2024-06-11T13:15:00 | 200.0 | NULL        | 9            |
+---------------+---------------------+-------+-------------+--------------+
```

```sql
WHERE temperature IS NOT NULL
```

## AND / OR / NOT

Combine conditions with the logical operators:

```sql
SELECT platform_code, depth, temperature
FROM ocean_profiles
WHERE temperature < 9 OR depth > 400
ORDER BY platform_code, depth, temperature
```

```text
+---------------+-------+-------------+
| platform_code | depth | temperature |
+---------------+-------+-------------+
| 6900001       | 5.0   | 8.4         |
| 6900001       | 50.0  | 8.1         |
| 6900003       | 500.0 | 11.0        |
| 6900003       | 500.0 | 11.2        |
+---------------+-------+-------------+
```

```sql
WHERE temperature > 0 AND salinity > 30

WHERE NOT (quality_flag = 9)

WHERE depth BETWEEN 0 AND 200
  AND (temperature IS NOT NULL OR salinity IS NOT NULL)
```

## Date and time filters

Compare a timestamp with a string such as `'2024-06-01'`. Beacon reads the string as a timestamp:

```sql
SELECT platform_code, time
FROM ocean_profiles
WHERE DATE_TRUNC('month', time) = '2024-06-01'
  AND depth = 5
ORDER BY time
```

```text
+---------------+---------------------+
| platform_code | time                |
+---------------+---------------------+
| 6900002       | 2024-06-11T13:15:00 |
| 6900001       | 2024-06-20T09:30:00 |
| 6900003       | 2024-06-28T07:45:00 |
+---------------+---------------------+
```

```sql
WHERE time >= '2024-01-01'

WHERE time BETWEEN '2024-01-01' AND '2024-12-31'
```
