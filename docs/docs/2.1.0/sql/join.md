# JOIN

The examples use the [sample data](/docs/2.1.0/sql/sample-data). Each result comes from that data.

A join combines the rows of two tables. A condition matches the rows:

```sql
SELECT p.time, p.latitude, p.longitude, p.temperature, m.platform_name
FROM ocean_profiles p
JOIN platform_metadata m ON p.platform_code = m.platform_code
WHERE p.time >= '2024-06-01'
ORDER BY p.time, p.depth
```

```text
+---------------------+----------+-----------+-------------+-----------------+
| time                | latitude | longitude | temperature | platform_name   |
+---------------------+----------+-----------+-------------+-----------------+
| 2024-06-11T13:15:00 | 57.6     | -5.3      | 12.8        | Hebrides float  |
| 2024-06-11T13:15:00 | 57.6     | -5.3      | NULL        | Hebrides float  |
| 2024-06-20T09:30:00 | 52.3     | 3.4       | 15.2        | North Sea float |
| 2024-06-20T09:30:00 | 52.3     | 3.4       | 11.7        | North Sea float |
+---------------------+----------+-----------+-------------+-----------------+
```

## INNER JOIN

An inner join returns only the rows that match in both tables. `JOIN` and `INNER JOIN` do the same:

```sql
SELECT p.time, p.temperature, m.platform_name
FROM ocean_profiles p
INNER JOIN platform_metadata m ON p.platform_code = m.platform_code
WHERE p.depth = 5
ORDER BY p.time
```

```text
+---------------------+-------------+-----------------+
| time                | temperature | platform_name   |
+---------------------+-------------+-----------------+
| 2024-03-02T14:00:00 | 9.1         | Hebrides float  |
| 2024-03-14T10:00:00 | 8.4         | North Sea float |
| 2024-06-11T13:15:00 | 12.8        | Hebrides float  |
| 2024-06-20T09:30:00 | 15.2        | North Sea float |
+---------------------+-------------+-----------------+
```

Float `6900003` has no row in `platform_metadata`, so the inner join drops it.

## LEFT JOIN

A left join returns every row of the left table. A row without a match gets `NULL` in the right columns:

```sql
SELECT p.time, p.temperature, m.platform_name
FROM ocean_profiles p
LEFT JOIN platform_metadata m ON p.platform_code = m.platform_code
WHERE p.depth = 5
ORDER BY p.time
```

```text
+---------------------+-------------+-----------------+
| time                | temperature | platform_name   |
+---------------------+-------------+-----------------+
| 2023-11-05T08:00:00 | 16.3        | NULL            |
| 2024-03-02T14:00:00 | 9.1         | Hebrides float  |
| 2024-03-14T10:00:00 | 8.4         | North Sea float |
| 2024-06-11T13:15:00 | 12.8        | Hebrides float  |
| 2024-06-20T09:30:00 | 15.2        | North Sea float |
| 2024-06-28T07:45:00 | 18.9        | NULL            |
+---------------------+-------------+-----------------+
```

## Join on several columns

```sql
SELECT *
FROM observations o
JOIN qc_flags q
  ON o.platform_code = q.platform_code
 AND o.time          = q.time
 AND o.depth         = q.depth
```

## Join a table function

You can join directly against a `read_*` table function. You create no external table first:

```sql
SELECT p.time, p.temperature, m.platform_name
FROM read_parquet('obs/*.parquet') p
JOIN platform_metadata m ON p.platform_code = m.platform_code
WHERE p.depth = 5
ORDER BY p.time
```

```text
+---------------------+-------------+-----------------+
| time                | temperature | platform_name   |
+---------------------+-------------+-----------------+
| 2024-03-02T14:00:00 | 9.1         | Hebrides float  |
| 2024-03-14T10:00:00 | 8.4         | North Sea float |
| 2024-06-11T13:15:00 | 12.8        | Hebrides float  |
| 2024-06-20T09:30:00 | 15.2        | North Sea float |
+---------------------+-------------+-----------------+
```

## Subquery join

```sql
SELECT platform_code, time, depth, temperature
FROM ocean_profiles
WHERE platform_code IN (
    SELECT platform_code
    FROM platform_metadata
    WHERE ocean_basin = 'North Atlantic'
)
ORDER BY time, depth
```

```text
+---------------+---------------------+-------+-------------+
| platform_code | time                | depth | temperature |
+---------------+---------------------+-------+-------------+
| 6900002       | 2024-03-02T14:00:00 | 5.0   | 9.1         |
| 6900002       | 2024-03-02T14:00:00 | 200.0 | 9.6         |
| 6900002       | 2024-06-11T13:15:00 | 5.0   | 12.8        |
| 6900002       | 2024-06-11T13:15:00 | 200.0 | NULL        |
+---------------+---------------------+-------+-------------+
```

`6900004` is also in the North Atlantic, but `ocean_profiles` has no row for it.
