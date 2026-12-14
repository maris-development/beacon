# UNION ALL BY NAME

`UNION ALL BY NAME` merges the rows of several queries. It matches the columns by **name**, not by
position. Use it on datasets that share column names. The datasets can differ in column order, in
optional variables and in numeric precision.

```sql
SELECT * FROM read_netcdf(['ctd/**/*.nc'])
UNION ALL BY NAME
SELECT * FROM read_netcdf(['wod/**/*.nc'])
UNION ALL BY NAME
SELECT * FROM read_netcdf(['cora/**/*.nc'])
```

The examples with a result use the [sample data](/docs/2.1.0/sql/sample-data). In that data, the
`ctd` files have a `salinity` variable and the `wod` file does not.

## The difference from plain `UNION ALL`

| | `UNION ALL` | `UNION ALL BY NAME` |
| --- | --- | --- |
| Column matching | By position | By name |
| Column order must match | Yes | No |
| Missing columns | Error | Beacon sets them to `NULL` |
| Type mismatches | Error | Beacon widens the type |

A plain `UNION ALL` of the `ctd` and `wod` files fails, because the `wod` file has fewer columns:

```sql
SELECT * FROM read_netcdf(['ctd/**/*.nc'])
UNION ALL
SELECT * FROM read_netcdf(['wod/**/*.nc'])
```

```text
Error during planning: UNION queries have different number of columns
```

## Missing columns become NULL

A column can exist in one input and not in the other. Beacon sets the missing side to `NULL`. The
column is then nullable in the result:

```sql
SELECT time, latitude, longitude, temperature, salinity
FROM read_netcdf(['ctd/**/*.nc'])
UNION ALL BY NAME
SELECT time, latitude, longitude, temperature
FROM read_netcdf(['wod/**/*.nc'])
ORDER BY time, temperature
LIMIT 4
```

```text
+---------------------+----------+-----------+-------------+----------+
| time                | latitude | longitude | temperature | salinity |
+---------------------+----------+-----------+-------------+----------+
| 2023-11-05T08:00:00 | 45.2     | -20.4     | 11.2        | NULL     |
| 2023-11-05T08:00:00 | 45.2     | -20.4     | 16.3        | NULL     |
| 2024-03-02T14:00:00 | 57.4     | -5.1      | 9.1         | 35.1     |
| 2024-03-02T14:00:00 | 57.4     | -5.1      | 9.6         | 35.3     |
+---------------------+----------+-----------+-------------+----------+
```

The 2023 rows come from the `wod` file, so their `salinity` is `NULL`.

## Automatic type widening

One column name can have different numeric types in the inputs. Beacon then widens the type to a
common supertype:

| Left | Right | Result |
| ---- | ----- | ------ |
| `Float32` | `Float64` | `Float64` |
| `Int8` | `Int32` | `Int32` |
| `Int32` | `Int64` | `Int64` |
| `Int32` | `Float64` | `Float64` |
| `Utf8` | `LargeUtf8` | `LargeUtf8` |
| `Date32` | `Date64` | `Date64` |
| any | `Null` | the non-null type |

Two incompatible types give a planning error. `Boolean` and `Int32` are an example.

## Reduce to a shared schema

Select only the columns that you need before the union. The output schema then stays clean. Extra
variables in a source file do not matter. Select a column only from a source that has it:

```sql
SELECT time, latitude, longitude, temperature, salinity
FROM read_netcdf(['wod/**/*.nc'])
```

```text
Schema error: No field named salinity.
```

The query in [Missing columns become NULL](#missing-columns-become-null) selects `salinity` only
from the `ctd` files.

## Store the result as a view

Wrap the union in a `CREATE VIEW` to give it a stable name:

```sql
CREATE VIEW all_profiles AS
    SELECT time, latitude, longitude, temperature, salinity
    FROM read_netcdf(['ctd/**/*.nc'])
    UNION ALL BY NAME
    SELECT time, latitude, longitude, temperature
    FROM read_netcdf(['wod/**/*.nc'])
```

```sql
SELECT count(time) AS n, count(salinity) AS with_salinity FROM all_profiles
```

```text
+----+---------------+
| n  | with_salinity |
+----+---------------+
| 12 | 8             |
+----+---------------+
```
