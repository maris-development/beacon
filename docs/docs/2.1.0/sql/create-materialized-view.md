# CREATE MATERIALIZED VIEW

```sql
CREATE MATERIALIZED VIEW monthly_surface AS
    SELECT
        date_trunc('month', time) AS month,
        AVG(temperature)          AS avg_temp,
        COUNT(*)                  AS profiles
    FROM ocean_profiles
    WHERE depth = 5
    GROUP BY date_trunc('month', time)
```

A materialized view runs its query **once**, at creation time. It stores the result as one Parquet
file. A query on the view reads that Parquet file. Beacon does not run the original query again. Use
a materialized view for an expensive, repeated or aggregate query.

The query can read any source that Beacon knows. Sources include registered tables,
[external tables](/docs/2.1.0/data-sources/external-tables),
[views](/docs/2.1.0/sql/create-view) and table functions such as `read_netcdf()`
and `read_zarr()`.

A regular [view](/docs/2.1.0/sql/create-view) runs its query on every reference. A
materialized view changes only when you run [`REFRESH`](#refresh).

The examples use the [sample data](/docs/2.1.0/sql/sample-data).

## Syntax

```sql
CREATE MATERIALIZED VIEW <view_name> AS
    <select_statement>
```

The statement makes Beacon do four steps:

1. Beacon stores the materialized view definition in the catalog as a table provider.
2. Beacon runs the query at once.
3. Beacon writes the result as one `part.parquet` file. Each refresh gets its own subdirectory. The
   subdirectories live under the reserved `__beacon__/<view_name>/` prefix in the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory).
4. Beacon serves later reads from the stored Parquet result.

The catalog holds the view name, the original SQL query, the output schema and the storage location.
It also holds the creation time and the time of the last refresh.

## Query the view

```sql
SELECT * FROM monthly_surface ORDER BY month
```

```text
+---------------------+-----------+----------+
| month               | avg_temp  | profiles |
+---------------------+-----------+----------+
| 2023-11-01T00:00:00 | 16.3      | 1        |
| 2024-03-01T00:00:00 | 8.75      | 2        |
| 2024-06-01T00:00:00 | 15.633333 | 3        |
+---------------------+-----------+----------+
```

This scans the stored Parquet result. It uses columnar projection and predicate pushdown. It does
**not** run the original query again.

## REFRESH

```sql
REFRESH monthly_surface
```

`REFRESH TABLE monthly_surface` and `REFRESH MATERIALIZED VIEW monthly_surface` do the same refresh.

A refresh runs the original query again. It replaces the stored Parquet data with the new result.
This is a full refresh. Beacon writes the new data to a new directory. It then swaps the catalog
pointer atomically. A failed refresh therefore keeps the previous result. You can still query it.

`REFRESH` also works on an [external table](/docs/2.1.0/sql/create-external-table). There it
reads the file list again.

::: info
This version supports **full refresh** only. Beacon plans incremental refresh, scheduled refresh and
dependency-based invalidation for a later release.
:::

### Errors

A refresh of a name that is not a materialized view or an external table gives an error:

```text
'unknown_view' does not exist
```

```text
'ocean_profiles' is not a materialized view or external table; REFRESH is only supported for those
```

## DROP

```sql
DROP TABLE monthly_surface

DROP TABLE IF EXISTS monthly_surface
```

`DROP TABLE` removes a materialized view from the catalog. It also deletes the stored Parquet data.

## Example: the view keeps its result until a refresh

Add a September profile to the source table:

```sql
INSERT INTO ocean_profiles VALUES
    ('6900001', '2024-09-02T11:00:00', 52.2, 3.3, 5, 17.1, 34.4, 1);

SELECT * FROM monthly_surface ORDER BY month;
```

The view still shows the stored result, without September:

```text
+---------------------+-----------+----------+
| month               | avg_temp  | profiles |
+---------------------+-----------+----------+
| 2023-11-01T00:00:00 | 16.3      | 1        |
| 2024-03-01T00:00:00 | 8.75      | 2        |
| 2024-06-01T00:00:00 | 15.633333 | 3        |
+---------------------+-----------+----------+
```

Refresh the view, then query it again:

```sql
REFRESH monthly_surface;

SELECT * FROM monthly_surface ORDER BY month;
```

```text
+---------------------+-----------+----------+
| month               | avg_temp  | profiles |
+---------------------+-----------+----------+
| 2023-11-01T00:00:00 | 16.3      | 1        |
| 2024-03-01T00:00:00 | 8.75      | 2        |
| 2024-06-01T00:00:00 | 15.633333 | 3        |
| 2024-09-01T00:00:00 | 17.1      | 1        |
+---------------------+-----------+----------+
```

Remove the extra row to restore the sample data:

```sql
DELETE FROM ocean_profiles WHERE time = TIMESTAMP '2024-09-02T11:00:00';
```
