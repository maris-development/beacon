# CREATE VIEW

```sql
CREATE VIEW north_atlantic AS
    SELECT * FROM ocean_profiles
    WHERE latitude BETWEEN 0 AND 70
```

A view is a saved `SELECT` statement. It behaves like a table. It holds no data. Beacon runs the
query each time that you reference the view. Beacon stores a view. It survives a restart.

A view that does not load at the start keeps its name, for example when a table of the view does not
exist. `SHOW TABLES` does not list it, and a query on it gives the reason. The view loads at the first
query after the problem is gone. `DROP VIEW` removes it. See also
[Views over an attached catalog](/docs/2.1.0/data-sources/attach#views-over-an-attached-catalog).

## Syntax

```sql
CREATE [OR REPLACE] VIEW <view_name> AS
    <select_statement>
```

## `OR REPLACE`

Define an existing view again. You do not drop it first. The statement does not replace a table:

```sql
CREATE OR REPLACE VIEW north_atlantic AS
    SELECT * FROM ocean_profiles
    WHERE latitude BETWEEN 0 AND 70
      AND longitude BETWEEN -80 AND 0
```

Query the view like a table. With the [sample data](/docs/2.1.0/sql/sample-data), the view
holds two of the three floats:

```sql
SELECT DISTINCT platform_code FROM north_atlantic ORDER BY platform_code
```

```text
+---------------+
| platform_code |
+---------------+
| 6900002       |
| 6900003       |
+---------------+
```

## Query over a table function

A view works over a [table function](/docs/2.1.0/sql/table-functions) and over an
external table. Use it to give a set of files a table name:

```sql
CREATE VIEW ctd_2024 AS
    SELECT *
    FROM read_netcdf(['ctd/2024/**/*.nc'])
    WHERE time >= '2024-01-01'
```

## Combine datasets with `UNION ALL BY NAME`

A view can show several datasets with different schemas as one table. See
[UNION ALL BY NAME](/docs/2.1.0/sql/union-by-name) for the column matching and the type
widening.

```sql
CREATE VIEW all_profiles AS
    SELECT * FROM read_netcdf(['ctd/**/*.nc'])
    UNION ALL BY NAME
    SELECT * FROM read_netcdf(['wod/**/*.nc'])
```

## `SHOW CREATE VIEW`

`SHOW CREATE VIEW` returns the statement that created the view. `SHOW CREATE TABLE` returns the
same row. Only the admin can run it:

```sql
SHOW CREATE VIEW north_atlantic
```

```text
+---------------+--------------+----------------+---------------------------------------------------------------------------------------------------------------------------------------+
| table_catalog | table_schema | table_name     | definition                                                                                                                            |
+---------------+--------------+----------------+---------------------------------------------------------------------------------------------------------------------------------------+
| beacon        | public       | north_atlantic | CREATE OR REPLACE VIEW north_atlantic AS SELECT * FROM ocean_profiles WHERE latitude BETWEEN 0 AND 70 AND longitude BETWEEN -80 AND 0 |
+---------------+--------------+----------------+---------------------------------------------------------------------------------------------------------------------------------------+
```

Beacon stores the last statement that defined the view, on one line. Here that is the `OR REPLACE`
statement above.

## `DROP VIEW`

`DROP VIEW` removes a view from the catalog:

```sql
DROP VIEW north_atlantic

DROP VIEW IF EXISTS north_atlantic
```

`DROP VIEW` refuses a table, so it cannot remove data by mistake. `DROP TABLE` removes a table and
a view.
