---
description: Read the columns and types of a table or a file before you query it. DESCRIBE is the first choice. read_<format>_schema, SUMMARIZE and LIMIT 0 answer other questions.
---

# Inspect a schema

Check the columns of a table or a file before you write a query. Also check their types. Use
`DESCRIBE` for this. Three other statements answer other questions.

| Statement | Reads | Gives |
|---|---|---|
| `DESCRIBE` | Catalog or file metadata only | Column names, types, nullability of a table, a file read or a query |
| `read_<format>_schema` | File metadata only | The same rows as a table, for a filter or a join |
| `SUMMARIZE` | Every row | Names, types, min, max, distinct count, null share |
| `SELECT … LIMIT 0` | File metadata only | The Arrow schema of a result, as a client object |

## `DESCRIBE`: the columns of a table, a file or a query

`DESCRIBE` gives one row for each column. It reads no rows.

For a table, `DESCRIBE` answers from the catalog. It touches no file:

```sql
DESCRIBE ctd;
```

For files, put the read function in a query. Beacon opens only the file metadata:

```sql
DESCRIBE SELECT * FROM read_netcdf('ctd/**/*.nc');
```

| column_name | data_type | is_nullable |
|---|---|---|
| time | Timestamp(Microsecond) | YES |
| depth | Float64 | YES |
| temperature | Float64 | YES |
| temperature.units | Utf8 | YES |

Each read function works this way, with the same arguments as in a `SELECT`.

`DESCRIBE` also gives the columns of a query that changes the shape, for example with a `JOIN` or
a computed column:

```sql
DESCRIBE
SELECT cast_id, temperature * 1.8 + 32 AS temp_f
FROM read_netcdf('ctd/**/*.nc');
```

`DESCRIBE` needs the same grants as a `SELECT` of the table or the query. See
[Access control](/docs/2.1.0/security/access-control).

## `read_<format>_schema`: the schema as a table

Every reader has a `_schema` counterpart. It opens the file metadata and returns one row per
column. It reads no data. Use it when you want to filter the rows or join them.

```sql
SELECT * FROM read_netcdf_schema('ctd/**/*.nc');
```

| column_name | data_type | nullable |
|---|---|---|
| time | Timestamp(Microsecond) | true |
| depth | Float64 | true |
| temperature | Float64 | true |
| temperature.units | Utf8 | true |

Pass a list to get the combined schema of several locations. This shows the files that disagree
about a column:

```sql
SELECT * FROM read_parquet_schema(['obs/2023/*.parquet', 'obs/2024/*.parquet']);
```

The function name carries the format, so there is no format argument. One exists for every reader:
`read_parquet_schema`, `read_geoparquet_schema`, `read_csv_schema`, `read_arrow_schema`,
`read_netcdf_schema`, `read_hdf5_schema`, `read_zarr_schema`,
`read_tiff_schema`, `read_delta_schema`, `read_iceberg_schema` and
`read_odv_ascii_schema`.

Because the result is an ordinary table, you can query it:

```sql
SELECT column_name FROM read_netcdf_schema('ctd/**/*.nc')
WHERE data_type LIKE 'Timestamp%';
```

## `SUMMARIZE`: profile every column

[`SUMMARIZE`](/docs/2.1.0/sql/summarize) gives more than names and types. It profiles every
column in one pass. It adds the minimum, the maximum, the distinct count and the share of nulls:

```sql
SUMMARIZE (SELECT * FROM read_netcdf('ctd/**/*.nc'));
```

`SUMMARIZE` reads every row. On a large collection, use it on a subset first, such as
`ctd/2024/01/*.nc`.

## `LIMIT 0`: the schema as a client object

`LIMIT 0` returns the columns of a query without any rows. Use it when a program needs the schema
as an Arrow object and not as rows. Every client returns the schema of that empty result. In
Python:

```python
from beacon_api import Client

client = Client("https://beacon.example.com")
schema = client.sql_query(
    "SELECT * FROM read_netcdf('ctd/**/*.nc') LIMIT 0"
).to_pandas_dataframe().dtypes
```

To read the columns yourself, use `DESCRIBE`.

## Next

- [All formats](/docs/2.1.0/formats/)
- [Arrays to tables](/docs/2.1.0/arrays-to-tables)
