---
description: Read NetCDF files with read_netcdf() or an external table, and write them with COPY TO.
---

# NetCDF

Beacon reads NetCDF files (`.nc`, `.nc3`, `.nc4`, `.netcdf`) with a pure-Rust reader, on local disk
and on object storage. Each variable becomes a column, and each attribute becomes a column such as
`"temperature.units"`. Beacon also writes NetCDF-4 files.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_netcdf` | `NC` | Yes |

## Read with a table function

```sql
SELECT time, depth, temperature FROM read_netcdf('ctd/**/*.nc');

-- Read only the variables on these dimensions
SELECT * FROM read_netcdf(['ctd/**/*.nc'], ['time', 'depth']);
```

See [`read_netcdf`](/docs/2.1.0/sql/table-functions#read-netcdf) and
[Arrays to tables](/docs/2.1.0/arrays-to-tables).

This query reads the two `ctd` files of the [sample data](/docs/2.1.0/sql/sample-data):

```sql
SELECT time, depth, temperature
FROM read_netcdf('ctd/**/*.nc')
ORDER BY time, depth
LIMIT 4;
```

```text
+---------------------+-------+-------------+
| time                | depth | temperature |
+---------------------+-------+-------------+
| 2024-03-02T14:00:00 | 5.0   | 9.1         |
| 2024-03-02T14:00:00 | 200.0 | 9.6         |
| 2024-03-14T10:00:00 | 5.0   | 8.4         |
| 2024-03-14T10:00:00 | 50.0  | 8.1         |
+---------------------+-------+-------------+
```

Beacon decodes the CF time, so `time` is a timestamp. `SELECT *` also returns each attribute as a
column, such as `"time.units"`.

## As an external table

```sql
CREATE EXTERNAL TABLE ctd
STORED AS NC
LOCATION 'ctd/**/*.nc'
OPTIONS ('read_dimensions' 'time,depth');
```

NetCDF tables do not support `PARTITIONED BY`. See [Options](#options) and
[`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write with COPY TO

```sql
COPY (SELECT * FROM ctd WHERE depth < 100)
TO 'exports/ctd_top.nc'
STORED AS NC
OPTIONS ('compression.level' '4');
```

The SQL format name is `NC`. `NETCDF` does not work. See
[`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

Set a read option in `CREATE EXTERNAL TABLE ... OPTIONS (...)`. Set a write option in
`COPY ... OPTIONS (...)`.

| Option | Use | Values | Default | What it does |
| --- | --- | --- | --- | --- |
| `read_dimensions` | Read | Dimension names, with commas | The grid of each file | Read only the variables on these dimensions. |
| `skip_unbroadcastable` | Read | `true`, `false` | `false` | Skip a file that does not fit `read_dimensions`. |
| `skip_invalid_files` | Read | `true`, `false` | `false` | Skip a file that the reader cannot open. |
| `enable_statistics` | Read | `true`, `false` | `true` | Compute the column ranges of each file for statistics pruning. |
| `combine_attrs` | Write | `identical`, `first`, `drop_conflicts` | Not set | Write a `variable.attribute` column as an attribute. |
| `compression.level` | Write | `0` to `9` | Not set: no compression | The deflate level. |
| `compression.shuffle` | Write | `true`, `false` | `true` | Shuffle the bytes before deflate. Needs `compression.level`. |
| `chunk_rows` | Write | A whole number above `0` | `65536` | The rows in one chunk of the `obs` dimension. |

The [table keys](/docs/2.1.0/formats/#table-keys) also work on a NetCDF table.

## Learn more

The [NetCDF reference](/docs/2.1.0/formats/netcdf-reference) gives the details:

- [Variable attributes](/docs/2.1.0/formats/netcdf-reference#variable-attributes) as columns
- [CF decode](/docs/2.1.0/formats/netcdf-reference#cf-decode) of packed values and times
- [Ragged files](/docs/2.1.0/formats/netcdf-reference#ragged-files)
- [NetCDF output options](/docs/2.1.0/formats/netcdf-reference#netcdf-output-options) and
  [attributes in a NetCDF output](/docs/2.1.0/formats/netcdf-reference#attributes-in-a-netcdf-output)
