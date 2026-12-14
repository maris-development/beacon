---
description: Read HDF5 files with read_hdf5() or an external table, and write them with COPY TO.
---

# HDF5

Beacon reads HDF5 files (`.h5`, `.hdf5`) with a pure-Rust reader. A netCDF-4 file is an HDF5 file,
so HDF5 uses the data model of [NetCDF](/docs/2.1.0/formats/netcdf). The reader also reads
nested groups and compound datasets.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_hdf5` | `HDF5`, `H5` | Yes |

## Read with a table function

```sql
SELECT * FROM read_hdf5('experiments/**/*.h5') LIMIT 10;

-- Read only the datasets on these dimensions
SELECT * FROM read_hdf5(['experiments/**/*.h5'], ['sample', 'channel']);
```

A dataset in a group keeps its path as its column name, for example `"pipe/len"`. See
[Read one file, a glob or a list](/docs/2.1.0/formats/hdf5-reference#read-one-file-a-glob-or-a-list).

## As an external table

```sql
CREATE EXTERNAL TABLE acquisitions
STORED AS HDF5
LOCATION 'acquisition/*.hdf5'
OPTIONS ('unify_phony_dimensions' 'false');
```

HDF5 tables do not support `PARTITIONED BY`. `COUNT(*)` does not work on an HDF5 table, so use
`COUNT(column)`. See [Options](#options) and
[`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write with COPY TO

```sql
COPY (SELECT * FROM acquisitions) TO 'exports/run.h5' STORED AS HDF5;
```

Beacon writes a netCDF-4 file with an HDF5 extension. Each HDF5 reader opens it. See
[`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

Set a read option in `CREATE EXTERNAL TABLE ... OPTIONS (...)`. Set a write option in
`COPY ... OPTIONS (...)`.

| Option | Use | Values | Default | What it does |
| --- | --- | --- | --- | --- |
| `read_dimensions` | Read | Dimension names, with commas | The grid of each file | Read only the datasets on these dimensions. |
| `skip_unbroadcastable` | Read | `true`, `false` | `false` | Skip a file that does not fit `read_dimensions`. |
| `enable_statistics` | Read | `true`, `false` | `true` | Compute the column ranges of each file for statistics pruning. |
| `unify_phony_dimensions` | Read | `true`, `false` | `true` | Give unnamed axes of the same length one name over the whole file. |
| `convention` | Read | `none`, `optodas` | `none` | Read a vendor layout. `optodas` reads an ASN OptoDAS file. |
| `combine_attrs` | Write | `identical`, `first`, `drop_conflicts` | Not set | Write a `variable.attribute` column as an attribute. |
| `compression.level` | Write | `0` to `9` | Not set: no compression | The deflate level. |
| `compression.shuffle` | Write | `true`, `false` | `true` | Shuffle the bytes before deflate. Needs `compression.level`. |
| `chunk_rows` | Write | A whole number above `0` | `65536` | The rows in one chunk of the `obs` dimension. |

The [table keys](/docs/2.1.0/formats/#table-keys) also work on an HDF5 table.

## Learn more

The [HDF5 reference](/docs/2.1.0/formats/hdf5-reference) gives the details:

- [How a dataset becomes a column](/docs/2.1.0/formats/hdf5-reference#how-a-dataset-becomes-a-column)
- [Select the dimensions](/docs/2.1.0/formats/hdf5-reference#select-the-dimensions)
- [HDF5 on object storage](/docs/2.1.0/formats/hdf5-reference#on-object-storage)
- [HDF5 as a query output](/docs/2.1.0/formats/hdf5-reference#as-a-query-output)
