---
description: Read Zarr v3 stores with read_zarr() or an external table, and write them with COPY TO.
---

# Zarr

Beacon reads Zarr v3 stores. A `zarr.json` entry file marks a store, so a path names that file, not
the folder or the chunks. Beacon prunes chunks with the filters of a query. Beacon also writes Zarr
v3 stores.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_zarr` | `ZARR` | Yes |

Beacon does not read Zarr v2 stores, which use `.zarray` and `.zgroup` files.

## Read with a table function

```sql
SELECT time, sst
FROM read_zarr('sst/*/zarr.json')
WHERE time >= '2024-01-01';
```

Beacon reads only the chunks in the time range. See
[`read_zarr`](/docs/2.1.0/sql/table-functions#read-zarr).

## As an external table

```sql
CREATE EXTERNAL TABLE sst
STORED AS ZARR
LOCATION 'sst/*/zarr.json'
OPTIONS ('read_dimensions' 'time,lat,lon');
```

Zarr tables do not support `PARTITIONED BY`. See [Options](#options) and
[`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write with COPY TO

```sql
COPY (SELECT * FROM sst WHERE time >= '2024-01-01')
TO 'exports/sst_2024.zarr'
STORED AS ZARR;
```

`COPY` writes the store as a folder. The HTTP API gives the same store as a ZIP archive. See
[`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

Set an option in `CREATE EXTERNAL TABLE ... OPTIONS (...)`. `COPY TO` takes no Zarr option.

| Option | Values | Default | What it does |
| --- | --- | --- | --- |
| `read_dimensions` | Dimension names, with commas | The grid of each store | Read only the arrays on these dimensions. |
| `skip_unbroadcastable` | `true`, `false` | `false` | Skip a group that does not fit `read_dimensions`. |
| `enable_statistics` | `true`, `false` | `true` | Compute the column ranges of each store for statistics pruning. |

The [table keys](/docs/2.1.0/formats/#table-keys) also work on a Zarr table.

## Learn more

The [Zarr reference](/docs/2.1.0/formats/zarr-reference) gives the details:

- [Dimension names](/docs/2.1.0/formats/zarr-reference#dimension-names) and
  [array attributes](/docs/2.1.0/formats/zarr-reference#array-attributes)
- [CF decode](/docs/2.1.0/formats/zarr-reference#cf-decode)
- [Create a table again](/docs/2.1.0/formats/zarr-reference#create-a-table-again) after a store
  changes
