---
description: Read an Icechunk repository with read_icechunk() or an external table. Each query reads one version.
---

# Icechunk

An Icechunk repository is a [Zarr](/docs/2.1.0/formats/zarr) v3 store with versions: commits,
branches, tags and snapshots. Beacon reads it through the Zarr reader. Each query reads one version.
Beacon does not write Icechunk. Create the repository with the Icechunk library or VirtualiZarr.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_icechunk` | `ICECHUNK` | No |

## Read with a table function

```sql
-- Read the tip of main
SELECT * FROM read_icechunk('sst/repo') LIMIT 100;

-- Read one snapshot. Give NULL for the branch.
SELECT avg(sst) FROM read_icechunk('sst/repo', NULL, 'NNNGCAX7Z99K7XTTYK8G');
```

`location` names the repository directory, not a glob or a list. See
[Read the repository](/docs/2.1.0/formats/icechunk-reference#read-the-repository).

## As an external table

```sql
CREATE EXTERNAL TABLE sst_v1
STORED AS ICECHUNK
LOCATION 'sst/repo'
OPTIONS ('tag' 'v1', 'read_dimensions' 'time,lat,lon');
```

See [Options](#options) and [`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write a result

`COPY TO` does not write Icechunk. Write a result as [Zarr](/docs/2.1.0/formats/zarr). See
[`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

Set an option in `CREATE EXTERNAL TABLE ... OPTIONS (...)`. Set only one of `branch`, `tag` and
`snapshot`.

| Option | Values | Default | What it does |
| --- | --- | --- | --- |
| `branch` | A branch name | `main` | Read the tip of this branch. The tip moves after each commit. |
| `tag` | A tag name | None | Read this tag. The tag does not move. |
| `snapshot` | A snapshot id | None | Read this snapshot. The snapshot does not move. |
| `read_dimensions` | Dimension names, with commas | The grid of the repository | Read only the arrays on these dimensions. |
| `skip_unbroadcastable` | `true`, `false` | `false` | Skip a group that does not fit `read_dimensions`. |
| `virtual_chunk_containers` | URL prefixes with commas between them | None | Read the virtual chunks below these prefixes. |

The [table keys](/docs/2.1.0/formats/#table-keys) do not apply to an Icechunk table.

## Learn more

The [Icechunk reference](/docs/2.1.0/formats/icechunk-reference) gives the details:

- [Predicate pushdown](/docs/2.1.0/formats/icechunk-reference#predicate-pushdown)
- [Storage](/docs/2.1.0/formats/icechunk-reference#storage) and credentials
- [Virtual chunk references](/docs/2.1.0/formats/icechunk-reference#virtual-chunk-references),
  which a table reads with the option `virtual_chunk_containers`
