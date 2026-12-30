---
description: Read an Icechunk repository with read_icechunk. A repository is a Zarr store with versions. Each query reads one version.
---

# Icechunk reference

```sql
SELECT * FROM read_icechunk('sst/repo');
```

An **Icechunk repository** is a Zarr v3 store with versions. It holds the same arrays, groups and
attributes as a plain [Zarr](/docs/2.1.0/formats/zarr) store. It adds commits, branches, tags
and snapshots.

Beacon reads a repository through the Zarr reader. The schema, the arrays and the chunk selection
stay the same.

A repository gives two properties that a plain Zarr store does not give:

- **One version for each query.** A writer adds a commit while your query runs. The query still
  reads one version.
- **The same answer each time.** Name a snapshot. The answer stays the same after later commits.

:::info Create the repository first
Beacon reads Icechunk. Beacon does not write Icechunk. Beacon adds no commit. Beacon creates no
branch. Beacon accepts no `INSERT`.

Create the repository with the Icechunk library. You can also use
[VirtualiZarr](https://github.com/zarr-developers/VirtualiZarr). Then read the repository with
Beacon.
:::

## Read the repository

```text
read_icechunk(location)
read_icechunk(location, branch)
read_icechunk(location, branch, snapshot)
read_icechunk(location, branch, snapshot, dimensions)
read_icechunk(location, branch, snapshot, dimensions, skip_unbroadcastable)
```

Give one `location`. The `location` is the path to the directory of the repository. The `location`
is not a glob. The `location` is not a list.

```sql
-- Read the tip of `main`
SELECT * FROM read_icechunk('sst/repo') LIMIT 100;

-- Read the tip of a different branch
SELECT count(*) FROM read_icechunk('sst/repo', 'dev');

-- Read one snapshot. Give NULL for the branch.
SELECT avg(sst) FROM read_icechunk('sst/repo', NULL, 'NNNGCAX7Z99K7XTTYK8G');

-- Read only the arrays on the `time` dimension
SELECT * FROM read_icechunk('sst/repo', NULL, NULL, ['time']);

-- Skip a group that does not fit the dimension list
SELECT * FROM read_icechunk('sst/repo', NULL, NULL, ['time'], true);
```

A branch selects a different version than a snapshot. Give one of the two. Beacon rejects a call
that gives both.

## As an external table

`CREATE EXTERNAL TABLE … STORED AS ICECHUNK` adds the repository to the catalog. Beacon loads the
table again after a restart.

```sql
CREATE EXTERNAL TABLE sst
STORED AS ICECHUNK
LOCATION 'sst/repo';
```

### `OPTIONS`

`OPTIONS` selects the version and the arrays. Set one of `branch`, `tag` and `snapshot`. Do not set
two. Beacon reads the tip of `main` if you set none.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `branch` | Branch name | `main` | Read the tip of this branch. The tip moves after each commit. |
| `tag` | Tag name | None | Read this tag. The tag does not move. |
| `snapshot` | Snapshot id | None | Read this snapshot. The snapshot does not move. |
| `read_dimensions` | List of dimension names | The default grid of the repository | The dimensions the table reads. Beacon returns an array only if the list holds every dimension of that array. |
| `skip_unbroadcastable` | Boolean | `false` | Skip a group that does not fit `read_dimensions`. Beacon writes a warning and reads the next group. Without it the query fails. |
| `virtual_chunk_containers` | List of URL prefixes | None | The places that virtual chunks can come from. See [Virtual chunk references](#virtual-chunk-references). |

```sql
CREATE EXTERNAL TABLE sst_v1
STORED AS ICECHUNK
LOCATION 'sst/repo'
OPTIONS ('tag' 'v1', 'read_dimensions' 'time,lat,lon');
```

See [`OPTIONS`](/docs/2.1.0/sql/create-external-table#options) for the rules that hold for every key.

A table on a branch reads new data for each query. Beacon reads the branch tip again for each scan.
A table on a tag or on a snapshot reads the same rows each time.

Beacon sets the columns when you create the table. A later commit can add a new array. Create the
table again to read that array.

## Inspect the schema

Examine the columns and the types before you write a query. `DESCRIBE` gives one row for each
column. It reads no data.

```sql
DESCRIBE SELECT * FROM read_icechunk('sst/repo');
```

`read_icechunk_schema` takes the same arguments as `read_icechunk` and gives the same rows as a
table. [Inspect a schema](/docs/2.1.0/formats/inspect-a-schema) compares `DESCRIBE`, the `_schema`
functions, `SUMMARIZE` and `LIMIT 0`. It gives the cost of each one.

## Predicate pushdown

Predicate pushdown works as it works for a plain Zarr store. Beacon removes the chunks that the
`WHERE` clause cannot match. Beacon also cuts each coordinate dimension to the range of the clause.

```sql
SELECT time, lat, lon, sst
FROM read_icechunk('sst/repo')
WHERE lat BETWEEN 40 AND 45 AND time >= '2024-01-01';
```

[Arrays to tables](/docs/2.1.0/arrays-to-tables) shows how Beacon changes an array into rows.

## Storage

Beacon reads a repository in place. Beacon makes no local copy.

A `location` with a scheme opens through that backend. Use `s3://bucket/repo`,
`gs://bucket/repo` or `az://account/container/repo`. Beacon takes the credentials from the
environment. It reads `AWS_*`, `GOOGLE_*` and `AZURE_*`.

An Icechunk table does not use [storage secrets](/docs/2.1.0/sql/secrets#storage-secrets).

`file://` fails when Beacon has a [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). Use a path with no scheme.

`https://` and each other scheme fail when Beacon has a datasets directory. Icechunk opens only local
files, `s3://`, `gs://` and `az://`.

A `location` without a scheme resolves against the datasets directory:

- A mounted datasets directory reads from disk.
- A datasets directory on S3 reads over HTTP without a signature. The bucket must allow anonymous reads.
  [NetCDF](/docs/2.1.0/formats/netcdf) works the same way.
- Give an `s3://` location to read a private bucket.

## Virtual chunk references

A repository can reference a chunk inside a netCDF file or inside an HDF5 file. That file stays
outside the repository. VirtualiZarr makes this type of reference.

By default, Beacon does not read a virtual chunk reference. A query that touches one fails. The error
names the container. This read is not a read of the repository. It uses the credentials of a
different object store.

A super-user permits the containers when they create the table. Give the URL prefixes in
`virtual_chunk_containers`, with commas between them:

```sql
CREATE EXTERNAL TABLE sst
STORED AS ICECHUNK
LOCATION 'sst/repo'
OPTIONS ('virtual_chunk_containers' 's3://noaa-data/sst/, https://data.example.org/nc/');
```

Each caller with the grant on the table then reads the virtual chunks below these prefixes.

| Prefix | Object store |
| --- | --- |
| `s3://`, `gs://`, `az://` | The bucket, with its [storage secret](/docs/2.1.0/sql/secrets#storage-secrets) or the credentials in the environment |
| `https://` | The host, without credentials |
| `file://` | The local datasets directory only |

- Beacon does not use the endpoint or the credentials that the repository gives for a container.
- A `file://` prefix is an absolute path in the datasets directory. The files must have the same path
  as when you made the repository.
- A prefix cannot contain a space, an escape such as `%20`, or a `..` segment. Use a shorter prefix.
- The table keeps its object stores. After you change a secret, create the table again or restart
  Beacon.
- `read_icechunk` does not read virtual chunks. Use a table.

## Limits

- Beacon reads a repository. Beacon does not write a repository.
- Beacon reads a virtual chunk reference only in a table with `virtual_chunk_containers`.
- Beacon does not find a repository automatically. Give a `location` to a function or to a table.
- A new array from a later commit needs a new table.
