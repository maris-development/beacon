---
description: Beta. BeaconDB is an embeddable analytical database for scientific data. It is the Beacon engine as a Python package, backed by one portable beacon.db file.
---

# BeaconDB <Badge type="warning" text="beta" />

::: warning Beta. In development
BeaconDB is in beta. The Python API and the `beacon.db` file format can change in a new release
without notice. Report problems in the
[Beacon issue tracker](https://github.com/maris-development/beacon/issues).
:::

**BeaconDB** is the Beacon engine as an embeddable Python package. It is an in-process analytical
database for scientific data. Run `pip install beacondb`, then `import beacondb`. The whole engine
runs **in your process**. There is no server and no HTTP.

```python
import beacondb

con = beacondb.connect("beacon.db")
con.sql("SELECT 1 AS a").fetchall()                     # [(1,)]
con.sql("SELECT * FROM read_parquet('obs/*.parquet')").df()
```

::: tip Do you want to query a Beacon server?
Then use the `beacon-api` package, not `beacondb`. See the
[Python SDK](/docs/2.1.0-rc4/connect/python) and
[Two Python packages](/docs/2.1.0-rc4/server-or-beacondb#two-python-packages).
:::

## Why BeaconDB

- **In-process, no setup.** You run no server. The engine links into your Python process.
- **Reads your formats in place.** NetCDF, Zarr, Parquet, GeoParquet, CSV, HDF5, ODV, GeoTIFF, Delta
  and more. There is no import step. It uses the same
  [readers](/docs/2.1.0-rc4/beacondb/querying#read-files) and the same
  [SQL](/docs/2.1.0-rc4/sql/) as the Beacon server.
- **One portable file.** One `beacon.db` holds everything that Beacon *owns*: its catalog and its
  managed tables. It holds only a reference to all other data. Copy the file and the managed tables
  go with it.
- **Arrow-native results.** Results cross into Python over the Arrow PyCapsule protocol. Any Arrow
  consumer reads them without an extra dependency. Use `.df()`, `.pl()` or `.arrow()` for pandas,
  polars or pyarrow.
- **Connects to a server.** [`ATTACH`](/docs/2.1.0-rc4/beacondb/remote-catalogs) a remote Beacon
  server and query it. You can then join remote tables against local files.

## Use cases

| Use case | Why BeaconDB fits |
| --- | --- |
| Query a collection of NetCDF or Zarr files from a notebook | One SQL statement reads thousands of files. You prepare nothing. |
| Ship an application with an embedded query engine | The engine is a library. The database is one file that you can copy. |
| Turn array data into tabular results | Multi-dimensional variables become columns. You filter and aggregate them. |
| Join local files against a remote catalog | `ATTACH` a remote Beacon server. Then join it with local data. |
| Prepare extracts for other tools | Write the results to Parquet, CSV, NetCDF, GeoParquet or Arrow. |

Do you need to serve datasets to many users over the network, with access control and a web UI?
Then use the [Beacon server](/docs/2.1.0-rc4/getting-started). It runs the same engine.

## Install

```bash
pip install beacondb                 # with pandas, pyarrow and SQLAlchemy
pip install "beacondb[polars]"       # + .pl()
```

A plain install includes pandas, pyarrow and SQLAlchemy. `.df()`, `.arrow()` and the `beacondb://`
dialect therefore work at once. Only `.pl()` needs an extra package.

### Platform support

`beacondb` holds the whole engine. It therefore ships as a compiled wheel. One **abi3** wheel per
platform covers CPython 3.10 and later. Beacon publishes wheels for:

| Platform | Architectures |
| --- | --- |
| Linux (glibc, `manylinux_2_34`) | `x86_64`, `aarch64` |
| macOS | `arm64` (Apple silicon) |
| Windows | `x64` |

Beacon also publishes a **source distribution**. `pip install beacondb` therefore works on a platform
without a wheel. Pip then compiles the engine instead of a download. This needs a full build
toolchain and takes a long time.

::: warning No Alpine / musl wheel
There is at this moment **no musllinux wheel**. On Alpine, or on any musl image such as
`python:3.12-alpine`, pip uses the source distribution. It then builds the whole engine from source.
Beacon provides Rust and `protoc` automatically. You still need a C toolchain and the tools for a
source build of PROJ (`apk add --no-cache build-base linux-headers cmake sqlite`). The compile takes a
long time.

Use a glibc image instead. `python:3.12-slim` (Debian) is the smallest option. It gets the prebuilt
wheel. You change nothing else:

```dockerfile
FROM python:3.12-slim      # not python:3.12-alpine
RUN pip install beacondb
```

Must you stay on Alpine? Then see
[build from source](/docs/2.1.0-rc4/beacondb/building#building-on-alpine-musl) for the `apk`
prerequisites. Beacon plans to publish musllinux wheels again. This gap is temporary.
:::

You can force a source build on a platform that *does* have a wheel. Use
`pip install beacondb --no-binary beacondb`. This lets you link your own system PROJ.

## Next steps

- [Getting started](/docs/2.1.0-rc4/beacondb/getting-started): connect, first query, read-only.
- [Querying](/docs/2.1.0-rc4/beacondb/querying): lazy relations, readers, file sinks, streams.
- [Bring data in](/docs/2.1.0-rc4/beacondb/data-in): `register()` and `append()`.
- [Read from S3](/docs/2.1.0-rc4/beacondb/s3): public and private buckets, S3-compatible services.
- [Remote catalogs](/docs/2.1.0-rc4/beacondb/remote-catalogs): `ATTACH` a remote Beacon server.
- [Secrets](/docs/2.1.0-rc4/beacondb/secrets): credentials for S3, GCS, Azure and a remote Beacon
  server.
- [SQLAlchemy](/docs/2.1.0-rc4/beacondb/sqlalchemy): the `beacondb://` dialect.
- [API reference](/docs/2.1.0-rc4/beacondb/api-reference): every public method.
- [Building from source](/docs/2.1.0-rc4/beacondb/building): the toolchain for a source build.
