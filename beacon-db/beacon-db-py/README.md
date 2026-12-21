# BeaconDB

[![PyPI](https://img.shields.io/pypi/v/beacondb)](https://pypi.org/project/beacondb/)
[![Python](https://img.shields.io/pypi/pyversions/beacondb)](https://pypi.org/project/beacondb/)
[![License: AGPL-3.0](https://img.shields.io/badge/license-AGPL--3.0-blue)](https://github.com/maris-development/beacon/blob/main/LICENSE)
[![Docs](https://img.shields.io/badge/docs-beacondb-informational)](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/)

**BeaconDB is an embeddable SQL database for scientific data.** It runs the Beacon engine inside
your Python process. You start no server. It reads NetCDF, Zarr, HDF5, Parquet, GeoTIFF, CSV and
more where they are, on disk or in object storage.

> **Beta.** The Python API and the `beacon.db` file format can change in a new release without
> notice.

```python
import beacondb

con = beacondb.connect("beacon.db")

# Read the public Overture Maps bathymetry (GeoParquet) on S3, with no keys
con.execute("""
    CREATE SECRET overture (TYPE S3, SKIP_SIGNATURE 'true', REGION 'us-west-2',
                            SCOPE 's3://overturemaps-us-west-2')
""")
url = "s3://overturemaps-us-west-2/release/2026-11-18.0/theme=base/type=bathymetry/*.parquet"

con.sql(f"""
    SELECT depth, count(*) AS polygons, sum(ST_Area(geometry)) AS area_deg2
    FROM read_geoparquet('{url}')
    WHERE ST_Intersects(geometry, ST_MakeEnvelope(3, 51, 7, 54))   -- North Sea
    GROUP BY depth
    ORDER BY depth
""").df()
```

Overture deletes a release after about 60 days. Replace the date with a
[current release](https://docs.overturemaps.org/) when the example fails.

## Install

```bash
pip install beacondb                 # with pandas, pyarrow and SQLAlchemy
pip install "beacondb[polars]"       # + .pl()
```

## Features

- **Reads files in place.** NetCDF, Zarr, HDF5, Parquet, GeoParquet, CSV, Arrow, GeoTIFF, ODV,
  Delta and Iceberg. There is no import step.
- **Full analytical SQL.** Joins, window functions, views and materialized views, on Apache
  DataFusion. The dialect is the same as on the Beacon server.
- **One portable file.** `beacon.db` holds the catalog and the managed tables. Copy the file and
  they go with it. Your other files stay where they are.
- **Arrow-native results.** Get pandas, polars or pyarrow results, or stream large results batch by
  batch.
- **Writes scientific formats.** Write a result to Parquet, CSV, NetCDF, GeoParquet or ODV.
- **Connects to a server.** `ATTACH` a remote Beacon server. Then join its tables with your local files.
- **Runs plugins (beta).** `INSTALL` adds functions, file formats and table types. All databases of
  one user share the plugins, in `~/.beacondb/plugins`.
- **Fits your tools.** Use the DB-API 2.0 connection, or the SQLAlchemy dialect for
  `pandas.read_sql` and BI tools.

## Platform support

Each wheel is **abi3** and covers CPython 3.10 and later.

| Platform | Architectures |
| --- | --- |
| Linux (glibc, `manylinux_2_34`) | `x86_64`, `aarch64` |
| macOS | `arm64` (Apple silicon) |
| Windows | `x64` |

On other platforms pip builds the engine from the source distribution. This takes a long time.
There is no Alpine (musl) wheel at this moment. Use a glibc image such as `python:3.12-slim`.

## Documentation

The full documentation is on the
[Beacon documentation site](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/):

- [Getting started](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/getting-started)
- [Querying](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/querying)
- [Read from S3](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/s3)
- [Remote catalogs](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/remote-catalogs)
- [API reference](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/api-reference)
- [SQL reference](https://maris-development.github.io/beacon/docs/2.1.0/sql/)
- [Building from source](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/building)

## BeaconDB or the Beacon server?

| You want to | Use |
| --- | --- |
| Query files from a script or a notebook | BeaconDB |
| Ship an application with an embedded engine | BeaconDB |
| Serve datasets to many users, with access control and a web UI | The [Beacon server](https://maris-development.github.io/beacon/docs/2.1.0/getting-started) |

Both run the same engine and the same SQL. BeaconDB has no users. The process that opens the file
has full access.

To query a Beacon server from Python, use the client package
[`beacon-api`](https://pypi.org/project/beacon-api/), not `beacondb`. `beacon-api` connects to a
server. `beacondb` runs the engine in your process.

## Contribute

Report a bug or request a feature in the
[issue tracker](https://github.com/maris-development/beacon/issues). The source of this package is
in [`beacon-db/beacon-db-py`](https://github.com/maris-development/beacon/tree/main/beacon-db/beacon-db-py).

## License

BeaconDB is licensed under the
[GNU Affero General Public License v3.0](https://github.com/maris-development/beacon/blob/main/LICENSE).
