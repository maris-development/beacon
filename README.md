<div align="center">

<img src="docs/public/beacon-logo-small.png" alt="" width="120">

<h1>Beacon - A Data Lake Query Engine</h1>

<p><b>Query millions of files with one SQL statement</b></p>

<p>
Beacon is a data lake query engine for scientific data. One server serves your whole community over SQL and JSON.<br>
BeaconDB runs the same engine inside your Python process.<br>
It reads NetCDF, Zarr, Parquet and many other formats where the files already are, on disk or on S3.<br>
No download. No conversion. No ETL.
</p>

<p>
<a href="https://github.com/maris-development/beacon/releases"><img src="https://img.shields.io/github/v/release/maris-development/beacon?label=release&color=success" alt="Release"></a>
<a href="https://github.com/maris-development/beacon/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/maris-development/beacon/ci.yml?branch=main&label=CI" alt="CI"></a>
<a href="https://maris-development.github.io/beacon/"><img src="https://img.shields.io/github/actions/workflow/status/maris-development/beacon/pages.yml?label=docs" alt="Docs"></a>
<a href="https://codecov.io/gh/maris-development/beacon"><img src="https://codecov.io/gh/maris-development/beacon/branch/main/graph/badge.svg" alt="codecov"></a>
<a href="LICENSE"><img src="https://img.shields.io/github/license/maris-development/beacon" alt="License"></a>
<a href="https://beacontechnic-wwa5548.slack.com/join/shared_invite/zt-2dp1vv56r-tj_KFac0sAKNuAgUKPPDRg"><img src="https://img.shields.io/badge/slack-join-4A154B?logo=slack&logoColor=white" alt="Slack"></a>
</p>

<p>
<a href="https://github.com/maris-development/beacon/pkgs/container/beacon"><img src="https://img.shields.io/badge/docker-ghcr.io-2496ED?logo=docker&logoColor=white" alt="Docker image"></a>
<a href="https://github.com/maris-development/beacon/pkgs/container/charts%2Fbeacon"><img src="https://img.shields.io/badge/helm-ghcr.io-0F1689?logo=helm&logoColor=white" alt="Helm chart"></a>
<a href="https://pypi.org/project/beacondb/"><img src="https://img.shields.io/pypi/v/beacondb?label=beacondb&logo=pypi&logoColor=white&color=3775A9" alt="BeaconDB on PyPI"></a>
<a href="https://pypi.org/project/beacon-api/"><img src="https://img.shields.io/pypi/v/beacon-api?label=beacon-api&logo=pypi&logoColor=white&color=3775A9" alt="Python client on PyPI"></a>
<a href="https://www.npmjs.com/package/@maris-development/beacon-client"><img src="https://img.shields.io/npm/v/@maris-development/beacon-client?label=beacon-client&logo=npm&color=CB3837" alt="TypeScript client on npm"></a>
<a href="https://pypi.org/project/beacon-datalake-cli/"><img src="https://img.shields.io/pypi/v/beacon-datalake-cli?label=beacon-datalake-cli&logo=pypi&logoColor=white&color=3775A9" alt="Terminal client on PyPI"></a>
</p>

<p>
<a href="#beacon-server"><b>Start a server</b></a> &nbsp;·&nbsp;
<a href="#beacondb-beta"><b>Use BeaconDB</b></a> &nbsp;·&nbsp;
<a href="https://maris-development.github.io/beacon/why-beacon">Why Beacon</a> &nbsp;·&nbsp;
<a href="https://maris-development.github.io/beacon/">Documentation</a> &nbsp;·&nbsp;
<a href="#query-a-public-server">Try a live server</a>
</p>

</div>

Beacon reads an archive of scientific files in place, on a local disk or in an S3 bucket. You query
the archive with SQL or with a JSON query. Beacon runs no import job and makes no second copy. It
sends back only the rows and columns of the answer.

Beacon is one engine in two forms. Both forms read the same formats and run the same SQL.

| | Beacon server | BeaconDB (beta) |
| --- | --- | --- |
| What it is | A server. Many clients query it over HTTP and Arrow Flight SQL. | A Python package. The engine runs inside your Python process. |
| Use it when | Many users need the same data, or you control who reads which table. | You query files from a script or a notebook, and you want no server. |
| Install | `docker run ghcr.io/maris-development/beacon` | `pip install beacondb` |

See [Server or BeaconDB?](https://maris-development.github.io/beacon/docs/2.1.0/server-or-beacondb)

## Beacon server

### 1. Start a server

```bash
docker run -d --name beacon -p 5001:5001 \
  -e BEACON_ADMIN_USERNAME=admin \
  -e BEACON_ADMIN_PASSWORD=securepassword \
  -v ./datasets:/beacon/data/datasets \
  -v ./tables:/beacon/data/tables \
  -v ./plugins:/beacon/data/plugins \
  ghcr.io/maris-development/beacon:latest
```

Port `5001` serves the HTTP API and the admin UI at `/admin`. Add `-p 32011:32011` for Arrow Flight SQL.

Beacon keeps your work only on the volumes that you mount:

| Volume | What it keeps |
| --- | --- |
| `./datasets` | The files that you query |
| `./tables` | `beacon.db` with your tables, views, functions and managed data, and the users and grants |
| `./plugins` | The installed plugins |

`docker rm` and an upgrade to a new image make a new container. Without the `./tables` volume, the
new container has no tables or users. Without the `./plugins` volume, it has no plugins.

### 2. Point it at your data

Beacon reads files from its
[datasets directory](https://maris-development.github.io/beacon/docs/2.1.0/server/datasets#the-datasets-directory).
This is the directory that you mount at `/beacon/data/datasets`, or an S3 bucket that you connect at
startup. A path in a query is relative to the datasets directory.

**Files on disk.** Copy files into `./datasets`. Beacon finds them. You register nothing first. A
file at `./datasets/ctd/cast_001.nc` is `ctd/cast_001.nc` in a query. Do not repeat `datasets/`.
Give a file a stable table name:

```sql
CREATE EXTERNAL TABLE ctd STORED AS NC LOCATION 'ctd/cast_001.nc';
```

**Files on S3.** The admin user registers a table over the files in a bucket. Clients then query the
table by name. They never name the bucket and never hold its credentials. Run these statements as
the admin user, for example in the query editor of the admin UI:

```sql
-- The credentials of the bucket. A persistent secret needs BEACON_SECRETS_KEY on the server.
CREATE PERSISTENT SECRET my_bucket (
    TYPE S3, KEY_ID 'your-access-key', SECRET 'your-secret-key',
    REGION 'eu-west-1', SCOPE 's3://my-bucket'
);

-- A table over each NetCDF file in ctd/
CREATE EXTERNAL TABLE ctd_s3 STORED AS NC LOCATION 's3://my-bucket/ctd/*.nc';
```

The admin user can also read a bucket by URL, for example
`read_netcdf('s3://my-bucket/ctd/*.nc')`. Other users get "permission denied". See
[Query Data on S3](https://maris-development.github.io/beacon/docs/2.1.0/guides/query-s3).

**The whole archive on S3.** Connect the bucket as the datasets directory. Set
`BEACON_S3_DATASETS=true` and `BEACON_S3_BUCKET`, and give the credentials in the `AWS_*`
variables. A path such as `ctd/cast_001.nc` then reads `s3://<bucket>/ctd/cast_001.nc`. See
[Configuration](https://maris-development.github.io/beacon/docs/2.1.0/server/configuration#s3-object-storage).

### 3. Query it from Python

```bash
pip install beacon-api
```

```python
from beacon_api import Client

client = Client("http://localhost:5001", basic_auth=("admin", "securepassword"))

query = client.sql_query("""
    SELECT time, depth, temperature
    FROM ctd
    WHERE depth < 100
""")

# Write the result to a Parquet file
query.to_parquet("ctd_shallow.parquet")

# Or read the result as a pandas DataFrame
df = query.to_pandas_dataframe()
```

Select the output that you need. `to_csv()` and `to_geoparquet()` also write a file. The same query
works on the S3 table: write `FROM ctd_s3`.

### Query a public server

This server needs no account. It holds the World Ocean Database:

```python
from beacon_api import Client

client = Client("https://beacon-wod.maris.nl")

df = client.sql_query(
    'SELECT time, latitude, depth, temperature FROM "easy-wod" WHERE temperature > 20 LIMIT 5'
).to_pandas_dataframe()
```

### Query with JSON instead of SQL

`POST /api/query` also takes a typed JSON query. Build it in a client program or a query builder.
You write no SQL string:

```bash
curl -X POST http://localhost:5001/api/query \
  -u admin:securepassword \
  -H "Content-Type: application/json" \
  -d '{
    "select": ["time", "latitude", "longitude", "temperature"],
    "from": { "netcdf": { "paths": ["ctd/**/*.nc"] } },
    "filters": [{ "column": "temperature", "min": 20, "max": 35 }],
    "limit": 10,
    "output": { "format": "csv" }
  }'
```

Both interfaces compile to the same plan. See the
[JSON Query DSL](https://maris-development.github.io/beacon/docs/2.1.0/api/querying/json).

### Other clients

There is a
[TypeScript SDK](https://maris-development.github.io/beacon/docs/2.1.0/connect/typescript), a
[terminal client](https://maris-development.github.io/beacon/docs/2.1.0/connect/cli), and an
Arrow Flight SQL endpoint for JDBC and ADBC tools.

## BeaconDB (beta)

BeaconDB is the Beacon engine as a Python package. It needs no server and no Docker. It is in beta:
the Python API and the `beacon.db` file format can change in a new release.

```bash
pip install beacondb
```

```python
import beacondb

# A file-backed database (created if missing). Use ":memory:" for a temporary one.
con = beacondb.connect("beacon.db")

# Files on a local disk. A path is relative to the working directory.
con.sql("SELECT * FROM read_netcdf('ctd/**/*.nc') WHERE depth < 100").df()

# Files on S3. The secret holds the credentials of one bucket.
con.execute("""
    CREATE SECRET my_bucket (TYPE S3, KEY_ID 'your-access-key', SECRET 'your-secret-key',
                             REGION 'eu-west-1', SCOPE 's3://my-bucket')
""")
con.sql("SELECT * FROM read_netcdf('s3://my-bucket/ctd/*.nc') WHERE depth < 100").df()
```

Read a result as rows with `fetchall()`, as Arrow with `.arrow()`, or as a dataframe with `.df()`
or `.pl()`. BeaconDB can also `ATTACH` a Beacon server and join your files with its tables. See
[Getting started with BeaconDB](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/getting-started)
and [Read from S3](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/s3).

## Formats

| | Formats |
| --- | --- |
| Table files | Parquet, GeoParquet, CSV / TSV, Arrow IPC, ODV ASCII |
| Array files | NetCDF, HDF5, Zarr, GeoTIFF / COG |
| Versioned tables | Delta Lake, Apache Iceberg, Icechunk |

Each format reads from a local disk and from S3. See
[All formats](https://maris-development.github.io/beacon/docs/2.1.0/formats/). A
[plugin](https://maris-development.github.io/beacon/docs/2.1.0/sql/plugins) can add a format.

## Next steps

| | |
| --- | --- |
| Name your files as tables and views | [External Tables](https://maris-development.github.io/beacon/docs/2.1.0/data-sources/external-tables) · [Views](https://maris-development.github.io/beacon/docs/2.1.0/server/view) |
| Set ports, storage and limits | [Configuration](https://maris-development.github.io/beacon/docs/2.1.0/server/configuration) |
| Decide who reads what | [Access Control](https://maris-development.github.io/beacon/docs/2.1.0/security/access-control) |
| Write queries | [SQL Reference](https://maris-development.github.io/beacon/docs/2.1.0/sql/) · [REST API](https://maris-development.github.io/beacon/docs/2.1.0/api/querying/) |
| Move from an xarray loop | [Coming from xarray](https://maris-development.github.io/beacon/docs/2.1.0/coming-from-xarray) |

Documentation home: <https://maris-development.github.io/beacon/>

## Contributing

Beacon is a Rust workspace. A build needs Rust 1.95 or later, PROJ 9.6.2 or later, `pkg-config` and
the protobuf compiler (`protoc`). Build and test it:

```bash
git clone --recurse-submodules https://github.com/maris-development/beacon.git
cd beacon
cargo build --release -p beacon-server
cargo test
```

The server binary is `target/release/beacon-server`. To build BeaconDB, run `maturin develop` in
`beacon-db/beacon-db-py`. See
[Building from source](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/building).

Send issues and pull requests to [GitHub](https://github.com/maris-development/beacon/issues). Open
an issue first for a large change. The issue lets you discuss the approach.

## License

Beacon uses the **GNU Affero General Public License v3.0** (AGPL-3.0). Read [LICENSE](LICENSE).

The clients under `beacon-clients/` use **Apache-2.0**. Read
[beacon-clients/LICENSE](beacon-clients/LICENSE). They speak HTTP and Arrow Flight SQL to a
server, so they link no engine code.
