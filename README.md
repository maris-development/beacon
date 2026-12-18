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
</p>

<p>
<a href="#try-it-in-30-seconds"><b>Try it in 30 seconds</b></a> &nbsp;·&nbsp;
<a href="#query-your-own-files-with-beacondb-beta"><b>Query your own files</b></a> &nbsp;·&nbsp;
<a href="#serve-data-to-a-team-with-a-beacon-server"><b>Start a server</b></a> &nbsp;·&nbsp;
<a href="https://maris-development.github.io/beacon/why-beacon">Why Beacon</a> &nbsp;·&nbsp;
<a href="https://maris-development.github.io/beacon/">Documentation</a>
</p>

</div>

## Try it in 30 seconds

A public Beacon server holds the World Ocean Database: 3.3 billion measurements in one table. You
need no account, no server and no data.

Behind the table are the NetCDF files that NCEI publishes, with
[one folder for each year](https://www.ncei.noaa.gov/data/oceans/ncei/wod/). The files use the CF
ragged array layout. One file holds many casts of different lengths in one long array, with a row
count for each cast. To read one cast, you usually calculate its offset in that array yourself.

Beacon does that calculation. It shows all the files as one table, with one row for each
measurement. You write SQL and download no file.

```bash
pip install beacon-api
```

```python
from beacon_api import Client

client = Client("https://beacon-wod.maris.nl")

df = client.sql_query("""
    SELECT time, latitude, longitude, depth, temperature
    FROM "easy-wod"
    WHERE temperature > 20 AND depth < 10
    LIMIT 5
""").to_pandas_dataframe()

print(df)
```

```text
                        time  latitude  longitude  depth  temperature
0 2013-01-01 03:34:59.999714    18.732    121.966    3.0        25.73
1 2013-01-01 03:34:59.999714    18.732    121.966    4.0        25.73
2 2013-01-01 03:34:59.999714    18.732    121.966    5.0        25.73
3 2013-01-01 03:34:59.999714    18.732    121.966    6.0        25.73
4 2013-01-01 03:34:59.999714    18.732    121.966    7.0        25.73
```

The query has no `ORDER BY`, so the server can send other rows.

Now get each surface temperature of the year 2010:

```python
df = client.sql_query("""
    SELECT longitude, latitude, temperature
    FROM "easy-wod"
    WHERE time >= '2010-01-01' AND time < '2011-01-01' AND depth < 10
""").to_pandas_dataframe()
```

<p align="center">
<img src="docs/public/readme-wod-surface-temperature.webp" alt="A globe that turns. It shows 2.4 million sea surface temperature measurements of the year 2010, colored by temperature." width="460">
</p>

The server found 2,369,690 measurements in 3.3 billion and sent them in about 2 seconds. It sent only
those rows and those three columns. The globe shows the result, with temperature as the color.

## One engine, two forms

Both forms read the same formats and run the same SQL.

| | BeaconDB (beta) | Beacon server |
| --- | --- | --- |
| What it is | A Python package. The engine runs inside your Python process. | A server. Many clients query it over HTTP and Arrow Flight SQL. |
| Use it when | You query files from a script or a notebook, and you want no server. | Many users need the same data, or you control who reads which table. |
| Install | `pip install beacondb` | `docker run ghcr.io/maris-development/beacon` |

See [Server or BeaconDB?](https://maris-development.github.io/beacon/docs/2.1.0/server-or-beacondb)

## Query your own files with BeaconDB (beta)

BeaconDB needs no server and no Docker. A file is a table, on a local disk or on S3. This example
joins two formats in one query. It reads ship measurements from Parquet files and a satellite grid
of sea surface temperature from a Zarr store. It gives each measurement the grid value at the same
position and day.

```bash
pip install beacondb
```

```python
import beacondb

con = beacondb.connect()

# The secret holds the credentials of one bucket.
con.execute("""
    CREATE SECRET my_bucket (TYPE S3, KEY_ID 'your-access-key', SECRET 'your-secret-key',
                             REGION 'eu-west-1', SCOPE 's3://my-bucket')
""")

con.sql("""
    SELECT obs.station, obs.time, obs.temperature AS measured,
           round(avg(grid.analysed_sst) - 273.15, 2) AS satellite
    FROM read_parquet('s3://my-bucket/cruises/*.parquet') AS obs
    JOIN read_zarr('s3://my-bucket/sst/2013-03.zarr') AS grid
      ON  round(grid.lat::double, 2) = round(obs.latitude, 2)
      AND round(grid.lon::double, 2) = round(obs.longitude, 2)
      AND date_trunc('day', grid.time) = date_trunc('day', obs.time)
    GROUP BY obs.station, obs.time, obs.temperature
    ORDER BY obs.station
""").df()
```

```text
  station                time  measured  satellite
0   BS-01 2013-03-01 06:10:00       7.9       7.95
1   BS-02 2013-03-01 11:40:00       8.6       8.13
2   BS-03 2013-03-01 15:05:00       7.4       7.75
```

The bucket and the paths are examples. Use your own. Beacon reads the grid as a table: one row for
each cell, one column for each variable. It downloads only the bytes that the query needs. A local
path works the same: `read_zarr('sst/2013-03.zarr')`.

### Keep the result

```python
result = con.sql("SELECT * FROM read_netcdf('ctd/**/*.nc') WHERE depth < 100")

result.df()                       # pandas
result.pl()                       # polars, needs beacondb[polars]
result.arrow()                    # Arrow
result.to_parquet("shallow.parquet")
result.to_netcdf("shallow.nc")
```

`beacondb.connect("beacon.db")` keeps your tables and views in a file. BeaconDB can also `ATTACH` a
Beacon server and join your files with its tables. BeaconDB is in beta: the Python API and the
`beacon.db` file format can change in a new release. See
[Getting started with BeaconDB](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/getting-started)
and [Read from S3](https://maris-development.github.io/beacon/docs/2.1.0/beacondb/s3).

## Serve data to a team with a Beacon server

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

Port `5001` serves the HTTP API and the admin UI at `/admin`. Add `-p 32011:32011` for Arrow Flight
SQL. Keep the three volumes: `./datasets` holds your files, `./tables` holds your tables and users,
and `./plugins` holds the installed plugins. Without them, a new container starts empty.

### 2. Name your files as tables

Copy files into `./datasets`. Beacon finds them. A path in a query is relative to that directory.

```sql
-- One file
CREATE EXTERNAL TABLE ctd STORED AS NC LOCATION 'ctd/cast_001.nc';

-- Each NetCDF file below ctd/
CREATE EXTERNAL TABLE ctd_all STORED AS NC LOCATION 'ctd/**/*.nc';
```

For files in an S3 bucket, the admin user adds the credentials one time. Clients then query the
table by name. They never hold the credentials.

```sql
-- A persistent secret needs BEACON_SECRETS_KEY on the server.
CREATE PERSISTENT SECRET my_bucket (
    TYPE S3, KEY_ID 'your-access-key', SECRET 'your-secret-key',
    REGION 'eu-west-1', SCOPE 's3://my-bucket'
);

CREATE EXTERNAL TABLE ctd_s3 STORED AS NC LOCATION 's3://my-bucket/ctd/*.nc';
```

Run these statements as the admin user, for example in the query editor of the admin UI. See
[the datasets directory](https://maris-development.github.io/beacon/docs/2.1.0/server/datasets#the-datasets-directory),
[Query Data on S3](https://maris-development.github.io/beacon/docs/2.1.0/guides/query-s3) and
[Configuration](https://maris-development.github.io/beacon/docs/2.1.0/server/configuration#s3-object-storage).

### 3. Query it

**Python.** Install the client with `pip install beacon-api`.

```python
from beacon_api import Client

client = Client("http://localhost:5001", basic_auth=("admin", "securepassword"))

query = client.sql_query("SELECT time, depth, temperature FROM ctd WHERE depth < 100")

df = query.to_pandas_dataframe()        # a pandas DataFrame
query.to_parquet("ctd_shallow.parquet") # or a file: also to_csv, to_netcdf, to_geoparquet
```

**HTTP.** One endpoint takes the SQL and streams the result in the format that you select.

```bash
curl -X POST http://localhost:5001/api/query \
  -u admin:securepassword \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT time, depth, temperature FROM ctd WHERE depth < 100", "output": {"format": "csv"}}'
```

**JSON in place of SQL.** The same endpoint takes a typed JSON query. A client program or a query
builder makes it. You write no SQL string.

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

**Other clients.** There is a
[TypeScript SDK](https://maris-development.github.io/beacon/docs/2.1.0/connect/typescript), a
[terminal client](https://maris-development.github.io/beacon/docs/2.1.0/connect/cli), and an
Arrow Flight SQL endpoint for JDBC and ADBC tools.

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
