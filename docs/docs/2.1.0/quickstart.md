---
description: Deploy a Beacon server in one command, then query it. Or query the public node first, with no setup at all.
---

# Quick Start

This page is for the Beacon server. It does both halves: **[deploy one](#deploy-a-server)**, then
**[query it](#query-a-server)**.

::: info Is the server the right choice?
Use the Beacon server when:

- many users or applications need the same data,
- you must control who reads which table, or
- clients connect over the network, from a notebook, a BI tool or a web application.

Do you work alone, with files on your own machine or in your own bucket? Then
[BeaconDB](/docs/2.1.0/beacondb/getting-started) is faster to start, because it needs no
server. See [Server or BeaconDB?](/docs/2.1.0/server-or-beacondb)
:::

In a hurry? [Query the public node](#query-the-public-node) needs no setup at all. It is the fastest
way to see what a Beacon answers with.

## Deploy a server

One command starts a server and points it at a folder of files:

```bash
docker run -d --name beacon -p 5001:5001 \
  -e BEACON_ADMIN_USERNAME=admin \
  -e BEACON_ADMIN_PASSWORD=securepassword \
  -v ./datasets:/beacon/data/datasets \
  -v ./tables:/beacon/data/tables \
  -v ./plugins:/beacon/data/plugins \
  ghcr.io/maris-development/beacon:v2.1.0
```

The tag `v2.1.0` is the release that this documentation describes. Port `5001` serves the HTTP API.
Add `-p 32011:32011` for Arrow Flight SQL clients, such as DataGrip and ADBC.

Each volume keeps one part of the server:

| Volume | What it keeps |
| --- | --- |
| `./datasets` | The files that you query |
| `./tables` | `beacon.db` with your tables, views and functions, and the users and grants |
| `./plugins` | The installed plugins |

::: warning Without the volumes, a new container starts empty
`docker rm` and an upgrade to a new image make a new container. Without the `./tables` volume, the
new container has no tables, views or users. Without the `./plugins` volume, it has no plugins.
See [What each volume keeps](/docs/2.1.0/getting-started#what-each-volume-keeps).
:::

Copy supported files into `./datasets`. Supported files include `.parquet`, `.nc`, `.zarr` and
`.csv`. Beacon finds them automatically. You register nothing first.

Beacon now serves on [http://localhost:5001](http://localhost:5001). That page is the home page. It
links to the admin UI, the API docs and this documentation.

Open the [admin UI](/docs/2.1.0/connect/web-admin-ui) at
[http://localhost:5001/admin](http://localhost:5001/admin) and log in with the credentials above.
It lists the datasets it found and gives you a query editor.

::: tip SELinux hosts
On a host with SELinux, such as Fedora or RHEL, add `:z` to each bind mount. An example is
`-v ./tables:/beacon/data/tables:z`. Without the flag, Beacon logs `Permission denied` on the
mounted folders. See
[Troubleshooting](/docs/2.1.0/troubleshooting#the-container-reports-permission-denied-on-a-mounted-folder).
:::

::: info Paths are relative to the datasets directory
That mounted `./datasets` directory **is** the root, so a file at `./datasets/obs/a.parquet` is
`obs/a.parquet` in a query. Do not repeat `datasets/` in the path. A path with no scheme always
names this [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). See
[Object Storage](/docs/2.1.0/data-sources/object-storage).
:::

That command starts one server. Put it on a workstation to try it. The same image runs in production
behind a real archive. Continue to **[Deploy a Server](/docs/2.1.0/getting-started)** for Docker
Compose, an S3 store and Kubernetes.

## Query a server

Every server answers plain HTTP, so the lowest-common-denominator client is `curl`:

```bash
curl -X POST http://localhost:5001/api/query \
  -H "Content-Type: application/json" \
  --data @- <<'EOF'
{
  "sql": "SELECT * FROM read_parquet(['**/*.parquet']) LIMIT 10",
  "output": { "format": "csv" }
}
EOF
```

SQL puts text in single quotes. Double quotes name a column. The heredoc (`<<'EOF'`) sends the
JSON as it is, so the single quotes need no escape.

Set `output.format` to `parquet`, `netcdf` or `ipc` to get the result in that format instead.
The interactive API docs are at <http://localhost:5001/swagger/>.

From Python, use the client. You then write no HTTP request by hand:

```bash
pip install beacon-api
```

```python
from beacon_api import Client

client = Client("http://localhost:5001", basic_auth=("admin", "securepassword"))

df = client.sql_query(
    "SELECT * FROM read_parquet(['**/*.parquet']) LIMIT 10"
).to_pandas_dataframe()
```

There are clients for [TypeScript](/docs/2.1.0/connect/typescript), the
[terminal](/docs/2.1.0/connect/cli), and any JDBC or ADBC tool over
[Arrow Flight SQL](/docs/2.1.0/connect/datagrip).

### Query the public node

You do not need your own node to try the SQL. `beacon-wod.maris.nl` is open to everyone, with no
account and no token:

<!-- PUBLIC NODE URL: also in available-nodes/available-nodes.md and below on this page. -->

```python
from beacon_api import Client

client = Client("https://beacon-wod.maris.nl")

df = client.sql_query("""
    SELECT time, latitude, longitude, depth, temperature, salinity
    FROM "easy-wod"
    WHERE temperature > 20
      AND depth < 10
      AND latitude BETWEEN 40 AND 65
      AND longitude BETWEEN -20 AND 20
    LIMIT 10
""").to_pandas_dataframe()

print(df)
```

```text
                     time  latitude  longitude  depth  temperature  salinity
0 1999-09-12 04:27:59.999   42.6919     5.1911    0.0        23.50       NaN
1 1999-09-12 04:27:59.999   42.6919     5.1911    3.0        23.84       NaN
2 1999-09-12 02:52:00.000   42.6961     5.1981    0.0        23.67       NaN
3 1999-09-12 02:52:00.000   42.6961     5.1981    3.0        23.92       NaN
4 1999-09-12 02:52:00.000   42.6961     5.1981    8.0        23.84       NaN
```

That node serves the **World Ocean Database**: 3.3 billion temperature measurements, as files in
object storage. Nothing is downloaded first. Nothing is converted first. The query returns in well
under a second, because the `WHERE` clause prunes whole files before any data is read.

::: info About this node
It accepts anonymous reads and applies a rate limit. Use it to try the SQL, not to run production
work.

The table is `easy-wod`. Quote the name: the hyphen makes it an identifier. Its columns are `time`,
`longitude`, `latitude`, `depth`, `temperature`, `salinity` and `oxygen`.

See [Available nodes](/available-nodes/available-nodes) for the other collections, such as CORA and the
Blue-Cloud nodes.
:::

The same query over HTTP:

```bash
curl -X POST https://beacon-wod.maris.nl/api/query \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT * FROM \"easy-wod\" LIMIT 5", "output": {"format": "csv"}}'
```

### Query more than one server

A Beacon server reads other Beacon servers. `ATTACH` a remote server, then join its tables against
your own files in one statement:

```sql
ATTACH 'beacon://wod.example.org:32011' AS wod;

SELECT local_files.station, local_files.temperature, wod."easy-wod".salinity
FROM read_netcdf('**/*.nc') AS local_files
JOIN wod."easy-wod" ON local_files.time = wod."easy-wod".time;
```

`ATTACH` uses Arrow Flight SQL. The remote server must open its Flight SQL port. It must also permit
the connection. See [ATTACH](/docs/2.1.0/data-sources/attach) for authentication. See
[Remote Tables](/docs/2.1.0/sql/remote-tables) to attach one table instead of a whole
catalog.

## Next

| | |
|---|---|
| **Run it properly** | [Deploy a Server](/docs/2.1.0/getting-started) · [Configuration](/docs/2.1.0/server/configuration) |
| **Name your data** | [Server Setup](/docs/2.1.0/server/) |
| **Write queries** | [SQL Reference](/docs/2.1.0/sql/) |
| **Coming from Python** | [Coming from xarray](/docs/2.1.0/coming-from-xarray) |
