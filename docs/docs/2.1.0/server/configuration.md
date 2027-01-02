---
description: Full reference of the BEACON_* environment variables. It covers the server, engine, storage, S3, Flight SQL, crawlers and formats, with their defaults.
---

# Configuration

You configure Beacon with **environment variables** only. There is no
configuration file. Beacon reads every option below from the environment at
startup. An unset variable takes the default from this page.

::: info
Every setting uses a `BEACON_*` name. The S3 credential variables are the
exception. They use the standard `AWS_*` names, so they work with your AWS tools.
See [S3 object storage](#s3-object-storage).
:::

## Server

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_HOST` | `0.0.0.0` | IP address the HTTP API listens on. |
| `BEACON_PORT` | `5001` | Port the HTTP API listens on. |
| `BEACON_WORKER_THREADS` | `8` | Number of threads of the query runtime. This runtime plans and runs queries, and hosts the crawlers and the file statistics. |
| `BEACON_API_THREADS` | `4` | Number of threads of the API runtime. This runtime serves HTTP and Flight SQL. A long query does not block it. |
| `BEACON_LOG_LEVEL` | `info` | Log level: `trace`, `debug`, `info`, `warn`, `error`, or `off`. Case does not matter. The level applies to all Beacon crates. At `debug` and `trace`, loud dependencies such as DataFusion, Arrow, `object_store`, and hyper stay at `info`. An unknown value stops the server at startup. |
| `BEACON_LOG_OUTPUT` | `both` | Where Beacon writes its logs: `stdout`, `file`, or `both`. Case does not matter. `file` writes only the rolling log file. See [Log files](#log-files). An unknown value stops the server at startup. |
| `RUST_LOG` | _(unset)_ | Full log filter, in [`tracing-subscriber` EnvFilter](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html) syntax (e.g. `debug,datafusion=trace`). It replaces `BEACON_LOG_LEVEL`. Use it to see the dependency logs that `BEACON_LOG_LEVEL` holds back. An invalid value prints a warning, and Beacon uses `BEACON_LOG_LEVEL`. |
| `BEACON_BASE_PATH` | _(empty)_ | Optional URL path prefix for the home page, the HTTP API, the OpenAPI document and the Swagger UI (e.g. `/beacon`). Useful behind a reverse proxy. Normalized to exactly one leading slash and no trailing slash, so `beacon`, `/beacon`, and `/beacon/` are equivalent. Only URL-safe characters are allowed (letters, digits, `-`, `_`, `.`, `~`, and `/` as a separator); any other character causes Beacon to exit at startup with a descriptive error. |
| `BEACON_WEB_UI_DIR` | `web` | Directory holding the built admin web UI. Served at `{BEACON_BASE_PATH}/admin` when the directory exists, and skipped otherwise. Resolved relative to the working directory (`/beacon/web` in the Docker image). |

## Admin

The admin credentials protect the write operations. This covers DDL and DML over
HTTP, and the admin endpoints.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_ADMIN_USERNAME` | `beacon-admin` | Super-user username for management endpoints. |
| `BEACON_ADMIN_PASSWORD` | `beacon-password` | Super-user password, **change this in production**. |

## Authentication & access control

Beacon adds role-based access control on top of the super-user above. It gives
read-only users and roles in SQL. It gives grants and denies on a table or a path.
It also gives anonymous access and optional OIDC. The
[Access Control guide](/docs/2.1.0/security/access-control) holds the full
model and the SQL reference. These variables control it:

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_AUTH_ENFORCE` | `false` | Enforce read authorization (default-deny). When `false`, authorization is a no-op. |
| `BEACON_AUTH_ANONYMOUS_ENABLED` | `true` | Allow unauthenticated requests as the built-in `anonymous` user. |
| `BEACON_OIDC_ENABLED` | `false` | Accept OIDC bearer tokens in addition to local passwords. |
| `BEACON_OIDC_ISSUER` | _(none)_ | Expected token issuer. |
| `BEACON_OIDC_JWKS_URL` | _(none)_ | JWKS endpoint used to validate token signatures. |
| `BEACON_OIDC_AUDIENCE` | _(none)_ | Expected audience; validated only when set. |
| `BEACON_OIDC_ROLES_CLAIM` | `realm_access.roles` | Token claim (dot-path) holding role names. |
| `BEACON_OIDC_USERNAME_CLAIM` | `preferred_username` | Token claim holding the username. |
| `BEACON_OIDC_JWKS_CACHE_TTL_SECS` | `300` | How long to cache the issuer's JWKS. |

## Secrets

The master key encrypts the stored credentials at rest. It covers the
`password` of an external
[SQL database table](/docs/2.1.0/data-sources/sql-databases). You need
the key to create a database table with a password. Without the key, Beacon
rejects that `CREATE`.

The key also encrypts the persistent secrets and the credentials of the
attached catalogs. Without the key, Beacon stores the credentials of an
attached catalog as clear text. See
[After a restart](/docs/2.1.0/data-sources/attach#after-a-restart).

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_SECRETS_KEY` | _(none)_ | Base64-encoded **32-byte** key (e.g. `openssl rand -base64 32`). If set, it must decode to exactly 32 bytes or Beacon exits at startup. Losing or changing it makes previously stored credentials undecryptable, recreate those tables with the new key. |

## Plugins <Badge type="warning" text="beta" />

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_PLUGINS` | _(empty)_ | Comma list of `name=source`. At startup, Beacon installs each plugin that is not yet installed. An entry that is not `name=source` stops the server. See [Plugins](/docs/2.1.0/sql/plugins#install-at-startup). |

## Query engine

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_ENABLE_SQL` | `true` | Enable the raw SQL query interface. Set to `false` to disable it (the JSON query API stays available). |
| `BEACON_VM_MEMORY_SIZE` | `8192` | Working memory (MB) available to the query engine. More is better for larger datasets and memory-heavy operations such as spatial joins and `GROUP BY`. |
| `BEACON_DEFAULT_TABLE` | `default` | Table queried when a request omits the source. Only applies to the JSON query API, SQL queries must always specify a source. |
| `BEACON_ENABLE_PUSHDOWN_PROJECTION` | `true` | Push column projection down into file readers so only requested columns are decoded. |
| `BEACON_ENABLE_ND_PIPELINE` | `true` | Enable the N-dimensional pipeline optimizer for zarr/netcdf reads: sink element-wise projections below the grid broadcast so `lat * 2` and similar run on the coordinate axis instead of the full cross-product. The base nd pipeline always runs; this only enables the node-rewriting optimization. |
| `BEACON_BATCH_SIZE` | `64000` | Batch size, in rows, for NetCDF reads (local and MPIO). |
| `BEACON_TYPE_WIDENING_STRATEGY` | `default` | The rule a schema merge applies to a column that two files type in two ways. `default` widens inside one family: a wider integer, a finer timestamp, a longer string. It refuses a boolean beside a number and a number beside a string, and it reads every integer beside a `Float32` as `Float64`. `numpy` promotes as `numpy.result_type` does: a boolean joins the numbers, `Float16` joins the floats, a narrow integer beside a `Float32` stays a `Float32`, a number beside a string reads as text, and a date beside a timestamp is a timestamp. numpy resolves the set of types of a column at once, so the listing order does not change the result. `numpy` reads every schema in one pass, as `keep_first` does. An unknown value logs a warning and reads as `default`. An external table without the [`type_widening` keys](/docs/2.1.0/sql/create-external-table#schema-inference) also uses this variable. See [a column has two types](/docs/2.1.0/troubleshooting#a-column-has-two-types-across-the-files). |
| `BEACON_TYPE_WIDENING_ON_CONFLICT` | `fail` | What a schema merge does with a column that two files type in two families, such as a number and a timestamp. `fail` refuses the collection and names the column, both types and both files. `keep_first` keeps the type of the first file, casts every other file to it, and reads a value that type cannot hold as null. A pair the strategy widens, such as `Int32` beside `Float64`, widens either way. An unknown value logs a warning and reads as `fail`. An external table without the [`type_widening` keys](/docs/2.1.0/sql/create-external-table#schema-inference) also uses this variable. See [a column has two types](/docs/2.1.0/troubleshooting#a-column-has-two-types-across-the-files). |

### The default table

Beacon fills the `BEACON_DEFAULT_TABLE` name only when the name is free. At startup
it puts an empty stand-in table there. The stand-in keeps a JSON query without a
`from` field from a missing-table error.

To put your own table under that name, drop the stand-in first:

```sql
DROP TABLE "default";
CREATE EXTERNAL TABLE "default" STORED AS PARQUET LOCATION 'obs/**/*.parquet';
```

Beacon then leaves the name alone. Your table holds it after a restart, because
startup adds a stand-in only for a free name. Drop your table and Beacon puts a
stand-in back on the next start.

A `CREATE` on a name that a table holds fails, the stand-in included. This covers
`CREATE TABLE`, `CREATE EXTERNAL TABLE`, `CREATE VIEW` and
`CREATE MATERIALIZED VIEW`. The error names the stand-in and tells you to drop it.

Three forms take a name that a table holds. `CREATE EXTERNAL TABLE IF NOT EXISTS`
keeps the table and reports success. `CREATE OR REPLACE EXTERNAL TABLE` and
`CREATE OR REPLACE VIEW` overwrite it.

### SQL result-stream coalescing

A query can produce small record batches. Beacon merges them into larger batches
before it streams them to the client. This gives more throughput on a result with
many small batches.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_SQL_STREAM_COALESCE_ENABLED` | `true` | Enable coalescing of the SQL result stream. |
| `BEACON_SQL_STREAM_COALESCE_TARGET_ROWS` | `65536` | Target rows per coalesced batch. |
| `BEACON_SQL_STREAM_COALESCE_FLUSH_TIMEOUT_MS` | `25` | Max time (ms) to wait while accumulating rows before flushing a partial batch. |
| `BEACON_SQL_STREAM_COALESCE_MAX_ROWS` | `262144` | Hard upper bound on rows per coalesced batch. |

## Arrow Flight SQL

Beacon also gives an [Arrow Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html)
endpoint on its own port. Clients such as JetBrains DataGrip and the Python ADBC
driver use it. See [Connect](/docs/2.1.0/connect/datagrip). Flight
SQL authenticates with a bearer token. The HTTP API works differently.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_FLIGHT_SQL_ENABLE` | `true` | Enable the Arrow Flight SQL server. |
| `BEACON_FLIGHT_SQL_HOST` | `0.0.0.0` | Address the Flight SQL server binds to. |
| `BEACON_FLIGHT_SQL_PORT` | `32011` | Port the Flight SQL server listens on. |
| `BEACON_FLIGHT_SQL_ALLOW_ANONYMOUS` | `false` | Allow unauthenticated Flight SQL sessions. |
| `BEACON_FLIGHT_SQL_TOKEN_TTL_SECS` | `3600` | Lifetime (seconds) of an issued session token. |
| `BEACON_FLIGHT_SQL_STATEMENT_TTL_SECS` | `300` | Lifetime (seconds) of a server-side statement handle. |
| `BEACON_FLIGHT_SQL_PREPARED_STATEMENT_TTL_SECS` | `900` | Lifetime (seconds) of a prepared-statement handle. |

## MCP server <Badge type="warning" text="beta" />

Beacon serves the Model Context Protocol at `/mcp`. The MCP server is in development. See
[MCP server](/docs/2.1.0/connect/mcp).

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_MCP_ENABLED` | `true` | Serve the MCP endpoint. `false`, `0` or `off` turns it off. |
| `BEACON_MCP_ALLOWED_HOSTS` | _(empty)_ | Comma-separated `Host` values that `/mcp` accepts in addition to the loopback hosts. `*` accepts every host. |

## Storage and data directories

Beacon keeps all local state under one root directory.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_DATA_DIR` | `./data` | Root directory for all local data. |

Beacon creates and uses these paths under `BEACON_DATA_DIR`:

| Path | Purpose |
| --- | --- |
| `datasets/` | Local [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory) (the files you query in place). `file://` paths name this directory. |
| `tables/beacon.db` | The single-file tables store: catalog, managed table data and persistent secrets. |
| `tables/beacon-auth.json` | The users, roles and grants. |
| `tmp/` | Temporary files (e.g. materialized query output). |
| `plugins/` | The installed [plugins](/docs/2.1.0/sql/plugins), one folder for each plugin. |

With Docker, Beacon keeps only the subdirectories that you mount. Mount `tables/` and `plugins/`,
and `datasets/` for local datasets:

```bash
-v ./datasets:/beacon/data/datasets \
-v ./tables:/beacon/data/tables \
-v ./plugins:/beacon/data/plugins
```

Without a mount, a new container starts without that part. See
[What each volume keeps](/docs/2.1.0/getting-started#what-each-volume-keeps).

### Upload size limit

The admin API uploads files into the datasets directory. Beacon refuses a file above this limit
with `413`.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_MAX_UPLOAD_BYTES` | `53687091200` (50 GiB) | Maximum size, in bytes, of one uploaded file. Beacon accepts a file of exactly this size. `0` turns the limit off. |

- Give the value as a number of bytes, for example `10737418240` for 10 GiB. A unit such as
  `10GiB` stops the server at startup.
- The limit applies to a single upload and to the sum of the parts of a chunked upload.
- A chunked upload does not send the file size first. Beacon refuses the upload at the part that
  goes above the limit.
- Beacon deletes the parts of a refused upload. No file stays in the datasets directory.

### Datasets directory cache <Badge type="tip" text="New in 2.1" />

The datasets directory cache keeps file handles open and can keep data blocks in memory. It makes
reads from NFS and from slow disks faster. See
[Datasets on NFS or slow disks](/docs/2.1.0/server/performance-tuning#datasets-on-nfs-or-slow-disks).

The settings apply to a local datasets directory only. Beacon ignores them for a datasets directory on S3
(`BEACON_S3_DATASETS=true`). Beacon checks the values against their limits only when
`BEACON_DATASETS_CACHE_ENABLED` is `true`. Each value must always be a valid number or size.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_DATASETS_CACHE_ENABLED` | `false` | Turn the cache on for the local datasets directory. Ignored for a datasets directory on S3. |
| `BEACON_DATASETS_CACHE_MAX_OPEN_FILES` | `256` | Target number of open file handles in the cache. The cache can hold more for a short time. The value must be `1` or more. |
| `BEACON_DATASETS_CACHE_HANDLE_IDLE_SECS` | `30` | Beacon closes a handle after this number of seconds without a read. The value must be `1` or more. |
| `BEACON_DATASETS_CACHE_REVALIDATE_MS` | `1000` | After this number of milliseconds, Beacon compares a cached file with the file on disk again. |
| `BEACON_DATASETS_CACHE_BLOCK_SIZE` | `0` | Block size of the block cache. `0` turns the block cache off. Another value must be a power of two from `4KiB` to `16MiB`. |
| `BEACON_DATASETS_CACHE_BLOCK_CACHE_SIZE` | `256MiB` | Memory limit of the block cache. When the block cache is on, the value must be equal to or more than `BEACON_DATASETS_CACHE_BLOCK_SIZE`. |

The two size values accept a number of bytes, or a number with a unit such as `KiB` or `MiB`.
`MB` means 1000000 bytes, and `MiB` means 1048576 bytes. Upper case and lower case are equal, and
a space before the unit is permitted. Examples are `1048576`, `1MiB` and `1 MiB`.

When the cache is on, a value outside these limits stops the server at startup. A value that is not
a valid number or size always stops the server at startup. The error message names the variable.

## Log files

By default, Beacon writes each log line to two places at the same time:

- **stdout**, which Docker collects. Read it with `docker logs -f beacon`.
- a **rolling log file** in the `logs/` directory.

Set `BEACON_LOG_OUTPUT` to select the places:

| Value | stdout | Log file |
| --- | --- | --- |
| `both` (default) | Yes | Yes |
| `stdout` | Yes | No |
| `file` | No | Yes |

With `stdout`, Beacon does not create the `logs/` directory. Use `stdout` in a container when the platform collects the logs.

The file name carries the date, for example `logs/beacon.log.2026-08-19`. Beacon starts a new file
each day. Beacon never deletes an old file. Remove old files yourself.

::: warning The log directory is fixed
`BEACON_DATA_DIR` does not move the log files. The path is always `logs/`, below the working
directory. In the Docker image the working directory is `/beacon`, so the files are in
`/beacon/logs/`.
:::

`BEACON_LOG_LEVEL` and `RUST_LOG` control how much Beacon writes. See [Server](#server). When both
places are on, the file and stdout get the same lines. The file holds no ANSI colour codes.

### Read the log through the API

Beacon also keeps the newest 10,000 log lines in memory. It keeps fewer when the lines are long. A
restart clears them. The **Logs** tab of the [admin UI](../connect/web-admin-ui.md) shows them. Only
the super-user can read them:

```bash
curl -u beacon-admin:beacon-password "http://localhost:5001/api/admin/logs?level=warn&limit=50"
```

The result is a JSON array with the newest line first.

| Parameter | Description |
| --- | --- |
| `level` | The least important level: `error`, `warn`, `info`, `debug` or `trace`. The default is `trace`. |
| `search` | A text in the message, the module or a field, such as a query ID. Case does not matter. |
| `requests` | `false` leaves out the lines of HTTP requests that did not fail. The default is `true`. |
| `limit` | The most lines to return. The default is 200 and the maximum is 10,000. |

`BEACON_LOG_LEVEL` and `RUST_LOG` select the lines here too. `BEACON_LOG_OUTPUT` has no effect on
them. Beacon does not keep the log lines of the requests for this endpoint.

::: warning A log line can contain the text of a query
Beacon writes the SQL text of each query to the log. Keep secrets out of a query.
:::

### Write the log files to your machine

Mount a host directory on `/beacon/logs`:

::: code-group

```bash [docker run]
docker run -d \
    --name beacon \
    -p 5001:5001 \
    -v ./logs:/beacon/logs \
    ghcr.io/maris-development/beacon:v2.1.0
```

```yaml [docker-compose.yml]
services:
    beacon:
        image: ghcr.io/maris-development/beacon:v2.1.0
        container_name: beacon
        ports:
            - "5001:5001"
        volumes:
            - ./logs:/beacon/logs
```

:::

The dated files then appear in `./logs` on your machine. The files stay there after you remove the
container. On Linux, give the directory write permission for the container user first.

## S3 object storage

Set `BEACON_S3_DATASETS=true` to put the **datasets directory** on an S3-compatible
bucket. A path with no scheme then names the bucket, not the local `datasets/` directory. Beacon
finds and queries every file in the bucket. This works like a local datasets directory. A
`file://` path still names the local `datasets/` directory. See
[Local paths](/docs/2.1.0/data-sources/object-storage#local-paths). Beacon creates the local
`datasets/` directory at startup, also with a datasets directory on S3.
`tables/beacon.db` and `tmp/` stay on local disk. `BEACON_DATA_DIR` therefore
still applies.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_S3_DATASETS` | `false` | Use an S3-compatible bucket as the datasets directory. When `false`, the local filesystem is used. |
| `BEACON_S3_BUCKET` | _(none)_ | Bucket name. **Required** when `BEACON_S3_DATASETS=true`; Beacon exits at startup if it is missing. Never inferred from the endpoint. |
| `BEACON_S3_ENABLE_VIRTUAL_HOSTING` | `false` | Use virtual-hosted-style addressing (bucket in the host) instead of path-style (`{endpoint}/{bucket}/{key}`). |
| `BEACON_S3_ALLOW_HTTP` | `true` | Allow plain `http://` endpoints (useful for local MinIO; disable for production). |
| `BEACON_S3_DATA_LAKE` | `false` | Deprecated name of `BEACON_S3_DATASETS`. It still works. Beacon logs a warning at startup. |

### S3 credentials and endpoint (`AWS_*`)

Beacon opens the bucket with `AmazonS3Builder::from_env()` from object-store. The
credentials, the endpoint and the region therefore come from the standard AWS
environment chain.

These cover the **datasets directory itself**, which is what every query reads through. Paths in SQL
stay relative to the root of that bucket, so a client never names the bucket and never supplies a
credential. See [Object Storage](/docs/2.1.0/data-sources/object-storage).

| Variable | Default | Description |
| --- | --- | --- |
| `AWS_ENDPOINT` | _(none)_ | S3-compatible endpoint URL, e.g. `https://s3.amazonaws.com` or `http://minio:9000`. The bucket is always taken from `BEACON_S3_BUCKET`, never parsed from this URL. |
| `AWS_REGION` | _(none)_ | S3 region. (Note: `AWS_DEFAULT_REGION` is **not** used, set `AWS_REGION`.) |
| `AWS_ACCESS_KEY_ID` | _(none)_ | Access key. Only required when the object store needs authentication. |
| `AWS_SECRET_ACCESS_KEY` | _(none)_ | Secret key. Only required when the object store needs authentication. |
| `AWS_SKIP_SIGNATURE` | _(none)_ | Set to `true` to send unsigned requests, useful for public/anonymous buckets. |

## Crawler

A [crawler](/docs/2.1.0/server/crawlers) finds the files under a prefix. It
then registers them as external tables.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_CRAWLER_ENABLE` | `true` | Master switch for crawler scheduling and event triggers. When `false`, crawlers can still be defined and run on demand, but no background tasks are spawned. |
| `BEACON_CRAWLER_DEFAULT_INTERVAL_SECS` | `900` | Fallback poll interval (seconds) for an event-driven crawler on a deployment where storage events are unavailable. |

## File statistics

An external table with the option `use_statistics_pruning` keeps the value range of each column in
each file. A query on the table then prunes the files that cannot match. See
[File statistics](/docs/2.1.0/internals/file-statistics).

Each table sets its own refresh interval with `statistics_refresh_interval`. These variables apply
to all tables:

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_FILE_STATS_ENABLE` | `true` | Master switch. When `false`, no table keeps statistics, Beacon starts no background task, and `ANALYZE FILES` is an error. |
| `BEACON_FILE_STATS_CONCURRENCY` | one quarter of the cores, minimum 2 | The files that Beacon reads at the same time, over all tables. The refreshes use part of the machine, so they do not compete with queries. Increase this value above your core count for data in object storage. |
| `BEACON_FILE_STATS_MAX_REFRESHES` | `2` | The tables that refresh their statistics at the same time. The other tables wait for a free slot. |

## CORS

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_CORS_ALLOWED_METHODS` | `GET,POST,PUT,DELETE,OPTIONS` | Allowed HTTP methods. |
| `BEACON_CORS_ALLOWED_ORIGINS` | `*` | Allowed origins. |
| `BEACON_CORS_ALLOWED_HEADERS` | `Content-Type,Authorization` | Allowed request headers. |
| `BEACON_CORS_EXPOSE_HEADERS` | `x-beacon-query-id` | Response headers exposed to browser JS on cross-origin requests. The default lets a cross-origin UI (e.g. the Vite dev server) read the `x-beacon-query-id` the SDK surfaces. |
| `BEACON_CORS_ALLOWED_CREDENTIALS` | `false` | Allow credentials. |
| `BEACON_CORS_MAX_AGE` | `3600` | Preflight cache duration (seconds). |

## File formats

These settings tune one format each. See
[Performance Tuning](/docs/2.1.0/server/performance-tuning) to know when to
change them.

### NetCDF

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_NETCDF_ENABLE_STATISTICS` | `true` | Compute and cache per-file statistics used for query pruning. |

### HDF5

A NetCDF-4 file is an HDF5 file. Beacon reads `.h5` and `.hdf5` through a pure-Rust reader.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_HDF5_ENABLE_STATISTICS` | `true` | Compute per-file statistics used for query pruning. |
| `BEACON_HDF5_CONVENTION` | `none` | The vendor layout every HDF5 table reads on top of the container. `none` reads the container alone and inspects no file. `optodas` reads an ASN OptoDAS acquisition file: it names the axes of the payload, adds the `time` and `distance` columns the file describes, and decodes the payload to the unit the file records. A table sets its own with `OPTIONS ('convention' 'optodas')`. |
| `BEACON_HDF5_UNIFY_PHONY_DIMENSIONS` | `true` | Name every axis a plain HDF5 file leaves unnamed by its length, over the whole file, so two groups broadcast together. Set it to `false` to keep one dimension per length per group. A file that names its dimensions, such as any netCDF-4 file, is unaffected. |

The reader also reads two layouts the netCDF data model cannot express: a nested group,
and a compound dataset. See [HDF5](/docs/2.1.0/formats/hdf5).

### Zarr

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_ZARR_ENABLE_STATISTICS` | `true` | Compute per-file statistics used for query pruning. |

A store answers from its `actual_range` metadata where it can. Where it cannot, it reads only its
rank-0 and rank-1 arrays — the coordinates a `WHERE` clause names. A data grid of rank 2 or higher
is never read, so a scan costs what it always did. Turn statistics off for a collection of many
small stores, where even a rank-1 read per store adds up.

`valid_min` and `valid_max` are never used as a range. They state which values are *valid*, not
which values a store holds, so a store may hold values outside them.

## API documentation metadata

These settings change the metadata of the OpenAPI document and of the Swagger and
Scalar UIs. Your deployment can therefore brand its own API docs. You recompile
nothing. Every setting is optional. The title and the description have defaults.

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_API_TITLE` | `Beacon Rest API` | API document title. The home page shows it as its heading. |
| `BEACON_API_DESCRIPTION` | _(built-in summary)_ | API document description. |
| `BEACON_API_TERMS_OF_SERVICE` | _(none)_ | Terms-of-service URL. |
| `BEACON_API_CONTACT_NAME` | _(none)_ | Contact name. |
| `BEACON_API_CONTACT_URL` | _(none)_ | Contact URL. |
| `BEACON_API_CONTACT_EMAIL` | _(none)_ | Contact email. |
| `BEACON_API_LICENSE_NAME` | _(none)_ | License name. |
| `BEACON_API_LICENSE_URL` | _(none)_ | License URL. |
| `BEACON_API_LICENSE_IDENTIFIER` | _(none)_ | SPDX license identifier. |

## Miscellaneous

| Variable | Default | Description |
| --- | --- | --- |
| `BEACON_ENABLE_SYS_INFO` | `false` | Expose host system information (CPU, memory) via the API. |
