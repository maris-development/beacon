# Querying

Every query goes to one endpoint:

```http
POST /api/query
Content-Type: application/json
```

The request body chooses one of two query styles:

| Style | When to use | Body key |
| ----- | ----------- | -------- |
| [JSON DSL](/docs/2.1.0/api/querying/json) | A client program or a query builder | `select`, `from`, `filters`, … |
| [SQL](/docs/2.1.0/api/querying/sql) | An expert user or an ad-hoc analysis | `sql` |

Both styles use the same `output` field. They also use the same support endpoints.

## Support endpoints

### Validate

Check that a query body is correct. Beacon parses it into a valid query. Beacon does not run it.
This is a check of the structure. It does not check the column types:

```http
POST /api/parse-query
Content-Type: application/json

{ "select": ["time", "temperature"], "limit": 1 }
```

### Explain

Returns the query plan. Beacon does not run the query. Use this to debug and to tune performance:

```http
POST /api/explain-query
Content-Type: application/json

{ "select": ["time", "temperature"], "limit": 1 }
```

### Explain Analyze

**Runs** the query. It then returns the physical plan with the runtime metrics of each operator. The
metrics give the rows, the bytes and the time of each node. This matches `EXPLAIN ANALYZE` in SQL.
The endpoint runs the query. The same SQL rules as `/api/query` therefore apply. A `sql` body fails
when `BEACON_ENABLE_SQL=false`:

```http
POST /api/explain-analyze-query
Content-Type: application/json

{ "select": ["time", "temperature"], "limit": 1 }
```

### Query metrics

Beacon returns a query ID in the `x-beacon-query-id` response header. Use the ID after the query to
fetch the timing and the row count:

```http
GET /api/query/metrics/{query_id}
```

Only the user that ran the query and the super-user get the metrics. Other users get 404.

### See and stop the queries that run now

The super-user can list the queries that run now and stop one of them. The routes do not use the
query workers. They answer also when heavy queries keep all workers busy.

List the queries, oldest first:

```http
GET /api/admin/queries
```

Get one query by its ID. The response is 404 when the query ended:

```http
GET /api/admin/queries/{query_id}
```

Stop a query:

```http
DELETE /api/admin/queries/{query_id}
```

The response is 204. The query then fails with the error `query cancelled`. The client of the query
gets status 409 with that message. A client that already received a part of the result gets a
broken response, not a normal end.

One long read step stops only when it returns. The state is `cancelling` until then.

`beacon.system.running_queries` gives the same list in SQL:

```sql
SELECT query_id, username, state, elapsed_ms
FROM beacon.system.running_queries;
```

The list always contains the query that reads it. Each query has these fields:

| Field | Description |
| --- | --- |
| `query_id` | The ID of the query. It is the value of the `x-beacon-query-id` header. |
| `username` | The user that runs the query. `anonymous` for a caller without credentials. |
| `state` | `planning`, `running` or `cancelling`. |
| `started_at` | The start time in UTC. |
| `elapsed_ms` | The time since the start, in milliseconds. |
| `cpu_time_ms` | The CPU time that the query has used, in milliseconds. |
| `input_rows` | The rows that the scans have read. |
| `input_bytes` | The bytes that the scans have read. It is 0 for a scan that does not count them. |
| `result_num_rows` | The rows that the client has received. |
| `query` | The query as JSON. |

A client that disconnects also stops its query. This includes a query with an output format. A
statement that changes data or tables, such as `DROP TABLE`, is different. It completes after a
disconnect, so a lost connection does not leave it half applied. Only the super-user can stop it,
with the `DELETE` route.

The list also shows a query from `/api/explain-analyze-query`.

### See the queries that failed

`beacon.system.failed_queries` has one row for each query that ended with an error. Only the
super-user can read it:

```sql
SELECT failed_at, username, error, query
FROM beacon.system.failed_queries
ORDER BY failed_at DESC
LIMIT 20;
```

| Field | Description |
| --- | --- |
| `query_id` | The ID of the query. |
| `username` | The user that ran the query. `anonymous` for a caller without credentials. |
| `failed_at` | The time of the error in UTC. |
| `query` | The query as JSON. |
| `execution_time_ms` | The time from the start to the error, in milliseconds. |
| `error` | The error text. Beacon cuts a text of more than 4000 characters. |

A query that a client or the super-user stops is not in the table. An error of the explain routes is not in the
table. An error of a statement that manages users or roles is not in the table. Beacon does not
delete old rows, and a read-only database records no rows.

## Default response: Arrow IPC stream

Without an `output` field, `/api/query` returns an
[Apache Arrow IPC stream](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format).
The content type is `application/vnd.apache.arrow.stream`. This is the fastest format for a later
process.

Client libraries:

- Python SDK: [`execute_streaming()`](/docs/2.1.0/connect/python#stream-large-results). It
  returns a `RecordBatchStreamReader` over this stream.
- Python: [PyArrow `open_stream` / `RecordBatchStreamReader`](https://arrow.apache.org/docs/python/ipc.html)
- Rust: [`arrow-ipc` `StreamReader`](https://docs.rs/arrow-ipc/latest/arrow_ipc/reader/struct.StreamReader.html)
- C++: [`RecordBatchStreamReader`](https://arrow.apache.org/docs/cpp/ipc.html)

## Output formats

Add an `output` field to download one file. Beacon then does not stream Arrow IPC.

### Simple formats

Set `output.format` to `csv`, `parquet`, `netcdf` or `ipc`. The alias of `ipc` is `arrow`.

```http
POST /api/query
Content-Type: application/json

{
  "select": ["time", "temperature"],
  "output": { "format": "csv" }
}
```

### NetCDF with options

The plain name `netcdf` uses the default options. To set options, give `netcdf` as an object.
The option `combine_attrs` writes attribute columns as NetCDF attributes:

```http
POST /api/query
Content-Type: application/json

{
  "select": ["temperature", "temperature.units"],
  "output": {
    "format": {
      "netcdf": { "combine_attrs": "identical" }
    }
  }
}
```

See [attributes in a NetCDF output](/docs/2.1.0/formats/netcdf-reference#attributes-in-a-netcdf-output)
for the values of `combine_attrs`. See
[NetCDF output options](/docs/2.1.0/formats/netcdf-reference#netcdf-output-options) for all options,
for example `compression` and `chunk_rows`.

### GeoParquet

This format writes the geometry columns of the result, for example from `ST_Point`. Without a
geometry column, it makes a point column from a longitude column and a latitude column. The keys
`longitude_column`, `latitude_column`, `geometry_column` and `geometry_encoding` are optional. See
[GeoParquet options](/docs/2.1.0/formats/geoparquet#options).

```http
POST /api/query
Content-Type: application/json

{
  "select": ["longitude", "latitude", "time", "temperature"],
  "output": {
    "format": {
      "geoparquet": {
        "longitude_column": "longitude",
        "latitude_column": "latitude"
      }
    }
  }
}
```

### N-dimensional NetCDF

Builds a multi-dimensional NetCDF file from the result. The named columns become the dimension
axes:

```http
POST /api/query
Content-Type: application/json

{
  "select": ["time", "depth", "temperature"],
  "output": {
    "format": {
      "nd_netcdf": {
        "dimension_columns": ["time", "depth"]
      }
    }
  }
}
```

A cell with no row or a null value holds the largest value of its type. The `_FillValue` attribute
marks that value, so xarray and netCDF4 read the cell as missing.

### ODV (Ocean Data View)

Exports the result as an Ocean Data View collection. Beacon returns a **ZIP archive**. ODV needs the
columns of the station coordinates. It also needs to know the data columns and the metadata columns.
An options object gives this:

```http
POST /api/query
Content-Type: application/json

{
  "select": ["cruise", "longitude", "latitude", "depth", "time", "temperature"],
  "output": {
    "format": {
      "odv": {
        "longitude_column": { "column_name": "longitude" },
        "latitude_column": { "column_name": "latitude" },
        "depth_column": { "column_name": "depth" },
        "time_column": { "column_name": "time" },
        "key_column": "cruise",
        "qf_schema": "SEADATANET",
        "data_columns": [{ "column_name": "temperature" }],
        "meta_columns": []
      }
    }
  }
}
```

Each entry in `*_column`, `data_columns` and `meta_columns` names a result column. An entry can also
hold ODV attributes, such as the units and the quality flag column. `key_column` groups the rows
into ODV stations. `qf_schema` selects the quality flag scheme. You can configure the compression
and the archive. The response is always a ZIP file.

### Zarr

Writes the result as a Zarr v3 store. Each column becomes a 1-D array on one dimension, `obs`. A
Zarr store is a directory, so Beacon returns a **ZIP archive** (`.zarr.zip`).

```http
POST /api/query
Content-Type: application/json

{
  "select": ["time", "depth", "temperature"],
  "output": { "format": "zarr" }
}
```

Open the archive with `xarray.open_zarr(zarr.storage.ZipStore("result.zarr.zip", mode="r"))`, or
unzip it first. A null value is written as the largest value of its type, and the `_FillValue`
attribute marks that value. A null boolean is written as `false`. The format supports numbers,
booleans, strings, dates and timestamps.

`COPY ... TO ... STORED AS ZARR` writes the same store as a directory, not as a ZIP archive.

## Data sources

Most queries use the name of a **registered table**:

```json
{ "from": "default", "select": ["time"] }
```

Both styles also query files directly, without a registered table. See the
[JSON DSL `from` reference](/docs/2.1.0/api/querying/json#choosing-the-data-source-from) and the
[SQL table functions](/docs/2.1.0/api/querying/sql#query-files-directly).
