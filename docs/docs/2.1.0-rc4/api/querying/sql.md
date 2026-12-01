# SQL

Beacon runs SQL through DataFusion. A SQL query goes to the same endpoint as a JSON query:

::: code-group

```http [HTTP]
POST /api/query
Content-Type: application/json

{ "sql": "SELECT time, temperature FROM default LIMIT 10" }
```

```python [Python SDK]
from beacon_api import Client

client = Client("https://beacon.example.com")
df = client.sql_query("SELECT time, temperature FROM default LIMIT 10").to_pandas_dataframe()
```

:::

The Python tab uses the [Python SDK](/docs/2.1.0-rc4/connect/python) (`pip install beacon-api`).
The later examples on this page use the same `client`.

:::warning
SQL is on by default. Set the environment variable `BEACON_ENABLE_SQL=false` to switch it off. A
request with `"sql": "..."` then returns an error.
:::

## Query a registered table

List the available tables:

::: code-group

```http [HTTP]
GET /api/tables
```

```python [Python SDK]
tables = client.list_tables()
print(list(tables))
```

:::

Run a SQL query on a table:

::: code-group

```http [HTTP]
POST /api/query
Content-Type: application/json

{
  "sql": "SELECT time, latitude, longitude, temperature FROM default WHERE temperature > 5 LIMIT 1000",
  "output": { "format": "csv" }
}
```

```python [Python SDK]
client.sql_query(
    "SELECT time, latitude, longitude, temperature FROM default WHERE temperature > 5 LIMIT 1000"
).to_csv("result.csv")
```

:::

Inspect the schema of the table:

::: code-group

```http [HTTP]
GET /api/table-schema?table_name=default
```

```python [Python SDK]
schema = client.list_tables()["default"].get_table_schema_arrow()
```

:::

## Query files directly

A table function queries files. You register no table first. Beacon resolves a path against its
dataset root. A path also takes a glob pattern.

The [table function reference](/docs/2.1.0-rc4/sql/table-functions) holds every table
function and its signature. `GET /api/table-functions` is deprecated. It returns an empty list.

### NetCDF

```http
POST /api/query
Content-Type: application/json

{
  "sql": "SELECT time, latitude, longitude FROM read_netcdf(['argo/**/*.nc']) LIMIT 100",
  "output": { "format": "csv" }
}
```

### Zarr

```http
POST /api/query
Content-Type: application/json

{
  "sql": "SELECT time, sst FROM read_zarr(['sst/*/zarr.json']) LIMIT 100",
  "output": { "format": "csv" }
}
```

Predicate pushdown is automatic. Beacon prunes the chunks and slices the coordinate dimensions. It
uses your `WHERE` clause. You configure no extra argument:

```http
POST /api/query
Content-Type: application/json

{
  "sql": "SELECT time, latitude, longitude, sst FROM read_zarr(['sst/*/zarr.json']) WHERE time >= '2025-01-01' LIMIT 1000",
  "output": { "format": "csv" }
}
```

### Parquet

```http
POST /api/query
Content-Type: application/json

{
  "sql": "SELECT * FROM read_parquet(['obs/**/*.parquet']) LIMIT 100",
  "output": { "format": "csv" }
}
```

The other table functions are `read_arrow`, `read_csv`, `read_odv_ascii` and
`read_tiff`. See [Read Files](/docs/2.1.0-rc4/sql/table-functions) for the full
signatures.

## Output formats

See [Querying, Output formats](/docs/2.1.0-rc4/api/querying/#output-formats) for the full list. Put
`output` next to `sql` in the same request body:

::: code-group

```http [HTTP]
POST /api/query
Content-Type: application/json

{
  "sql": "SELECT longitude, latitude, time, temperature FROM default LIMIT 100000",
  "output": {
    "format": {
      "geoparquet": { "longitude_column": "longitude", "latitude_column": "latitude" }
    }
  }
}
```

```python [Python SDK]
client.sql_query(
    "SELECT longitude, latitude, time, temperature FROM default LIMIT 100000"
).to_geoparquet("points.parquet", "longitude", "latitude")
```

:::

## Explain and metrics

Get the physical plan of a SQL query:

::: code-group

```http [HTTP]
POST /api/explain-query
Content-Type: application/json

{ "sql": "SELECT * FROM default LIMIT 10" }
```

```python [Python SDK]
plan = client.sql_query("SELECT * FROM default LIMIT 10").explain()
```

:::

Fetch the metrics after the query. The query ID comes from the `x-beacon-query-id` response header:

```http
GET /api/query/metrics/{query_id}
```

Only the user that ran the query and the super-user get the metrics. Other users get 404.
