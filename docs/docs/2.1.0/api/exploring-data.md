# Explore the catalog (REST API)

Use these endpoints to see the available data on a Beacon server. You run no full query.

**Concepts:**

- **Datasets**: single files, such as one `.nc` file, one `.parquet` file or a Zarr group.
- **Tables**: named tables in Beacon. One table often covers many datasets.
- **Schemas**: Arrow field lists with a name and a type. They give the columns for `select` and
  `filter`.

## System info

::: code-group

```http [HTTP]
GET /api/info
```

```python [Python SDK]
from beacon_api import Client

client = Client("https://beacon.example.com")
info = client.get_server_info()
```

:::

Returns the Beacon version, a summary of the configuration and the number of registered tables.

The Python tab uses the [Python SDK](/docs/2.1.0/connect/python) (`pip install beacon-api`).
The later examples on this page use the same `client`.

## Datasets

### List datasets

```http
GET /api/list-datasets
```

::: info Deprecated alias
`GET /api/datasets` is a deprecated alias of `/api/list-datasets`. Use `/api/list-datasets` in new
code.
:::

The optional query parameters are:

| Parameter | Description |
| --------- | ----------- |
| `pattern` | A glob that filters the paths, for example `*.nc` or `**/*.parquet` |
| `offset` | The offset of the page |
| `limit` | The size of the page |

::: code-group

```http [HTTP]
GET /api/list-datasets?pattern=ctd/**/*.nc&limit=50&offset=0
```

```python [Python SDK]
datasets = client.list_datasets(pattern="ctd/**/*.nc", limit=50, offset=0)

for path, dataset in datasets.items():
    print(path, dataset.get_file_format())
```

:::

### Dataset count

```http
GET /api/total-datasets
```

### Dataset schema

Returns the Arrow schema of one path. The schema holds the fields and the types:

```http
GET /api/dataset-schema?file=ctd/cast_001.nc
```

Use a glob to get one merged schema over several files:

```http
GET /api/dataset-schema?file=ctd/**/*.nc
```

The response is the Arrow schema, in the Arrow serialization form:

```json
{
  "fields": [
    { "name": "TEMP", "data_type": "Float64", "nullable": true, "metadata": {} },
    { "name": "TIME", "data_type": { "Timestamp": ["Microsecond", null] }, "nullable": true, "metadata": {} }
  ],
  "metadata": {}
}
```

The column names are in `.fields[].name`. A simple `data_type` is a string. A type with parameters
is an object with one key. That key holds the arguments. A client can therefore build the exact
type. It parses no display string. Arrow also writes `dict_id` and `dict_is_ordered` for each field.
Those two fields are internal to the dictionary encoding. You can ignore them.

## Tables

### List tables

::: code-group

```http [HTTP]
GET /api/tables
```

```python [Python SDK]
tables = client.list_tables()

for name, table in tables.items():
    print(name, table.get_table_type())
```

:::

### Default table

Beacon uses this table when a query has no `from` field:

```http
GET /api/default-table
```

### Catalogs

`GET /api/tables` lists only the tables of the default schema, `beacon.public`. Ask for the catalog
tree to see the whole namespace. For the super-user, that tree also holds the `system` schema of
Beacon, the `information_schema` and every catalog from an `ATTACH`:

```http
GET /api/catalogs
```

```json
{
  "default_catalog": "beacon",
  "default_schema": "public",
  "catalogs": [
    {
      "name": "beacon",
      "schemas": [
        { "name": "public", "tables": [{ "name": "default", "table_type": "BASE TABLE" }] },
        { "name": "system", "tables": [{ "name": "query_metrics", "table_type": "BASE TABLE" }] }
      ]
    }
  ]
}
```

A table outside `default_catalog`.`default_schema` needs its full name in SQL, for example
`beacon.system.query_metrics`.

This endpoint and `/api/tables` answer per caller. The metadata schemas belong to the super-user
only. Those schemas are `information_schema` and `beacon.system`. Every other caller sees only the
tables with a `SELECT` grant from their roles. A listing therefore shows exactly what that caller
can read. See [Access control](/docs/2.1.0/security/access-control).

### Table schema

```http
GET /api/table-schema?table_name=default
```

The schema holds the table and column comments under the metadata key `comment`. See
[COMMENT ON](/docs/2.1.0/sql/comment-on#read-the-comments).

Beacon resolves the table in the default catalog and schema. Add `catalog` and `schema` for a table
in another place:

```http
GET /api/table-schema?table_name=query_metrics&catalog=beacon&schema=system
```

### Default table schema

The Arrow schema of the default table. Beacon queries that table when a request has no `from`
field:

```http
GET /api/default-table-schema
```

::: info Deprecated alias
`GET /api/query/available-columns` is deprecated. It returns only the column names of the default
table schema. Use `/api/default-table-schema` in new code.
:::

### All tables with schemas

This helps a UI. It can be slow on a large installation:

```http
GET /api/tables-with-schema
```

Each entry has the table name, the columns and the schema metadata:

```json
[
  {
    "table_name": "ctd",
    "columns": [
      {
        "name": "depth",
        "data_type": "Float64",
        "nullable": true,
        "metadata": { "comment": "Depth below the sea surface. Unit: m" }
      }
    ],
    "metadata": { "comment": "CTD casts in the North Sea, 2024" }
  }
]
```

`metadata` holds the same keys as the schema metadata of
[`/api/table-schema`](#table-schema), for example the table comment.

### Table configuration

::: warning Deprecated. No longer supported
`GET /api/admin/table-config` no longer returns the configuration of a table. Beacon rebuilds a
table from its stored definition. That definition holds the credentials and the internal option
keys. It is internal to the engine. It is not an API contract. Beacon therefore never serves it over
HTTP.

The endpoint still exists, for an admin only. It answers `200` with a notice:

```json
{ "message": "Table configuration is no longer supported. ..." }
```

Use `GET /api/table-schema` for the columns of a table and their comments. Use
`GET /api/admin/table-definition` for the statement that created it.
:::

### Table definition

Get the statement that created a table or a view. The endpoint needs the admin credentials:

```http
GET /api/admin/table-definition?table_name=ocean_profiles
```

```json
{
  "table_catalog": "beacon",
  "table_schema": "public",
  "table_name": "ocean_profiles",
  "definition": "CREATE EXTERNAL TABLE ocean_profiles STORED AS PARQUET LOCATION 'ctd/**/*.parquet'"
}
```

Add `catalog` and `schema` for a table outside the default schema. The endpoint runs
`SHOW CREATE TABLE`. Beacon masks each secret option value as `'***'`. The `definition` is `null`
when Beacon has no stored statement for the table. An unknown table gets `404`.

## Functions

List the scalar, aggregate and window functions of a query. The list holds their signatures and
descriptions:

```http
GET /api/functions
```

This is the function catalog of DataFusion. `SHOW FUNCTIONS` reads the same catalog. A table
function such as `read_netcdf` or `read_zarr` is **not** in it. DataFusion does not catalog a table
function.

::: info Deprecated
`GET /api/table-functions` still exists for older clients. No catalog holds a table function. The
endpoint therefore always returns an empty list.
:::

The [table function reference](/docs/2.1.0/sql/table-functions) holds every table
function and its signature. The
[Function Reference](/docs/2.1.0/sql/function-reference) holds the other functions.

## Table lifecycle

**The table lifecycle uses SQL only.** Send SQL DDL to the query endpoint to create, replace or
remove a table:

```http
POST /api/query
Content-Type: application/json

{ "sql": "CREATE EXTERNAL TABLE ctd STORED AS PARQUET LOCATION 'ctd/**/*.parquet'" }
```

```http
POST /api/query
Content-Type: application/json

{ "sql": "DROP TABLE ctd" }
```

A write operation needs the admin credentials, `BEACON_ADMIN_USERNAME` and
`BEACON_ADMIN_PASSWORD`, over HTTP basic auth. An anonymous request is read-only.

## Admin

Every `/api/admin/*` endpoint needs the admin credentials, `BEACON_ADMIN_USERNAME` and
`BEACON_ADMIN_PASSWORD`, over HTTP basic auth. A request without credentials gets `401`.

You can still create, replace and remove a table with authenticated SQL DDL on `/api/query`. See
[Table lifecycle](#table-lifecycle) above. These JSON admin endpoints also exist:

| Method | Path | Purpose |
| ------ | ---- | ------- |
| `GET` | `/api/admin/check` | Check the connection. Returns `{ "is_admin": true }` |
| `GET` | `/api/admin/table-config` | **Deprecated.** It answers a notice. Beacon no longer serves a table configuration |
| `GET` | `/api/admin/table-definition` | Return the statement that created a table. See [Table definition](#table-definition) |
| `POST` | `/api/admin/crawlers` | Define or replace a crawler |
| `GET` | `/api/admin/crawlers` | List every crawler |
| `GET` | `/api/admin/crawlers/{name}` | Return one crawler. Returns `404` for an unknown name |
| `POST` | `/api/admin/crawlers/{name}/run` | Run a crawler once. Returns its crawl report |
| `DELETE` | `/api/admin/crawlers/{name}` | Drop a crawler. Beacon keeps the crawled tables |
| `POST` | `/api/admin/external-tables` | Create an external table from structured fields |
| `POST` | `/api/admin/datasets/upload` | Upload one file. See [Manage files](#manage-files) |
| `GET` | `/api/admin/datasets/download` | Download one file |
| `GET` | `/api/admin/datasets/list` | List the files of the datasets directory |
| `DELETE` | `/api/admin/datasets` | Delete one file or each file that matches a glob. See [Delete files](#delete-files) |
| `GET` | `/api/admin/datasets/storage` | Return the disk space of the datasets directory |

Every example below sends the credentials over HTTP Basic auth, as
`Authorization: Basic <base64(username:password)>`. Only the first example shows the header.

Check that Beacon accepts your credentials:

```http
GET /api/admin/check
Authorization: Basic <base64(username:password)>
```

Create a crawler. This endpoint matches [`CREATE CRAWLER`](/docs/2.1.0/server/crawlers):

```http
POST /api/admin/crawlers
Authorization: Basic <base64(username:password)>
Content-Type: application/json

{ "name": "ctd", "target_prefix": "ctd/", "format_filter": ["parquet"],
  "schedule_secs": 900, "table_naming": "crawler_prefixed" }
```

Create an external table. This endpoint matches
[`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table):

```http
POST /api/admin/external-tables
Authorization: Basic <base64(username:password)>
Content-Type: application/json

{ "name": "observations", "file_type": "PARQUET", "location": "obs/",
  "partition_cols": ["year", "month"] }
```

List the crawlers, or fetch one crawler by name:

```http
GET /api/admin/crawlers
```

```http
GET /api/admin/crawlers/ctd
```

Run a crawler once on demand. It returns its crawl report:

```http
POST /api/admin/crawlers/ctd/run
```

Drop a crawler. Beacon keeps the tables that the crawler created:

```http
DELETE /api/admin/crawlers/ctd
```

### Manage files

The `/api/admin/datasets` routes upload, download and delete files in the datasets directory. Beacon
accepts a file of each format and each extension. Beacon also accepts a file that it cannot read as
a dataset.

| Method | Path | Purpose |
| ------ | ---- | ------- |
| `POST` | `/api/admin/datasets/upload?path=&overwrite=` | Upload one file in one request |
| `GET` | `/api/admin/datasets/download?path=` | Download one file |
| `GET` | `/api/admin/datasets/list?prefix=&pattern=` | List the files |
| `DELETE` | `/api/admin/datasets?path=` | Delete one file or each file that matches a glob |
| `POST` | `/api/admin/datasets/upload/initiate?path=&overwrite=` | Start a chunked upload |
| `PUT` | `/api/admin/datasets/upload/part?upload_id=&part_number=` | Send one part of a chunked upload |
| `POST` | `/api/admin/datasets/upload/complete?upload_id=` | Finish a chunked upload |
| `DELETE` | `/api/admin/datasets/upload?upload_id=` | Cancel a chunked upload |
| `GET` | `/api/admin/datasets/storage` | Return the disk space of the datasets directory |

The `path` query parameter is relative to the datasets directory. Beacon refuses a path that leaves
the datasets directory with `400`. [Delete files](#delete-files) lists the paths that Beacon
refuses.

#### Upload a file

Send the file bytes as the request body. Beacon writes the body to the store as a stream. Beacon
does not hold the full file in memory.

```http
POST /api/admin/datasets/upload?path=ctd/2024/stations.csv
Content-Type: application/octet-stream

<file bytes>
```

Beacon returns `200` with the path and the size in bytes:

```json
{ "path": "ctd/2024/stations.csv", "size": 48213 }
```

| Status | Cause |
| ------ | ----- |
| `200` | Beacon stored the file |
| `400` | The path is not valid |
| `401` | The request has no admin credentials |
| `409` | A file exists at the path. Add `overwrite=true` to replace it |
| `413` | The file is larger than the upload limit |

The upload limit is the `BEACON_MAX_UPLOAD_BYTES` setting. The default limit is 50 GiB.

#### Upload a large file in parts

A chunked upload sends a file in parts. A part that fails can be sent again.

1. Start the upload. Beacon returns an `upload_id` and a `part_size` in bytes.

   ```http
   POST /api/admin/datasets/upload/initiate?path=archive/cruise42.tar.zst
   ```

2. Cut the file into parts of `part_size` bytes. Send each part in sequence. The first part has
   `part_number=1`.

   ```http
   PUT /api/admin/datasets/upload/part?upload_id=<id>&part_number=1
   ```

   Beacon returns `204`. Beacon returns `409` for a part that is out of sequence.

3. Finish the upload. Beacon returns the same body as a single upload.

   ```http
   POST /api/admin/datasets/upload/complete?upload_id=<id>
   ```

To cancel, send `DELETE /api/admin/datasets/upload?upload_id=<id>`. Beacon discards an upload that
receives no request for one hour. Beacon returns `404` for an `upload_id` that it does not know.

#### Download a file

```http
GET /api/admin/datasets/download?path=ctd/2024/stations.csv
```

Beacon returns the file bytes as an attachment. Beacon returns `404` when the file does not exist.

#### List the files

```http
GET /api/admin/datasets/list
```

Beacon returns each file of the datasets directory, in sorted order. Two optional query parameters
make the list smaller:

| Parameter | Purpose |
| --------- | ------- |
| `prefix` | A folder. Beacon returns only the files below this folder. |
| `pattern` | A glob pattern. Beacon returns only the files whose full path matches the pattern. |

The pattern has the same rules as a glob delete. See [Delete files](#delete-files). The pattern
must match the full path, also when you set `prefix`.

```http
GET /api/admin/datasets/list?prefix=ctd/2024
GET /api/admin/datasets/list?pattern=ctd/*.csv
GET /api/admin/datasets/list?prefix=ctd/2024&pattern=*.csv
```

```json
[
  { "path": "ctd/2024/stations.csv", "size": 48211, "last_modified": "2026-12-14T09:30:00+00:00" }
]
```

Beacon returns an empty list when no file matches. Beacon returns `400` for a pattern with a syntax
error and for a prefix that leaves the datasets directory. The call is slow on a large bucket.

#### Storage information

```http
GET /api/admin/datasets/storage
```

For a local datasets directory, Beacon returns the total, used and free space of the disk. For an
S3 bucket, Beacon returns the bucket name, the object count and the total object size. The call is
slow on a large bucket.

### Delete files

`DELETE /api/admin/datasets` deletes files from the datasets directory. The `path` query parameter
is a path or a glob. The path is relative to the datasets directory.

::: warning
A delete is permanent. Beacon does not check if a table uses a file. Make sure that no table reads
the files before you delete them.
:::

Delete one file with a plain path:

```http
DELETE /api/admin/datasets?path=ctd/cruise42/a.nc
```

Beacon returns `204` with no body. Beacon returns `404` when the file does not exist.

Delete each file that matches a glob:

```http
DELETE /api/admin/datasets?path=ctd/*.nc
```

```http
DELETE /api/admin/datasets?path=data/**/*.parquet
```

A `path` with `*`, `?`, `[` or `]` is a glob. The glob follows the rules of the `pattern`
parameter of [List datasets](#list-datasets):

- `*` matches each character, and also `/`. Thus `ctd/*.nc` also matches `ctd/2024/b.nc`.
- `**/` matches zero or more folders. Thus `data/**/*.parquet` also matches `data/a.parquet`.
- `?` matches one character.
- `[abc]` matches one character of the set. Write `[[]` to match a `[` in a file name.

To see the matches first, send the same glob to `/api/list-datasets`. The two results can be
different for a dataset that is a folder, such as a Zarr store. The delete endpoint matches each
file in that folder.

Beacon returns `200` with the result:

```json
{
  "deleted": ["ctd/a.nc", "ctd/2024/b.nc"],
  "failed": []
}
```

| Field | Description |
| ----- | ----------- |
| `deleted` | The paths of the deleted files, in sorted order |
| `failed` | The files that matched and that Beacon did not delete. Each entry has a `path` and an `error` |

The status codes are:

| Status | Cause |
| ------ | ----- |
| `200` | Beacon deleted each file that matched the glob |
| `204` | Beacon deleted the file of a plain path |
| `400` | The path or the glob is not valid |
| `401` | The request has no admin credentials |
| `404` | No file matches. Beacon deleted nothing |
| `500` | The store refused one or more deletes. The body has the same two fields |

Beacon refuses these paths and globs with `400`:

- A path with a `\` character, a `.` segment, a `..` segment or an empty segment.
- A glob with a syntax error, such as `ctd/[a.nc`.

Each path stays in the datasets directory. A glob never matches a file outside the datasets
directory.

Beacon does not stop at the first delete that fails. It tries each file that matched. After a `500`,
read `deleted` and `failed`, correct the cause, and send the request again. Beacon does not restore
a deleted file.

On a local datasets directory, Beacon keeps a folder that became empty.

## OpenAPI

This page holds a selection. The server generates the full request and response shapes. Those shapes
are always current:

- Swagger UI: `/swagger`
- Scalar UI: `/scalar/`
- OpenAPI document: `/openapi.json`

The home page at `/` links to each of these.
