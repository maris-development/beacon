---
description: Move a Beacon 2.0.2 server to 2.1.0. The steps before and after the upgrade, and the SQL, settings, plugins and clients that change.
---

# Upgrade from 2.0.2

A 2.0.2 server upgrades in place: change the image tag to `v2.1.0`. Some changes can stop a 2.0.2
setup. This page lists each one, and what to do for it. The
[changelog](/docs/changelog/#v2-1-0) lists all the changes.

## Before you start

1. Stop the 2.0.2 server.
2. Make a copy of the `tables` folder below `BEACON_DATA_DIR`. On the first start, 2.1.0 moves the
   users, the roles and the grants out of `beacon.db`. A 2.0.2 server cannot read them after that.
   Keep the copy until you no longer need to go back to 2.0.2.
3. Convert each BBF table to a different format with the 2.0.2 server. 2.1.0 cannot read BBF. See
   [BBF](#bbf-files).
4. Save the statements of each NetCDF, HDF5 or TIFF table with `PARTITIONED BY`. You create these
   tables again after the upgrade. See [Partitioned tables](#partitioned-tables).
5. Get a 2.1.0 build of each native plugin. See [Plugins](#plugins).

## Start the 2.1.0 server

Change the image tag to `v2.1.0`. Keep the same volumes. Mount the `plugins` folder too, else the
server has no plugins after a new container starts. See
[What each volume keeps](/docs/2.1.0/getting-started#what-each-volume-keeps).

On the first start, the server copies the users, the roles and the grants from `beacon.db` to
`tables/beacon-auth.json`. Then it drops them from `beacon.db`. Include `beacon-auth.json` in your
backups from now on. See [Access control](/docs/2.1.0/security/access-control).

## After the start

### NetCDF and HDF5 tables

NetCDF, HDF5 and TIFF now read through the ND framework. The TIFF columns do not change. For
NetCDF and HDF5, some column types and values change:

- A CF time variable is `Timestamp(Microsecond)`, not `Timestamp(Nanosecond)`.
- Packed values (`scale_factor`, `add_offset`) get the float type of those attributes, for example
  `Float32`.
- `missing_value`, `valid_min`, `valid_max` and `valid_range` turn values into nulls.
- A packed time variable decodes to a timestamp, not to `Float64`.

A stored table keeps its stored column types. Refresh each NetCDF table with a packed time column,
and each HDF5 table with a CF time column:

```sql
REFRESH ctd
```

Else a stored `Float64` column gets the microseconds since 1970, with no error. See
[CF decoding](/docs/2.1.0/cf-decoding).

### Partitioned tables

A NetCDF, HDF5 or TIFF table does not support `PARTITIONED BY`. A query on such a stored table
gives an error. Drop the table and create it again without `PARTITIONED BY`.

### File statistics

The datasets-wide file statistics are gone. Statistics now belong to one external table. To prune
files on statistics, set the option on each table:

```sql
CREATE EXTERNAL TABLE ctd
STORED AS NC
LOCATION 'ctd/**/*.nc'
OPTIONS ('use_statistics_pruning' 'true')
```

See [File statistics](/docs/2.1.0/internals/file-statistics).

## SQL

| 2.0.2 | 2.1.0 |
| ----- | ----- |
| `COUNT(*)` on a NetCDF or HDF5 table | Gives an error. Use `COUNT(column)`. |
| `beacon.system.file_stats`, `beacon.system.file_stats_segments`, `file_statistics(path)` | Gone. Use `table_statistics('<table>')`. |
| `view_dataset_statistics(path)`, `view_external_table_statistics(table_name)`, `view_statistics_cache()` | Gone. Use `table_statistics('<table>')`. |
| `ANALYZE FILES '<prefix>'`, `ANALYZE FILES FORCE` | Gone. Use `ANALYZE FILES [<table>]`. |
| A `read_*()` function prunes on file statistics | No pruning. Use an external table with statistics. |
| `/beacon/data/datasets/obs/a` names the file on the disk | Names `beacon/data/datasets/obs/a` in the datasets directory. Write paths relative to the datasets directory. |
| `COPY ... TO '/x/out.parquet'` writes anywhere on the disk | With a local datasets directory, writes in that directory. |
| Any user reads a path with a URL scheme, such as `s3://`, with a `read_*` function | Only a super-user, also when `BEACON_AUTH_ENFORCE` is off. A read of a table needs only the table grant. |

See [Paths & Globs](/docs/2.1.0/sql/paths-and-globs).

### BBF files

`STORED AS BBF`, `read_bbf`, `read_bbf_schema` and the JSON `bbf` source are gone. At startup, the
server skips a stored BBF table and writes an error in the log. Convert the data with a 2.0.2
server before the upgrade.

## Output

- A NetCDF or HDF5 `COPY` to a local or relative path writes to that path, not under the tmp folder.
- The NetCDF writer writes a null value of a string column as an empty string.
- An attribute above 64 KiB fails a NetCDF write.

## Settings

These settings have no effect in 2.1.0. Remove them:

- `BEACON_FILE_STATS_INTERVAL_SECS`, `BEACON_FILE_STATS_ON_STARTUP`, `BEACON_FILE_STATS_BATCH_FILES`,
  `BEACON_FILE_STATS_TARGET_GROUP_FILES`, `BEACON_FILE_STATS_MIN_GROUP_FILES`,
  `BEACON_FILE_STATS_PREFIX_DEPTH`, `BEACON_FILE_STATS_SCAN_PREFIX`,
  `BEACON_FILE_STATS_DISCOVERY_CHUNK` and `BEACON_FILE_STATS_SCHEMA_CACHE`
- `BEACON_STATS_CACHE_CAPACITY`
- `BEACON_NETCDF_USE_RUST_READER` and `BEACON_HDF5_USE_RUST_READER`
- The table option `use_rust_reader`. Beacon writes a warning for `'false'`.

See [Configuration](/docs/2.1.0/server/configuration) for the new settings.

## Plugins

The plugin SDK ABI is now 7. A 2.1.0 server refuses a native plugin that an older SDK built.
Rebuild each native plugin with the new SDK. See [Plugins](/docs/2.1.0/server/plugins).

A native plugin function now gets each literal argument as `ColumnarValue::Scalar`. A body that
accepts only `ColumnarValue::Array` must also accept a scalar.

## Clients

- `beacondb.connect()` has no `auth`, `username`, `password`, `token`, `admin_username`,
  `admin_password` and `anonymous` arguments. `Connection.connect_as()`, `as_anonymous()`,
  `whoami()` and `auth_enabled` are gone. Use the Beacon server for users and roles.
- The SQLAlchemy URL of `beacondb` refuses a user name and a password.
- The TypeScript client has no `fromBbf`.

## Build from source

A build of Beacon or of `beacondb` needs no netCDF-C or HDF5 library. The `static-netcdf` feature
is gone.
