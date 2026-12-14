---
description: Read a Delta Lake table with read_delta() or an external table, and append rows with INSERT INTO.
---

# Delta Lake

A Delta Lake table is a directory. It holds a `_delta_log` transaction log and Parquet data files.
Beacon reads the log, so you get consistent snapshots and time travel. The table must already exist.
Create it with a Delta writer, such as delta-rs or Spark.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_delta` | `DELTA` | No, use `INSERT INTO` |

## Read with a table function

```sql
SELECT count(*) FROM read_delta('delta/ocean_profiles');

-- Read version 12
SELECT count(*) FROM read_delta('delta/ocean_profiles', 12);
```

See [`read_delta`](/docs/2.1.0/sql/table-functions#read-delta).

## As an external table

```sql
CREATE EXTERNAL TABLE ocean_profiles
STORED AS DELTA
LOCATION 'delta/ocean_profiles';
```

`LOCATION` names the table directory, not a glob. Declare no columns. See [Options](#options) and
[`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write with INSERT INTO

`COPY TO` does not write Delta. Append rows to a registered table with `INSERT INTO`:

```sql
INSERT INTO ocean_profiles
SELECT * FROM read_parquet('staging/new_profiles.parquet');
```

Each insert commits a new Delta version. Insert only into a table at the latest version. See
[Write with INSERT INTO](/docs/2.1.0/formats/delta-lake-reference#write-with-insert-into).

## Options

Set an option in `CREATE EXTERNAL TABLE ... OPTIONS (...)`. Set one of the two.

| Option | Values | Default | What it does |
| --- | --- | --- | --- |
| `version` | A whole number, for example `12` | The latest version | Read this Delta version. |
| `timestamp` | An RFC 3339 time, for example `2026-01-01T00:00:00Z` | The latest version | Read the last version at or before this time. |

`version` wins if you set both. Without them, the table follows the latest version. The
[table keys](/docs/2.1.0/formats/#table-keys) do not apply to a Delta table.

## Learn more

The [Delta Lake reference](/docs/2.1.0/formats/delta-lake-reference) gives the details:

- [Storage backends](/docs/2.1.0/formats/delta-lake-reference#storage-backends)
- [Remove a Delta table](/docs/2.1.0/formats/delta-lake-reference#remove-a-delta-table)
- [Limitations](/docs/2.1.0/formats/delta-lake-reference#limitations)
