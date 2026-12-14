---
description: Read an Apache Iceberg table with read_iceberg() or an external table.
---

# Apache Iceberg

An Iceberg table is a directory with a `metadata` directory and Parquet data files. Beacon reads the
metadata, and then reads only the files of one snapshot. Beacon does not write Iceberg. Create the
table with an Iceberg writer, such as Spark, PyIceberg or iceberg-rust.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_iceberg` | `ICEBERG` | No |

## Read with a table function

```sql
SELECT count(*) FROM read_iceberg('iceberg/ocean_profiles');

-- Read one snapshot
SELECT count(*) FROM read_iceberg('iceberg/ocean_profiles', 3821550127947089060);
```

See [`read_iceberg`](/docs/2.1.0/sql/table-functions#read-iceberg).

## As an external table

```sql
CREATE EXTERNAL TABLE ocean_profiles
STORED AS ICEBERG
LOCATION 'iceberg/ocean_profiles';
```

`LOCATION` names the table directory, not a glob or a metadata file. Declare no columns. See
[Options](#options) and [`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write a result

`COPY TO` does not write Iceberg, and an Iceberg table accepts no `INSERT`. Write a result as
[Parquet](/docs/2.1.0/formats/parquet), or use a
[managed table](/docs/2.1.0/sql/managed-tables).

## Options

Set the option in `CREATE EXTERNAL TABLE ... OPTIONS (...)`.

| Option | Values | Default | What it does |
| --- | --- | --- | --- |
| `snapshot_id` | A whole number, for example `3821550127947089060` | The current snapshot | Read this snapshot. |

Without `snapshot_id`, Beacon reads the current snapshot for each query. The
[table keys](/docs/2.1.0/formats/#table-keys) do not apply to an Iceberg table.

## Learn more

The [Iceberg reference](/docs/2.1.0/formats/iceberg-reference) gives the details:

- [A table from another system](/docs/2.1.0/formats/iceberg-reference#a-table-from-another-system)
- [Filters and columns](/docs/2.1.0/formats/iceberg-reference#filters-and-columns)
- [Storage](/docs/2.1.0/formats/iceberg-reference#storage) and
  [limitations](/docs/2.1.0/formats/iceberg-reference#limitations)
