---
description: Read CSV and TSV files with read_csv() or an external table, and write them with COPY TO.
---

# CSV / TSV

Beacon reads `.csv` and `.tsv` files and writes CSV files. Beacon infers the column types from the
file contents.

- The first row must be a header row with the column names.
- A file must use UTF-8 encoding.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_csv` | `CSV` | Yes |

## Read with a table function

```sql
SELECT * FROM read_csv('stations/*.csv');

-- Tab-separated, and sample 500 rows for the column types
SELECT * FROM read_csv(['stations/*.tsv'], '\t', 500);
```

`read_csv` samples `128000` rows for the column types by default. See
[`read_csv`](/docs/2.1.0/sql/table-functions#read-csv).

This query reads `obs/profiles.csv` of the [sample data](/docs/2.1.0/sql/sample-data):

```sql
SELECT platform_code, time, depth, temperature
FROM read_csv('obs/*.csv')
ORDER BY platform_code, time, depth
LIMIT 3;
```

```text
+---------------+---------------------+-------+-------------+
| platform_code | time                | depth | temperature |
+---------------+---------------------+-------+-------------+
| 6900001       | 2024-03-14T10:00:00 | 5.0   | 8.4         |
| 6900001       | 2024-03-14T10:00:00 | 50.0  | 8.1         |
| 6900001       | 2024-06-20T09:30:00 | 5.0   | 15.2        |
+---------------+---------------------+-------+-------------+
```

Check the inferred types. A code with only digits, such as `6900001`, becomes a number:

```sql
SELECT arrow_typeof(platform_code) AS platform_code,
       arrow_typeof(time)          AS time,
       arrow_typeof(depth)         AS depth
FROM read_csv('obs/*.csv')
LIMIT 1;
```

```text
+---------------+--------------+---------+
| platform_code | time         | depth   |
+---------------+--------------+---------+
| Int64         | Timestamp(s) | Float64 |
+---------------+--------------+---------+
```

## As an external table

```sql
CREATE EXTERNAL TABLE stations
STORED AS CSV
LOCATION 'stations/**/*.csv'
OPTIONS ('delimiter' '\t', 'infer_records' '5000');
```

See [Options](#options) and [`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write with COPY TO

```sql
COPY (SELECT * FROM stations) TO 'exports/stations.csv' STORED AS CSV;
```

The file holds a header row. See [`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

Set a read option in `CREATE EXTERNAL TABLE ... OPTIONS (...)`. Set a write option in
`COPY ... OPTIONS (...)`.

| Option | Use | Values | Default | What it does |
| --- | --- | --- | --- | --- |
| `delimiter` | Read, write | One character, or `\t`, `\n`, `\r`, `\0`, `\\` | `,` | The field separator. |
| `infer_records` | Read | A whole number | `1000` | The rows that Beacon samples for the column types. |

The [table keys](/docs/2.1.0/formats/#table-keys) also work on a CSV table.
