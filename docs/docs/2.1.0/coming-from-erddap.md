---
description: Beta. Use Beacon next to ERDDAP. Read ERDDAP tabledap datasets as tables, translate a tabledap request to SQL, and combine ERDDAP data with other data.
---

# Coming from ERDDAP <Badge type="warning" text="beta" />

::: warning Beta. In development
ERDDAP tables are in development. They can change in a new release without notice. See
[ERDDAP data source](/docs/2.1.0/data-sources/erddap).
:::

If you know ERDDAP, you know most of the ideas of Beacon. A tabledap dataset is a table. A
constraint in the URL is a `WHERE` clause. Beacon does not replace ERDDAP. Beacon reads an ERDDAP
dataset as an external table. See [ERDDAP data source](/docs/2.1.0/data-sources/erddap).

## When to use which

| Task | Use |
| --- | --- |
| Publish a dataset with a catalog, search and many file types | **ERDDAP** |
| Join two datasets, or a dataset and a table | **Beacon** |
| Query thousands of NetCDF or Parquet files as one table | **Beacon** |
| Compute an aggregate, for example a mean for each month | **Beacon** |

## ERDDAP words in Beacon

| ERDDAP | Beacon |
| --- | --- |
| A tabledap dataset | A table |
| `datasetID` | The table name |
| A dataset in `datasets.xml` | A `CREATE EXTERNAL TABLE` statement |
| `EDDTableFromNcFiles` | An external table `STORED AS NETCDF` over a [glob](/docs/2.1.0/sql/paths-and-globs) |
| `EDDTableFromErddap` | An external table `STORED AS ERDDAP` |
| A variable | A column |
| Global attributes | Table metadata. `title` gives the table comment |
| `long_name` and `units` | The column comment |
| A griddap dataset | An array file that Beacon reads as a table. See [Arrays to tables](/docs/2.1.0/arrays-to-tables) |
| A constraint, for example `&time>=2002-01-01` | A `WHERE` clause |
| The list of variables in the URL | The `SELECT` list |
| `orderBy("time")` | `ORDER BY time` |
| `distinct()` | `SELECT DISTINCT` |
| A file type, for example `.csv` or `.nc` | An output format. See [Export Query Results](/docs/2.1.0/guides/export-results) |
| `NaN` as a missing value | `NULL` |

## Read an ERDDAP dataset

Create an external table over the dataset URL:

```sql
CREATE EXTERNAL TABLE bottles STORED AS ERDDAP
  LOCATION 'https://coastwatch.pfeg.noaa.gov/erddap/tabledap/erdGlobecBottle';
```

Beacon reads the variables and their attributes from ERDDAP. You do not declare columns.

## Translate a tabledap request

This ERDDAP request and this SQL query ask for the same rows:

::: code-group

```text [ERDDAP]
https://coastwatch.pfeg.noaa.gov/erddap/tabledap/erdGlobecBottle.csv
  ?cruise_id,ship,time,temperature0
  &time>=2002-05-01T00:00:00Z
  &time<=2002-05-31T23:59:59Z
  &ship="New_Horizon"
```

```sql [Beacon]
SELECT cruise_id, ship, time, temperature0
FROM bottles
WHERE time BETWEEN TIMESTAMP '2002-05-01 00:00:00' AND TIMESTAMP '2002-05-31 23:59:59'
  AND ship = 'New_Horizon';
```

:::

Beacon sends the column list and these filters to ERDDAP. ERDDAP then returns only the matching
rows. [Pushdown](/docs/2.1.0/data-sources/erddap#pushdown) lists the filters that Beacon sends.

Some differences:

- In SQL, put a text value in single quotes. ERDDAP uses double quotes.
- Write a time as a `TIMESTAMP` literal.
- A filter that ERDDAP cannot run, for example an `OR`, still works. Beacon applies it to the rows
  that ERDDAP returns.

## Do more than one request can do

SQL can combine an ERDDAP dataset with other data. For example, join the bottles with a table of
ships that you keep yourself:

```sql
SELECT b.cruise_id, b.time, b.temperature0, s.operator
FROM bottles b
JOIN ships s ON s.name = b.ship
WHERE b.time >= TIMESTAMP '2002-05-01 00:00:00';
```

Each query on an ERDDAP table sends a new request to ERDDAP. For repeated queries, keep a local copy
in a [materialized view](/docs/2.1.0/data-sources/erddap#speed-up-repeated-queries).

## Limits

- Beacon reads tabledap datasets only, not griddap.
- Beacon reads public ERDDAP servers only. Beacon sends no credentials.

See also the [Glossary](/docs/2.1.0/glossary).
