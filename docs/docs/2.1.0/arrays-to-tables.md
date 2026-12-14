---
description: How Beacon turns an N-dimensional NetCDF or Zarr variable into SQL rows. The row count, the broadcast rule, attribute columns and the dimensions argument.
---

# Arrays to tables

A NetCDF or Zarr file holds N-dimensional arrays. SQL holds rows. This page specifies the mapping
between the two, because that mapping decides your row count, your column list and your query cost.

Parquet, CSV, Arrow IPC and ODV are already tabular. This page does not apply to them.

## The rule

Beacon picks the variable with the largest data volume. That variable's dimensions become the
**grid**. Every other variable broadcasts onto that grid.

1. **Row count** is the product of the grid dimension sizes.
2. **Each variable becomes one column.** A variable on the full grid maps element for element.
3. **A lower-rank variable repeats.** Its values cycle so that each row gets the value for its
   position along the shared dimensions.
4. **A scalar becomes a constant column.** Every row carries the same value.
5. **Beacon drops a variable outside the grid.** See [Excluded variables](#excluded-variables).

## A worked example

Take a small gridded file, `sst/2024-01.nc`:

```text
dimensions:
    time = 2
    lat  = 3
    lon  = 4

variables:
    double time(time)                 = [1704067200, 1704153600]
    float  lat(lat)                   = [50.0, 51.0, 52.0]
    float  lon(lon)                   = [-4.0, -3.0, -2.0, -1.0]
    float  sst(time, lat, lon)        = 24 values
```

`sst` has the largest volume, so `(time, lat, lon)` is the grid.

```sql
SELECT * FROM read_netcdf('sst/2024-01.nc') LIMIT 5;
```

```text
+------+------+------+--------------+
| lat  | lon  | sst  | time         |
+------+------+------+--------------+
| 50.0 | -4.0 | 13.0 | 1704067200.0 |
| 50.0 | -3.0 | 13.3 | 1704067200.0 |
| 50.0 | -2.0 | 13.6 | 1704067200.0 |
| 50.0 | -1.0 | 13.9 | 1704067200.0 |
| 51.0 | -4.0 | 12.2 | 1704067200.0 |
+------+------+------+--------------+
```

```sql
SELECT count(sst) AS n FROM read_netcdf('sst/2024-01.nc');
```

```text
+----+
| n  |
+----+
| 24 |
+----+
```

24 rows, because `2 × 3 × 4 = 24`. Read the mapping off the table:

- `lon` is 1-D on `lon`. It cycles every 4 rows.
- `lat` is 1-D on `lat`. It repeats each value 4 times, once per `lon`.
- `time` is 1-D on `time`. It repeats each value 12 times, once per `lat × lon`.
- `time` has no `units` attribute, so Beacon does not decode it. It stays a number. See
  [CF decoding](/docs/2.1.0/cf-decoding).

To make this file, write a 24-row query with
[`to_nd_netcdf`](/docs/2.1.0/beacondb/api-reference) in BeaconDB, with `time`, `lat` and `lon` as
the dimension columns.

## Row counts in practice

The row count grows as the product, so it grows fast:

| Grid | Row count |
|---|---|
| `time=2, lat=3, lon=4` | 24 |
| `time=100, lat=180, lon=360` | 6,480,000 |
| `time=365, depth=50, lat=720, lon=1440` | 18,921,600,000 |

Beacon streams the rows and never materializes the whole grid. A filter still costs a scan of the
selected chunks, so narrow the grid before you widen the query. See
[Speed up slow queries](/docs/2.1.0/guides/speed-up-queries).

::: tip This is not a cartesian product across variables
The row count comes from **one** grid, not from every variable multiplied together. Two variables on
the same `(time, lat, lon)` grid give one set of 24 rows with two columns, not 576 rows.
:::

## Attribute columns

Beacon exposes metadata as columns:

- A variable attribute becomes `<variable>.<attribute>`, for example `sst.units`.
- A global file attribute becomes `.<attribute>`, for example `.title`.

An attribute is a scalar. It becomes a constant column. It costs one value, not one value for each
row. Beacon holds the constant. It expands the column only when a consumer needs every row.

The `ctd` files of the [sample data](/docs/2.1.0/sql/sample-data) have attributes on `time`:

```sql
SELECT DISTINCT "time.units", "time.calendar" FROM read_netcdf('ctd/*.nc');
```

```text
+-----------------------------------------+---------------+
| time.units                              | time.calendar |
+-----------------------------------------+---------------+
| microseconds since 1970-01-01T00:00:00Z | gregorian     |
+-----------------------------------------+---------------+
```

`SELECT *` on a file with many variables therefore returns many columns. Take a file with 200
variables. Each variable has two attributes. The result has about 600 columns. Name the columns that
you want:

```sql
SELECT time, lat, lon, sst FROM read_netcdf('sst/*.nc');
```

Projection pushdown then reads only those variables from storage.

## A projection can change the row count

Beacon builds the grid from the columns that a query uses. The select list, the `WHERE` clause and
the aggregates all count. When no used column spans the full grid, the grid gets smaller, and so
does the row count. Take `sst(time, lat, lon)` with 2 × 3 × 4 = 24 rows:

| Query on `read_netcdf('sst/2024-01.nc')` | Rows | Grid |
|---|---|---|
| `SELECT count(*) ...` | Error | none |
| `SELECT count(sst) ...` | 24 | `(time, lat, lon)` |
| `SELECT count(lat) ...` | 3 | `(lat)` |
| `SELECT count(*) ... WHERE lat > -90` | 3 | `(lat)` |
| `SELECT count(*) ... WHERE lat > -90 AND lon > -180 AND time > 0` | 24 | `(time, lat, lon)` |

A query must read at least one column of the file. A `COUNT(*)` with no other column therefore
gives an error:

```text
Error during planning: a NetCDF scan needs at least one file column; use COUNT(column) in place of COUNT(*)
```

A filter on a coordinate changes the count, although it keeps every value. To count the rows of the
full grid, use a column that spans the grid in the same query, for example in a second aggregate:

```sql
SELECT count(*) AS n, max(sst) AS max_sst
FROM read_netcdf('sst/2024-01.nc')
WHERE lat > -90;
```

```text
+----+---------+
| n  | max_sst |
+----+---------+
| 24 | 14.1    |
+----+---------+
```

Coordinates that together span the grid also keep it, as the last row of the table shows. A
subquery does not help: the optimizer removes a column that the outer query does not use.

A filter on an attribute alone gives a scalar grid with one row. The `ctd` files of the
[sample data](/docs/2.1.0/sql/sample-data) have 4 rows each:

```sql
SELECT count(*) AS n FROM read_netcdf('ctd/float_6900001.nc') WHERE "time.units" LIKE 'micro%';
```

```text
+---+
| n |
+---+
| 1 |
+---+
```

Add `count(temperature)` to the same query, and `n` is 4.

To read a coordinate vector alone, name its dimension in the `dimensions` argument. The grid is then
explicit:

```sql
SELECT lat FROM read_netcdf(['sst/2024-01.nc'], ['lat']);
```

```text
+------+
| lat  |
+------+
| 50.0 |
| 51.0 |
| 52.0 |
+------+
```

## The `dimensions` argument

Every nd reader takes an optional second argument: the list of dimensions to read.

```sql
SELECT * FROM read_netcdf(['ctd/**/*.nc'], ['cast', 'level']);
```

The list sets the grid explicitly. **Beacon returns a variable only if the list holds all of that
variable's dimensions.** Everything else is dropped.

Take a CTD file with 100 casts:

```text
dimensions:
    cast = 100, level = 500, history = 4, name_len = 14

variables:
    depth(cast, level)
    temperature(cast, level)
    salinity(cast, level)
    latitude(cast)
    station_name(cast, name_len)
    history_date(history, cast, name_len)
```

| `dimensions` argument | Rows | Columns kept | Columns dropped |
|---|---|---|---|
| `['cast', 'level']` | 50,000 | `depth`, `temperature`, `salinity`, `latitude` | `station_name`, `history_date` |
| `['cast', 'name_len']` | 1,400 | `station_name`, `latitude` | `depth`, `temperature`, `salinity`, `history_date` |
| `['cast']` | 100 | `latitude` | every 2-D and 3-D variable |

`latitude` survives all three, because `cast` is in every list. `depth` needs both `cast` and
`level`, so the second and third lists drop it.

## Excluded variables

Some files hold variables that cannot share one grid. A CF bounds variable is the common case:
`sst(time, lat, lon)` next to `lat_bnds(lat, nv)`. No single grid holds both.

When you write `SELECT *` and give no `dimensions` argument, Beacon picks a grid for you. It chooses
the variable dimension set that, in order:

1. is non-empty,
2. keeps the **most** variables,
3. is the native dimension set of the most variables,
4. holds the largest data volume,
5. was seen first.

Each variable that remains then broadcasts safely.

### A file that names no dimension

A plain HDF5 file carries no dimension scale, so it names no axis at all. Rule 2 then says the
opposite of what it says above: an instrument writes one payload and hundreds of small metadata
variables around it, so the count picks a grid of the metadata and drops the payload.

For such a file, and only for such a file, Beacon moves the volume to the front:

1. is non-empty,
2. holds the largest data volume,
3. keeps the most variables,
4. is the native dimension set of the most variables,
5. was seen first.

One real dimension name is enough to restore the order above. Every NetCDF file names its
dimensions, so none of them moves. A Zarr group moves only when no dimension of the group has a
name from `dimension_names`. See [Dimension names](/docs/2.1.0/formats/zarr-reference#dimension-names).
Beacon writes one `info` line. The line names
the variables that it dropped:

```text
SELECT * auto-selected dimensions ["time", "lat", "lon"]; excluded variables
["lat_bnds", "lon_bnds"] have incompatible dimensions and were omitted.
```

To read a dropped variable, ask for its grid:

```sql
SELECT * FROM read_netcdf('sst/2024-01.nc', ['lat', 'nv']);
```

::: warning An explicit list is never narrowed
Beacon makes the automatic choice only when you give no `dimensions` argument. It uses an explicit
list without change. Does that list mix incompatible dimensions? Then the read fails. Beacon does
not guess.
:::

## Next

- [CF decoding](/docs/2.1.0/cf-decoding): what Beacon does with `scale_factor`, `_FillValue`
  and time units
- [Coming from xarray](/docs/2.1.0/coming-from-xarray): the same operations, side by side
- [NetCDF](/docs/2.1.0/formats/netcdf) and [Zarr](/docs/2.1.0/formats/zarr) for
  format-specific behaviour
