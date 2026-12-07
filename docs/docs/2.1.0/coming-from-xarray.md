---
description: Replace an xarray or pandas loop over NetCDF files with one SQL statement. Side-by-side translations for open_mfdataset, sel, groupby and to_dataframe.
---

# Coming from xarray

If you already read NetCDF with xarray, Beacon does not replace it. It replaces the loop you write
**before** xarray: the part that opens hundreds of files, harmonizes their columns and concatenates
the result, so that you can start work.

This page puts the two side by side.

## When to reach for which

| Task | Use |
|---|---|
| Subset a large collection down to what fits in memory | **Beacon** |
| Files with one schema each, or a variable that only some files hold | **Beacon** |
| A join across collections, or against a table | **Beacon** |
| Interpolation, regridding, rolling windows, `.plot()` | **xarray** |
| One well-formed gridded file you already have locally | **xarray** |

Most people use both. Beacon makes the collection smaller. It then gives a dataframe to the code you
already have.

## Open a collection

::: code-group

```python [xarray]
import xarray as xr

ds = xr.open_mfdataset(
    "ctd/**/*.nc",
    combine="nested",
    concat_dim="cast",
    parallel=True,
)
```

```sql [Beacon]
SELECT * FROM read_netcdf('ctd/**/*.nc');
```

:::

`open_mfdataset` opens every file to align the coordinates. Beacon reads the metadata and defers
the rest until a query asks for it.

## Subset

::: code-group

```python [xarray]
subset = ds.sel(
    time=slice("2024-01-01", "2024-06-30"),
).where(
    (ds.temperature > 20) & (ds.latitude > 40),
    drop=True,
)
df = subset[["latitude", "longitude", "time", "temperature"]].to_dataframe()
```

```sql [Beacon]
SELECT latitude, longitude, time, temperature
FROM read_netcdf('ctd/**/*.nc')
WHERE time BETWEEN '2024-01-01' AND '2024-06-30'
  AND temperature > 20
  AND latitude > 40;
```

:::

The `WHERE` clause pushes down. Beacon skips files and chunks that cannot match, so the amount of
data it reads follows the filter. `.where(..., drop=True)` runs after the read.

## Aggregate

::: code-group

```python [xarray]
monthly = (
    ds.temperature
      .groupby("time.month")
      .mean()
      .to_dataframe()
)
```

```sql [Beacon]
SELECT date_trunc('month', time) AS month,
       avg(temperature) AS mean_temp,
       count(*)  AS n
FROM read_netcdf('ctd/**/*.nc')
GROUP BY month
ORDER BY month;
```

:::

## The loop that goes away

Beacon replaces this pattern. The files disagree about their variables. `open_mfdataset` then fails.
You write a loop instead:

```python
# Before
import glob, xarray as xr, pandas as pd

frames = []
for path in glob.glob("ctd/**/*.nc", recursive=True):
    ds = xr.open_dataset(path)
    if "temperature" not in ds:            # not every file has it
        continue
    df = ds[["latitude", "longitude", "time", "temperature"]].to_dataframe().reset_index()
    df = df[df.temperature > 20]
    frames.append(df)
    ds.close()

result = pd.concat(frames, ignore_index=True)
```

```python
# After
from beacon_api import Client

client = Client("https://beacon.example.com")

result = client.sql_query("""
    SELECT latitude, longitude, time, temperature
    FROM read_netcdf('ctd/**/*.nc')
    WHERE temperature > 20
""").to_pandas_dataframe()
```

Beacon joins the files by column name. A file without `temperature` gives `NULL` in that column. The read
does not fail. See [UNION BY NAME](/docs/2.1.0/sql/union-by-name).

## Translation table

| xarray | Beacon SQL |
|---|---|
| `xr.open_mfdataset(paths)` | `read_netcdf(paths)` |
| `ds[["a", "b"]]` | `SELECT a, b` |
| `ds.sel(t=slice(x, y))` | `WHERE t BETWEEN x AND y` |
| `ds.where(cond, drop=True)` | `WHERE cond` |
| `ds.isel(t=slice(0, 10))` | `LIMIT 10` |
| `ds.groupby(...).mean()` | `GROUP BY ... ` with `avg(...)` |
| `ds.to_dataframe()` | `.to_pandas_dataframe()` on the client |
| `ds.dims`, `ds.data_vars` | `read_netcdf_schema(paths)` |
| `ds.attrs["title"]` | the `.title` column |
| `ds.temperature.attrs["units"]` | the `temperature.units` column |
| `xr.merge([a, b])` | `JOIN` |
| `ds.to_netcdf(path)` | `to_nd_netcdf(path, dimension_columns=[...])` |

## Things that do not carry over

- **A Beacon result is a table, not a `Dataset`.** The array shape is flattened into rows. See
  [Arrays to tables](/docs/2.1.0/arrays-to-tables) for the row count and the broadcast rule.
- **No `.to_xarray()` on the client yet.** Round-trip through `to_nd_netcdf()` and
  `xr.open_dataset()`, or build a `Dataset` from the dataframe with
  `df.set_index([...]).to_xarray()`.
- **No lazy dask arrays.** The server streams the result instead. Aggregate or filter on the
  server. Then read back what fits in memory.
- **Non-standard calendars are unsupported.** A `noleap` or `360_day` time axis stays numbers. See
  [CF decoding](/docs/2.1.0/cf-decoding#supported-calendars).

## Keep both

The two tools work together. Beacon makes the collection smaller. You then give the result to
xarray:

```python
from beacon_api import Client

client = Client("https://beacon.example.com")

query = client.sql_query("""
    SELECT time, latitude, longitude, depth, temperature
    FROM read_netcdf('ctd/**/*.nc')
    WHERE latitude BETWEEN 40 AND 65
      AND time >= '2024-01-01'
""")

query.to_nd_netcdf("subset.nc", dimension_columns=["depth"])

import xarray as xr
ds = xr.open_dataset("subset.nc")     # back in xarray, on a subset that fits
```

## Next

- [Arrays to tables](/docs/2.1.0/arrays-to-tables): what a dimension does to your row count
- [CF decoding](/docs/2.1.0/cf-decoding): units, packing and fill values
- [Query a file collection](/docs/2.1.0/guides/query-a-collection): the full walkthrough
