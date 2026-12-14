---
description: The small sample tables and files that the SQL Reference examples use. Create them in BeaconDB or on a server, then run each example yourself.
---

# Sample data

The examples of the SQL Reference use two small tables and five files. Each result on these pages
comes from this data. Create the data, then run an example and compare the result.

## The tables

`ocean_profiles` holds 12 measurements of 3 floats. Each float has 2 profiles with 2 depths.
One temperature is `NULL`. `platform_metadata` names 2 of the floats and one other platform.

```sql
CREATE TABLE ocean_profiles (
    platform_code VARCHAR,
    time          TIMESTAMP,
    latitude      DOUBLE,
    longitude     DOUBLE,
    depth         DOUBLE,
    temperature   DOUBLE,
    salinity      DOUBLE,
    quality_flag  INT
);

INSERT INTO ocean_profiles VALUES
    ('6900001', '2024-03-14T10:00:00', 52.1,   3.2,   5,  8.4, 34.6, 1),
    ('6900001', '2024-03-14T10:00:00', 52.1,   3.2,  50,  8.1, 34.8, 1),
    ('6900001', '2024-06-20T09:30:00', 52.3,   3.4,   5, 15.2, 34.5, 1),
    ('6900001', '2024-06-20T09:30:00', 52.3,   3.4,  50, 11.7, 34.7, 2),
    ('6900002', '2024-03-02T14:00:00', 57.4,  -5.1,   5,  9.1, 35.1, 1),
    ('6900002', '2024-03-02T14:00:00', 57.4,  -5.1, 200,  9.6, 35.3, 1),
    ('6900002', '2024-06-11T13:15:00', 57.6,  -5.3,   5, 12.8, 35.0, 1),
    ('6900002', '2024-06-11T13:15:00', 57.6,  -5.3, 200, NULL, 35.3, 9),
    ('6900003', '2023-11-05T08:00:00', 45.2, -20.4,   5, 16.3, 35.8, 1),
    ('6900003', '2023-11-05T08:00:00', 45.2, -20.4, 500, 11.2, 35.6, 1),
    ('6900003', '2024-06-28T07:45:00', 45.5, -20.1,   5, 18.9, 35.9, 1),
    ('6900003', '2024-06-28T07:45:00', 45.5, -20.1, 500, 11.0, 35.6, 1);

CREATE TABLE platform_metadata (
    platform_code VARCHAR,
    platform_name VARCHAR,
    ocean_basin   VARCHAR
);

INSERT INTO platform_metadata VALUES
    ('6900001', 'North Sea float', 'North Sea'),
    ('6900002', 'Hebrides float',  'North Atlantic'),
    ('6900004', 'Biscay glider',   'North Atlantic');
```

On a server, a super-user runs these statements. They create two
[managed tables](/docs/2.1.0/sql/managed-tables).

## The files

The examples with a [read function](/docs/2.1.0/sql/table-functions) read these files in the
[datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory):

| File | Holds |
| --- | --- |
| `ctd/float_6900001.nc` | The 4 rows of float `6900001`, with salinity |
| `ctd/float_6900002.nc` | The 4 rows of float `6900002`, with salinity |
| `wod/float_6900003.nc` | The 4 rows of float `6900003`, without salinity |
| `obs/profiles.parquet` | All 12 rows |
| `obs/profiles.csv` | All 12 rows |

## Create the data in BeaconDB

Save the SQL above as `sample_data.sql`. This script creates the tables in `sample.db` and writes
the files to the `datasets` folder:

```python
import os
import beacondb

os.makedirs("datasets/ctd", exist_ok=True)
os.makedirs("datasets/wod", exist_ok=True)
os.makedirs("datasets/obs", exist_ok=True)

con = beacondb.connect("sample.db", datasets="datasets")
for statement in open("sample_data.sql").read().split(";"):
    if statement.strip():
        con.execute(statement)

# NetCDF stores the time in microseconds, so that Beacon reads it back as a timestamp
columns = "arrow_cast(time, 'Timestamp(Microsecond, None)') AS time, latitude, longitude, depth"
for code, folder, extra in [("6900001", "ctd", ", temperature, salinity"),
                            ("6900002", "ctd", ", temperature, salinity"),
                            ("6900003", "wod", ", temperature")]:
    con.sql(f"SELECT {columns}{extra} FROM ocean_profiles "
            f"WHERE platform_code = '{code}' ORDER BY time, depth"
            ).to_netcdf(f"datasets/{folder}/float_{code}.nc")

everything = con.sql("SELECT * FROM ocean_profiles ORDER BY platform_code, time, depth")
everything.to_parquet("datasets/obs/profiles.parquet")
everything.to_csv("datasets/obs/profiles.csv")
```

Then query the data:

```python
con.sql("SELECT count(time) AS n FROM read_netcdf('ctd/*.nc')").fetchall()   # [(8,)]
```

## How to read a result

A result shows as a table under its query:

```sql
SELECT DISTINCT platform_code FROM ocean_profiles ORDER BY platform_code;
```

```text
+---------------+
| platform_code |
+---------------+
| 6900001       |
| 6900002       |
| 6900003       |
+---------------+
```

- `NULL` is a null value.
- A floating-point value shows with at most 6 decimals. Beacon returns the full value.
- A timestamp shows in ISO 8601, such as `2024-03-14T10:00:00`.
- A query with no `ORDER BY` can return its rows in a different order. Most examples therefore sort
  the rows.
