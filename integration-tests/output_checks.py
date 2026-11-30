"""The reference table and the per-format checks that the output tests share.

``test_output_formats.py`` gets each file from the HTTP API. ``formats/test_copy_to.py``
writes each file with ``COPY ... TO`` in an embedded ``beacondb``. Both give the file to the
same check, so the two write paths must agree cell by cell.

A library that is not Beacon reads every file. A check imports its reader inside the
function, so a test can skip itself when the reader is absent.
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import json

#: The reference grid: 3 stations (one per time) x 4 depths.
OUTPUT_TIMES = 3
OUTPUT_DEPTHS = [0.0, 10.0, 20.0, 50.0]


def output_reference_table():
    """A small table with known values, nulls, a timestamp and non-ASCII text."""
    import pyarrow as pa

    rows = []
    for t in range(OUTPUT_TIMES):
        for d, depth in enumerate(OUTPUT_DEPTHS):
            i = t * len(OUTPUT_DEPTHS) + d
            rows.append(
                {
                    "id": i,
                    "station": f"ST-{t}",
                    "time": dt.datetime(2024, 1, 1 + t, 6, 30),
                    "longitude": 4.0 + t * 0.5,
                    "latitude": 52.0 + t * 0.25,
                    "depth": depth,
                    # One null temperature and one null platform test the fill handling.
                    "temperature": None if i == 5 else 10.0 + t + d * 0.125,
                    "salinity": 35.0 + d * 0.25,
                    "platform": None if i == 7 else ("Pélagia" if t % 2 == 0 else "Zirfaea"),
                }
            )
    schema = pa.schema(
        [
            ("id", pa.int32()),
            ("station", pa.string()),
            ("time", pa.timestamp("ms")),
            ("longitude", pa.float64()),
            ("latitude", pa.float64()),
            ("depth", pa.float64()),
            ("temperature", pa.float64()),
            ("salinity", pa.float32()),
            ("platform", pa.string()),
        ]
    )
    return pa.Table.from_pylist(rows, schema=schema)


NUMBERS = ("longitude", "latitude", "depth", "temperature", "salinity")


def columns(reference) -> dict[str, list]:
    return {name: reference.column(name).to_pylist() for name in reference.column_names}


def empty_for_null(values) -> list:
    return [v if v is not None else "" for v in values]


def epoch_ms(values) -> list[int]:
    epoch = dt.datetime(1970, 1, 1)
    return [(v - epoch) // dt.timedelta(milliseconds=1) for v in values]


def masked_list(values) -> list:
    """The values of a masked array, with None for a masked cell."""
    import numpy as np

    data = np.ma.masked_invalid(values) if values.dtype.kind == "f" else values
    return [None if v is np.ma.masked else v.item() for v in np.ma.asarray(data).ravel()]


def check_csv(data: bytes, reference) -> None:
    """Header, every value, ISO timestamps; a null is an empty field."""
    rows = list(csv.reader(io.StringIO(data.decode("utf-8"))))
    assert rows[0] == reference.column_names
    body = rows[1:]
    assert len(body) == reference.num_rows
    got = {name: [row[i] for row in body] for i, name in enumerate(rows[0])}
    expected = columns(reference)

    assert got["id"] == [str(v) for v in expected["id"]]
    assert got["station"] == expected["station"]
    assert got["time"] == [v.isoformat() for v in expected["time"]]
    for name in NUMBERS:
        assert [float(v) if v else None for v in got[name]] == expected[name], name
    assert got["platform"] == empty_for_null(expected["platform"])


def check_arrow_table(table, reference) -> None:
    """The types, the nulls and every value are unchanged."""
    assert table.schema.remove_metadata() == reference.schema.remove_metadata()
    assert table.equals(reference)


def check_geoparquet(source, reference) -> None:
    """GeoParquet 1.1 metadata, and a point geometry that holds the coordinates.

    ``source`` is a path or a file object that pyarrow and geopandas can read.
    """
    import geopandas as gpd
    import pyarrow.parquet as pq

    def reopen():
        if hasattr(source, "seek"):
            source.seek(0)
        return source

    geo = json.loads(pq.ParquetFile(reopen()).metadata.metadata[b"geo"])
    assert geo["version"] == "1.1.0"
    assert geo["primary_column"] == "geometry"
    column = geo["columns"]["geometry"]
    assert column["encoding"] == "point"
    assert column["geometry_types"] == ["Point"]
    assert column["bbox"] == [4.0, 52.0, 5.0, 52.5]
    # No "crs" key means OGC:CRS84 (longitude, latitude) in the specification.
    assert "crs" not in column

    frame = gpd.read_parquet(reopen())
    assert frame.crs.to_string() == "OGC:CRS84"
    expected = columns(reference)
    assert list(frame.geometry.x) == expected["longitude"]
    assert list(frame.geometry.y) == expected["latitude"]

    # The source columns stay as they were, next to the geometry.
    table = pq.read_table(reopen())
    assert table.column_names == reference.column_names + ["geometry"]
    assert table.drop(["geometry"]).equals(reference)


def check_netcdf(path, reference) -> None:
    """Flat NetCDF: one ``obs`` dimension, CF time, and a null number is a masked cell.

    A variable-length string has no fill value, so a null string reads back as ``""``.
    """
    import netCDF4

    expected = columns(reference)
    with netCDF4.Dataset(path) as ds:
        assert {k: len(v) for k, v in ds.dimensions.items()} == {"obs": reference.num_rows}
        assert list(ds.variables) == reference.column_names
        assert all(v.dimensions == ("obs",) for v in ds.variables.values())

        assert ds["id"].dtype.str.endswith("i4")
        assert ds["salinity"].dtype.str.endswith("f4")
        for name in ("id",) + NUMBERS:
            assert masked_list(ds[name][:]) == expected[name], name

        time = ds["time"]
        assert time.units == "milliseconds since 1970-01-01T00:00:00Z"
        assert time.calendar == "gregorian"
        assert masked_list(time[:]) == epoch_ms(expected["time"])
        decoded = netCDF4.num2date(
            time[:], time.units, time.calendar, only_use_cftime_datetimes=False
        )
        assert [d.isoformat() for d in decoded] == [v.isoformat() for v in expected["time"]]

        assert list(ds["station"][:]) == expected["station"]
        assert list(ds["platform"][:]) == empty_for_null(expected["platform"])
        assert "_FillValue" not in ds["platform"].ncattrs()


def check_zarr(store, reference) -> None:
    """Flat Zarr v3: one 1-D array per column, and a null holds the fill value.

    A string array has fill value ``""``, so a null string reads back as ``""``.
    """
    import numpy as np
    import zarr

    expected = columns(reference)
    group = zarr.open_group(store, mode="r")
    arrays = dict(group.arrays())
    assert sorted(arrays) == sorted(reference.column_names)
    assert all(a.shape == (reference.num_rows,) for a in arrays.values())
    assert arrays["id"].dtype == np.int32
    assert arrays["salinity"].dtype == np.float32

    for name in ("id",) + NUMBERS:
        array = arrays[name]
        assert masked_list(np.ma.masked_equal(array[:], array.fill_value)) == expected[name], name

    time = arrays["time"]
    assert time.attrs["units"] == "milliseconds since 1970-01-01T00:00:00Z"
    assert time.attrs["calendar"] == "gregorian"
    assert time[:].tolist() == epoch_ms(expected["time"])

    assert list(arrays["station"][:]) == expected["station"]
    assert arrays["platform"].fill_value == ""
    assert list(arrays["platform"][:]) == empty_for_null(expected["platform"])
