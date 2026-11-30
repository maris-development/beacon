"""Exercise Beacon's query output formats.

The first tests compare CSV, Arrow IPC and Parquet with each other and check the HTTP
envelope (content type, download filename, ``x-beacon-query-id`` header).

The value tests read ``outputs/reference.parquet`` (``output_checks.output_reference_table``)
and request it in every output format. The checks in ``output_checks.py`` read each file
with a library that is not Beacon and compare every cell with the reference table.
``formats/test_copy_to.py`` gives the files that ``COPY ... TO`` writes to the same checks.
"""

from __future__ import annotations

import io
import zipfile

import pytest

import output_checks as checks

# A deterministic, ordered projection so every format sees the exact same rows.
QUERY = (
    "SELECT platform, temperature, depth "
    "FROM read_parquet(['obs/*.parquet']) "
    "ORDER BY time LIMIT 100"
)

REFERENCE = "read_parquet(['outputs/reference.parquet'])"
REFERENCE_QUERY = f"SELECT * FROM {REFERENCE} ORDER BY id"


def test_arrow_and_parquet_agree_with_csv(client, sample_data):
    csv_rows = client.sql_rows(QUERY)
    arrow_tbl = client.arrow_table(QUERY)
    parquet_tbl = client.parquet_table(QUERY)

    # Row counts line up (CSV row 0 is the header).
    assert len(csv_rows) - 1 == arrow_tbl.num_rows == parquet_tbl.num_rows == 100

    # Same projection -> same columns, in order.
    assert csv_rows[0] == ["platform", "temperature", "depth"]
    assert arrow_tbl.column_names == ["platform", "temperature", "depth"]
    assert parquet_tbl.column_names == ["platform", "temperature", "depth"]

    # The numeric column matches cell-for-cell between the two binary encodings.
    assert arrow_tbl.column("temperature").to_pylist() == (
        parquet_tbl.column("temperature").to_pylist()
    )
    # ...and matches the CSV rendering once parsed back to floats.
    csv_temps = [float(r[1]) for r in csv_rows[1:]]
    assert csv_temps == [float(v) for v in arrow_tbl.column("temperature").to_pylist()]


def test_full_scan_arrow_row_count(client, sample_data):
    """An unbounded Arrow result returns every generated row."""
    tbl = client.arrow_table("SELECT * FROM read_parquet(['obs/*.parquet'])")
    assert tbl.num_rows == sample_data["total"]


def test_parquet_output_headers(client):
    resp = client.raw({"sql": QUERY, "output": {"format": "parquet"}})
    assert resp.status_code == 200
    assert resp.headers["Content-Type"] == "application/vnd.apache.parquet"
    assert "output.parquet" in resp.headers.get("Content-Disposition", "")
    assert resp.headers.get("x-beacon-query-id")


def test_arrow_output_headers(client):
    resp = client.raw({"sql": QUERY, "output": {"format": "arrow"}})
    assert resp.status_code == 200
    assert resp.headers["Content-Type"] == "application/vnd.apache.arrow.file"
    assert "output.arrow" in resp.headers.get("Content-Disposition", "")


def test_default_output_is_arrow_stream(client):
    """With no ``output`` block the runtime streams zstd-compressed Arrow IPC."""
    resp = client.raw({"sql": "SELECT 1 AS one"})
    assert resp.status_code == 200
    assert resp.headers["Content-Type"].startswith("application/vnd.apache.arrow.stream")
    assert resp.headers.get("x-beacon-query-id")


# --- Values: every output format against the reference table -----------------


def test_csv_output_values(client, output_reference):
    resp = client.raw({"sql": REFERENCE_QUERY, "output": {"format": "csv"}})
    assert resp.status_code == 200, resp.text
    # The response names no charset, so the check decodes the bytes as UTF-8.
    checks.check_csv(resp.content, output_reference)


@pytest.mark.parametrize("fmt", ["arrow", "parquet"])
def test_arrow_and_parquet_output_values(client, output_reference, fmt):
    table = client.arrow_table(REFERENCE_QUERY) if fmt == "arrow" else (
        client.parquet_table(REFERENCE_QUERY)
    )
    checks.check_arrow_table(table, output_reference)


def test_geoparquet_output_values(client, output_reference):
    pytest.importorskip("geopandas")
    fmt = {"geoparquet": {"longitude_column": "longitude", "latitude_column": "latitude"}}
    data = client.query_bytes(REFERENCE_QUERY, fmt)
    checks.check_geoparquet(io.BytesIO(data), output_reference)


def test_netcdf_output_values(client, output_reference, tmp_path):
    pytest.importorskip("netCDF4")
    path = tmp_path / "flat.nc"
    path.write_bytes(client.query_bytes(REFERENCE_QUERY, "netcdf"))
    checks.check_netcdf(path, output_reference)


def test_zarr_output_values(client, output_reference, tmp_path):
    """The HTTP response is the Zarr store in a zip archive."""
    zarr = pytest.importorskip("zarr")
    path = tmp_path / "output.zarr.zip"
    path.write_bytes(client.query_bytes(REFERENCE_QUERY, "zarr"))
    checks.check_zarr(zarr.storage.ZipStore(path, mode="r"), output_reference)


# The grid drops the row with id 6 (time 1, depth 20); the row with id 5 has a null temperature.
ND_QUERY = (
    f"SELECT time, depth, temperature, salinity FROM {REFERENCE} WHERE id <> 6 ORDER BY id"
)
ND_FORMAT = {"nd_netcdf": {"dimension_columns": ["time", "depth"]}}


def _nd_expected(output_reference) -> tuple[list[list], list[list]]:
    """The temperature and salinity grids, with None where no value is written."""
    rows = output_reference.to_pylist()
    width = len(checks.OUTPUT_DEPTHS)
    temperature = [[r["temperature"] for r in rows[t * width:(t + 1) * width]] for t in range(3)]
    salinity = [[r["salinity"] for r in rows[t * width:(t + 1) * width]] for t in range(3)]
    temperature[1][2] = None
    salinity[1][2] = None
    return temperature, salinity


def test_nd_netcdf_output_grid(client, output_reference, tmp_path):
    """ND-NetCDF: the dimension columns become sorted coordinates and each value lands in its cell."""
    netCDF4 = pytest.importorskip("netCDF4")

    path = tmp_path / "nd.nc"
    path.write_bytes(client.query_bytes(ND_QUERY, ND_FORMAT))
    expected = checks.columns(output_reference)
    temperature, salinity = _nd_expected(output_reference)

    with netCDF4.Dataset(path) as ds:
        assert {k: len(v) for k, v in ds.dimensions.items()} == {"time": 3, "depth": 4}
        assert ds["temperature"].dimensions == ("time", "depth")
        assert ds["salinity"].dimensions == ("time", "depth")

        assert ds["time"].units == "milliseconds since 1970-01-01T00:00:00Z"
        assert list(ds["time"][:]) == sorted(set(checks.epoch_ms(expected["time"])))
        assert list(ds["depth"][:]) == sorted(set(expected["depth"]))

        # Compare only the cells that hold a value; the empty cells have their own test.
        got_t = ds["temperature"][:].data.tolist()
        got_s = ds["salinity"][:].data.tolist()
        for t in range(3):
            for d in range(4):
                if temperature[t][d] is not None:
                    assert got_t[t][d] == temperature[t][d], (t, d)
                if salinity[t][d] is not None:
                    assert got_s[t][d] == salinity[t][d], (t, d)


@pytest.mark.xfail(
    strict=True,
    reason="The grid writer fills an empty cell with the type minimum but writes no "
    "_FillValue, so a reader sees -1.8e308 as a real value (grid.rs fill_primitive_slab).",
)
def test_nd_netcdf_output_masks_empty_cells(client, output_reference, tmp_path):
    """A null value and a missing row both read back as masked cells."""
    netCDF4 = pytest.importorskip("netCDF4")

    path = tmp_path / "nd-fill.nc"
    path.write_bytes(client.query_bytes(ND_QUERY, ND_FORMAT))
    temperature, salinity = _nd_expected(output_reference)

    with netCDF4.Dataset(path) as ds:
        assert checks.masked_list(ds["temperature"][:]) == [v for row in temperature for v in row]
        assert checks.masked_list(ds["salinity"][:]) == [v for row in salinity for v in row]


ODV_FORMAT = {
    "odv": {
        "longitude_column": {"column_name": "longitude"},
        "latitude_column": {"column_name": "latitude"},
        "depth_column": {"column_name": "depth", "units": "m"},
        "time_column": {"column_name": "time"},
        "key_column": "station",
        "qf_schema": "SEADATANET",
        "data_columns": [{"column_name": "temperature", "units": "degC"}, {"column_name": "salinity"}],
        "meta_columns": [{"column_name": "platform"}],
    }
}


def _odv_table(text: str) -> tuple[list[str], list[str], list[list[str]]]:
    """Split an ODV spreadsheet into its comment lines, its header and its data rows."""
    lines = text.splitlines()
    comments = [line for line in lines if line.startswith("//")]
    table = [line.split("\t") for line in lines if line and not line.startswith("//")]
    # A file without stations has no column header either.
    return comments, table[0] if table else [], table[1:]


def test_odv_output_values(client, output_reference):
    """ODV: one station per key, sorted into the profile file, with every value in place."""
    resp = client.raw({"sql": REFERENCE_QUERY, "output": {"format": ODV_FORMAT}})
    assert resp.status_code == 200, resp.text
    assert resp.headers["Content-Type"] == "application/zip"

    archive = zipfile.ZipFile(io.BytesIO(resp.content))
    assert sorted(archive.namelist()) == [
        "errors.txt", "profile.txt", "timeseries.txt", "trajectories.txt",
    ]
    # Each station has one time and one position with four depths, so each is a profile.
    for name in ("errors.txt", "timeseries.txt", "trajectories.txt"):
        assert _odv_table(archive.read(name).decode("utf-8"))[2] == [], name

    comments, header, rows = _odv_table(archive.read("profile.txt").decode("utf-8"))
    assert "//<Encoding>UTF-8</Encoding>" in comments
    assert "//<DataType>Profiles</DataType>" in comments
    assert any('label="depth [m]"' in c and 'is_primary_variable="T"' in c for c in comments)
    assert any('label="temperature [degC]"' in c for c in comments)
    assert any('<MetaVariable> label="platform"' in c for c in comments)

    assert header == [
        "Cruise", "Station", "Type", "yyyy-mm-ddThh:mm:ss.sss",
        "Longitude [degrees east]", "Latitude [degrees north]", "time_ISO8601",
        "depth [m]", "temperature [degC]", "salinity", "platform",
    ]
    got = {name: [row[i] for row in rows] for i, name in enumerate(header)}
    expected = checks.columns(output_reference)
    assert len(rows) == output_reference.num_rows

    assert got["Cruise"] == expected["station"]
    stamps = [v.isoformat(timespec="milliseconds") for v in expected["time"]]
    assert got["yyyy-mm-ddThh:mm:ss.sss"] == stamps
    assert got["time_ISO8601"] == stamps
    pairs = {
        "Longitude [degrees east]": "longitude",
        "Latitude [degrees north]": "latitude",
        "depth [m]": "depth",
        "temperature [degC]": "temperature",
        "salinity": "salinity",
    }
    for label, name in pairs.items():
        # A null is an empty field.
        assert [float(v) if v else None for v in got[label]] == expected[name], label
    assert got["platform"] == checks.empty_for_null(expected["platform"])
