"""NetCDF in, N-dimensional NetCDF out: every cell of the grid is checked against the input.

The input file holds point rows in random order. Three cells of the grid are empty: one
(station, depth) pair has no row, one temperature equals the input ``_FillValue`` and one
quality equals its ``_FillValue``. Beacon reads both fills as null. The output must put each
value in its own cell, and mark every empty cell with a ``_FillValue``, so that netCDF4 and
xarray read it as missing.
"""

from __future__ import annotations

import random

import numpy as np
import pytest

netCDF4 = pytest.importorskip("netCDF4")

STATIONS = [1, 2, 3]
DEPTHS = [0.0, 10.0, 20.0, 30.0]
TEMP_FILL = np.float32(-999.0)
QUAL_FILL = np.int16(-99)
MISSING_ROW = (2, 20.0)
FILL_TEMPERATURE = (1, 10.0)
FILL_QUALITY = (3, 0.0)

# The value variables: their NetCDF type and the fill value the output must declare.
VARIABLES = {
    "temperature": (np.float32, np.finfo(np.float32).max),
    "salinity": (np.float64, np.finfo(np.float64).max),
    "quality": (np.int16, np.iinfo(np.int16).max),
}

QUERY = "SELECT station, depth, temperature, salinity, quality FROM read_netcdf(['nd-roundtrip/obs.nc'])"
FORMAT = {"nd_netcdf": {"dimension_columns": ["station", "depth"]}}


def _rows() -> list[tuple]:
    """One row per (station, depth) cell, except the missing one, in random order."""
    rows = []
    for s in STATIONS:
        for d in DEPTHS:
            if (s, d) == MISSING_ROW:
                continue
            temperature = TEMP_FILL if (s, d) == FILL_TEMPERATURE else np.float32(10 + s + d / 10)
            salinity = 30.0 + s * 0.5 + d / 100
            quality = QUAL_FILL if (s, d) == FILL_QUALITY else np.int16(s * 10 + int(d) // 10)
            rows.append((s, d, temperature, salinity, quality))
    random.Random(7).shuffle(rows)
    return rows


def _expected(rows) -> dict[str, list[list]]:
    """The grid of each value variable, with None where the cell must be empty."""
    grids = {name: [[None] * len(DEPTHS) for _ in STATIONS] for name in VARIABLES}
    for s, d, temperature, salinity, quality in rows:
        i, j = STATIONS.index(s), DEPTHS.index(d)
        grids["temperature"][i][j] = None if temperature == TEMP_FILL else float(temperature)
        grids["salinity"][i][j] = salinity
        grids["quality"][i][j] = None if quality == QUAL_FILL else int(quality)
    return grids


@pytest.fixture(scope="module")
def expected(datasets_dir) -> dict[str, list[list]]:
    """Write the input file into the datasets dir and return the grids the output must hold."""
    rows = _rows()
    folder = datasets_dir / "nd-roundtrip"
    folder.mkdir(exist_ok=True)
    with netCDF4.Dataset(folder / "obs.nc", "w", format="NETCDF4") as ds:
        ds.createDimension("obs", len(rows))
        columns = [
            ("station", "i4", None),
            ("depth", "f8", None),
            ("temperature", "f4", TEMP_FILL),
            ("salinity", "f8", None),
            ("quality", "i2", QUAL_FILL),
        ]
        for i, (name, dtype, fill) in enumerate(columns):
            variable = ds.createVariable(name, dtype, ("obs",), fill_value=fill)
            variable.set_auto_maskandscale(False)  # write the fill sentinels as they are
            variable[:] = np.array([row[i] for row in rows])
    return _expected(rows)


@pytest.fixture(scope="module")
def output(client, expected, tmp_path_factory):
    """The nd NetCDF file of the query, as a path."""
    path = tmp_path_factory.mktemp("nd-roundtrip") / "grid.nc"
    path.write_bytes(client.query_bytes(QUERY, FORMAT))
    return path


def _grid(variable) -> list[list]:
    """The cells of ``variable`` as Python values, with None for a masked cell."""
    masked = variable[:]
    return [
        [None if np.ma.is_masked(masked[i, j]) else masked[i, j].item() for j in range(len(DEPTHS))]
        for i in range(len(STATIONS))
    ]


def test_the_axes_are_the_sorted_dimension_values(output):
    with netCDF4.Dataset(output) as ds:
        assert {k: len(v) for k, v in ds.dimensions.items()} == {"station": 3, "depth": 4}
        assert list(ds["station"][:]) == STATIONS
        assert list(ds["depth"][:]) == DEPTHS
        for name in VARIABLES:
            assert ds[name].dimensions == ("station", "depth")


@pytest.mark.parametrize("name", list(VARIABLES))
def test_a_value_variable_declares_the_largest_value_as_fill(output, name):
    dtype, fill = VARIABLES[name]
    with netCDF4.Dataset(output) as ds:
        variable = ds[name]
        assert variable.dtype == dtype
        assert "_FillValue" in variable.ncattrs()
        assert variable.getncattr("_FillValue") == fill


@pytest.mark.parametrize("name", list(VARIABLES))
def test_every_cell_matches_the_input(output, expected, name):
    """A value lands in its own cell, and a missing row or a null value is a masked cell."""
    with netCDF4.Dataset(output) as ds:
        got = _grid(ds[name])
    want = expected[name]
    for i in range(len(STATIONS)):
        for j in range(len(DEPTHS)):
            cell = (STATIONS[i], DEPTHS[j])
            if want[i][j] is None:
                assert got[i][j] is None, cell
            else:
                assert got[i][j] == pytest.approx(want[i][j]), cell


@pytest.mark.parametrize("name", list(VARIABLES))
def test_no_cell_holds_the_smallest_value(output, name):
    dtype, _ = VARIABLES[name]
    smallest = np.finfo(dtype).min if np.issubdtype(dtype, np.floating) else np.iinfo(dtype).min
    with netCDF4.Dataset(output) as ds:
        assert not np.any(ds[name][:].data == smallest)


def test_xarray_reads_the_empty_cells_as_missing(output, expected):
    xr = pytest.importorskip("xarray")
    with xr.open_dataset(output) as ds:
        for name in VARIABLES:
            empty = sum(cell is None for row in expected[name] for cell in row)
            assert int(ds[name].isnull().sum()) == empty, name
        values = [cell for row in expected["temperature"] for cell in row if cell is not None]
        assert float(ds["temperature"].mean()) == pytest.approx(np.mean(values))
