"""``COPY ... TO`` in an embedded Beacon, checked cell by cell.

Writes the reference table of ``output_checks.py`` to Parquet, opens an embedded Beacon over
it, and copies it out with ``COPY (...) TO '<path>' STORED AS <format>``. Each file goes to
the check that ``test_output_formats.py`` uses for the HTTP output, so the SQL write path and
the HTTP write path must agree cell by cell.

    pytest formats/test_copy_to.py -v
"""

from __future__ import annotations

from pathlib import Path

import pytest

import output_checks as checks

beacondb = pytest.importorskip("beacondb", reason="build it with maturin")
pq = pytest.importorskip("pyarrow.parquet", reason="pip install pyarrow")

QUERY = "SELECT * FROM read_parquet('reference.parquet') ORDER BY id"


@pytest.fixture(scope="module")
def reference():
    return checks.output_reference_table()


@pytest.fixture(scope="module")
def datasets(tmp_path_factory, reference) -> Path:
    root = tmp_path_factory.mktemp("copy-to")
    pq.write_table(reference, root / "reference.parquet")
    return root


@pytest.fixture
def con(datasets, tmp_path):
    with beacondb.connect(str(tmp_path / "beacon.db"), datasets=str(datasets)) as connection:
        yield connection


def _copy(con, datasets: Path, name: str, stored_as: str, options: str = "") -> Path:
    """Run the COPY to `name` and check that it reports every row as written.

    A COPY path resolves inside the datasets directory, so the file is at ``datasets / name``.
    """
    sql = f"COPY ({QUERY}) TO '{name}' STORED AS {stored_as} {options}"
    assert con.sql(sql).fetchall() == [(checks.OUTPUT_TIMES * len(checks.OUTPUT_DEPTHS),)]
    return datasets / name


def test_copy_to_csv(con, datasets, reference):
    target = _copy(con, datasets, "out/out.csv", "CSV")
    checks.check_csv(target.read_bytes(), reference)


@pytest.mark.parametrize("stored_as", ["ARROW", "PARQUET"])
def test_copy_to_arrow_and_parquet(con, datasets, reference, stored_as):
    import pyarrow as pa

    target = _copy(con, datasets, f"out/out.{stored_as.lower()}", stored_as)
    if stored_as == "ARROW":
        table = pa.ipc.open_file(pa.memory_map(str(target))).read_all()
    else:
        table = pq.read_table(target)
    checks.check_arrow_table(table, reference)


def test_copy_to_geoparquet(con, datasets, reference):
    """The writer finds the ``longitude`` and ``latitude`` columns itself; COPY needs no options."""
    pytest.importorskip("geopandas")
    target = _copy(con, datasets, "out/out.geoparquet", "GEOPARQUET")
    checks.check_geoparquet(target, reference)


@pytest.mark.parametrize(
    "options",
    ["", "OPTIONS ('compression.level' '4', 'compression.shuffle' 'true', 'chunk_rows' '5')"],
    ids=["defaults", "compressed-chunks"],
)
def test_copy_to_netcdf(con, datasets, reference, options):
    """The format name is ``NC``. Compression and small chunks do not change a value."""
    pytest.importorskip("netCDF4")
    name = "out/out-chunks.nc" if options else "out/out.nc"
    target = _copy(con, datasets, name, "NC", options)
    checks.check_netcdf(target, reference)


def test_copy_to_zarr(con, datasets, reference):
    """COPY writes the Zarr store as a directory; the HTTP output zips the same store."""
    zarr = pytest.importorskip("zarr")
    target = _copy(con, datasets, "out/out.zarr", "ZARR")
    assert (target / "zarr.json").is_file()
    checks.check_zarr(zarr.storage.LocalStore(target, read_only=True), reference)


def test_copy_to_an_absolute_path_stays_in_the_datasets_directory(con, datasets, tmp_path):
    """An absolute path resolves below the datasets directory, never on the real disk."""
    outside = tmp_path / "abs" / "out.csv"
    _copy(con, datasets, outside.as_posix(), "CSV")
    assert not outside.exists()
    inside = datasets / outside.as_posix().split(":", 1)[-1].lstrip("/")
    assert inside.is_file()


def test_copy_to_odv_is_refused(con, datasets):
    """No ODV format is registered for COPY; ODV output exists only in the HTTP API.

    Rewrite this test when ``COPY ... STORED AS ODV`` writes an archive.
    """
    with pytest.raises(beacondb.ProgrammingError, match="no registered file format"):
        con.sql(f"COPY ({QUERY}) TO 'out/out.zip' STORED AS ODV").fetchall()
    assert not (datasets / "out" / "out.zip").exists()
