"""SQL `COPY ... TO` writes inside the datasets directory, never in the working directory."""

from __future__ import annotations

import os

import pytest

import beacondb


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    """A working directory with an empty `datasets` folder in it."""
    monkeypatch.chdir(tmp_path)
    datasets = tmp_path / "datasets"
    datasets.mkdir()
    return tmp_path, datasets


def files_under(folder):
    return sorted(
        os.path.relpath(os.path.join(root, name), folder).replace(os.sep, "/")
        for root, _, names in os.walk(folder)
        for name in names
    )


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        ("ctd/x.nc", "ctd/x.nc"),
        ("/ctd/x.nc", "ctd/x.nc"),
        ("C:/ctd/x.nc", "ctd/x.nc"),
        ("odd name#1/x.nc", "odd name#1/x.nc"),
    ],
)
def test_copy_to_writes_inside_the_datasets_directory(workspace, target, expected):
    work, datasets = workspace
    with beacondb.connect("db", datasets="datasets") as con:
        con.execute("CREATE TABLE t (a INT)")
        con.execute("INSERT INTO t VALUES (1)")
        con.sql(f"COPY (SELECT * FROM t) TO '{target}' STORED AS NC").fetchall()

        assert files_under(datasets) == [expected]
        if expected == "ctd/x.nc":
            assert con.sql("SELECT a FROM read_netcdf('ctd/*.nc')").fetchall() == [(1,)]
    # Only the database and the datasets folder are in the working directory.
    assert not (work / "ctd").exists()


def test_copy_to_zarr_writes_a_store_inside_the_datasets_directory(workspace):
    work, datasets = workspace
    with beacondb.connect("db", datasets="datasets") as con:
        con.sql("COPY (SELECT 1 AS a) TO 'grid/x.zarr' STORED AS ZARR").fetchall()
    assert (datasets / "grid" / "x.zarr" / "zarr.json").is_file()
    assert not (work / "grid").exists()


def test_copy_to_reads_back_from_the_same_relative_path(workspace):
    _, datasets = workspace
    with beacondb.connect("db", datasets=str(datasets)) as con:
        con.sql(
            "COPY (SELECT 1 AS a UNION ALL SELECT 2) TO 'out/a.parquet' STORED AS PARQUET"
        ).fetchall()
        assert (datasets / "out" / "a.parquet").is_file()
        assert sorted(con.read_parquet("out/a.parquet").fetchall()) == [(1,), (2,)]
