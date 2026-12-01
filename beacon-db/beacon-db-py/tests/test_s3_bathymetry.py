"""Read a public AWS bucket in-process: the Overture Maps bathymetry release.

A storage secret with ``SKIP_SIGNATURE`` sends anonymous requests, and the embedded database
reads ``s3://overturemaps-us-west-2/...`` through ``read_parquet`` and through external tables.
The expected values come from the same files, read with pyarrow, so a new release needs no edits.

Overture deletes a release about 60 days after it publishes it. Set ``BEACON_OVERTURE_RELEASE``
to a current release when the default is gone. The module skips when the bucket is not reachable.
"""

from __future__ import annotations

import base64
import os
from collections import Counter

import pytest

import beacondb

pa = pytest.importorskip("pyarrow")

BUCKET = "overturemaps-us-west-2"
REGION = "us-west-2"
RELEASE = os.environ.get("BEACON_OVERTURE_RELEASE", "2026-11-18.0")
PREFIX = f"release/{RELEASE}/theme=base/type=bathymetry"
LOCATION = f"s3://{BUCKET}/{PREFIX}/*.parquet"

SECRET_SQL = (
    f"SECRET overture_public (TYPE S3, SKIP_SIGNATURE 'true', REGION '{REGION}', "
    f"SCOPE 's3://{BUCKET}')"
)
GEOMETRY_TYPES = {"ST_Polygon", "ST_MultiPolygon"}
_KEY = base64.b64encode(bytes(range(32))).decode()


@pytest.fixture(scope="module")
def expected():
    """Row count, depth histogram and bbox counts read from the bucket with pyarrow."""
    import pyarrow.compute as pc
    import pyarrow.fs as pafs
    import pyarrow.parquet as pq

    s3 = pafs.S3FileSystem(anonymous=True, region=REGION)
    try:
        infos = s3.get_file_info(pafs.FileSelector(f"{BUCKET}/{PREFIX}"))
    except OSError as exc:
        pytest.skip(f"s3://{BUCKET} is not reachable: {exc}")
    paths = sorted(i.path for i in infos if i.path.endswith(".parquet"))
    if not paths:
        pytest.skip(f"release {RELEASE} has no bathymetry files; set BEACON_OVERTURE_RELEASE")

    depth_counts: Counter[int] = Counter()
    xmin_positive = 0
    rows = 0
    for path in paths:
        table = pq.read_table(path, columns=["depth", "bbox"], filesystem=s3)
        rows += table.num_rows
        depth_counts.update(table["depth"].to_pylist())
        xmin = pc.struct_field(table["bbox"], "xmin")
        xmin_positive += pc.sum(pc.greater(xmin, 0)).as_py() or 0

    return {"rows": rows, "depth_counts": dict(depth_counts), "xmin_positive": xmin_positive}


@pytest.fixture(scope="module")
def con(expected):
    with beacondb.connect(":memory:") as connection:
        connection.execute(f"CREATE {SECRET_SQL}")
        connection.execute(
            f"CREATE EXTERNAL TABLE bathymetry STORED AS PARQUET LOCATION '{LOCATION}'"
        )
        connection.execute(
            f"CREATE EXTERNAL TABLE bathymetry_geo STORED AS GEOPARQUET LOCATION '{LOCATION}'"
        )
        yield connection


def test_read_parquet_by_url(con, expected):
    rel = con.read_parquet(LOCATION)
    assert {"id", "depth", "geometry", "bbox"} <= set(rel.columns)
    assert con.sql(f"SELECT count(*) FROM read_parquet('{LOCATION}')").fetchall() == [
        (expected["rows"],)
    ]


def test_external_table_row_count(con, expected):
    assert con.sql("SELECT count(*) FROM bathymetry").fetchall() == [(expected["rows"],)]


def test_depth_histogram(con, expected):
    rows = con.sql("SELECT depth, count(*) FROM bathymetry GROUP BY depth").fetchall()
    assert dict(rows) == expected["depth_counts"]


def test_filter_on_depth(con, expected):
    deepest = max(expected["depth_counts"])
    rows = con.sql(f"SELECT count(*) FROM bathymetry WHERE depth = {deepest}").fetchall()
    assert rows == [(expected["depth_counts"][deepest],)]


def test_filter_on_struct_field(con, expected):
    rows = con.sql("SELECT count(*) FROM bathymetry WHERE bbox['xmin'] > 0").fetchall()
    assert rows == [(expected["xmin_positive"],)]


def test_geoparquet_table_decodes_geometry(con, expected):
    rows = con.sql(
        "SELECT ST_GeometryType(geometry) AS kind, count(*) FROM bathymetry_geo GROUP BY kind"
    ).fetchall()
    got = dict(rows)
    assert set(got) <= GEOMETRY_TYPES
    assert sum(got.values()) == expected["rows"]


def test_arrow_result(con, expected):
    shallowest = min(expected["depth_counts"])
    table = con.sql(
        f"SELECT id, depth, bbox FROM bathymetry WHERE depth = {shallowest} ORDER BY id LIMIT 1000"
    ).fetch_arrow_table()
    assert table.num_rows == min(1000, expected["depth_counts"][shallowest])
    assert set(table["depth"].to_pylist()) == {shallowest}
    assert pa.types.is_struct(table.schema.field("bbox").type)


def test_local_parquet_copy(con, expected, tmp_path):
    deepest = max(expected["depth_counts"])
    path = str(tmp_path / "deepest.parquet")
    con.sql(f"SELECT id, depth FROM bathymetry WHERE depth = {deepest}").to_parquet(path)
    assert con.sql(f"SELECT count(*), min(depth) FROM read_parquet('{path}')").fetchall() == [
        (expected["depth_counts"][deepest], deepest)
    ]


def test_table_and_persistent_secret_survive_reopen(expected, tmp_path):
    path = str(tmp_path / "beacon.db")
    with beacondb.connect(path, secrets_key=_KEY) as first:
        first.execute(f"CREATE PERSISTENT {SECRET_SQL}")
        first.execute(f"CREATE EXTERNAL TABLE bathymetry STORED AS PARQUET LOCATION '{LOCATION}'")

    with beacondb.connect(path, secrets_key=_KEY) as second:
        assert second.sql("SELECT count(*) FROM bathymetry").fetchall() == [(expected["rows"],)]
