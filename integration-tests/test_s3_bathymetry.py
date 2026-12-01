"""External tables over a public AWS bucket: the Overture Maps bathymetry release.

Beacon reads ``s3://overturemaps-us-west-2/...`` through a storage secret with
``SKIP_SIGNATURE`` (anonymous requests) and a ``LOCATION`` with a URL scheme. The
expected values come from the same files, read with pyarrow, so a new release
needs no edits.

Overture deletes a release about 60 days after it publishes it. Set
``BEACON_OVERTURE_RELEASE`` to a current release when the default is gone. The
module skips when the bucket is not reachable (no internet).
"""

from __future__ import annotations

import os
from collections import Counter

import pytest

from beacon_client import QueryError

BUCKET = "overturemaps-us-west-2"
REGION = "us-west-2"
RELEASE = os.environ.get("BEACON_OVERTURE_RELEASE", "2026-11-18.0")
PREFIX = f"release/{RELEASE}/theme=base/type=bathymetry"
LOCATION = f"s3://{BUCKET}/{PREFIX}/*.parquet"

SECRET = "overture_public"
TABLE = "overture_bathymetry"
GEO_TABLE = "overture_bathymetry_geo"

GEOMETRY_TYPES = {"ST_Polygon", "ST_MultiPolygon"}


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

    return {
        "rows": rows,
        "depth_counts": dict(depth_counts),
        "xmin_positive": xmin_positive,
    }


def _drop(client, sql: str) -> None:
    try:
        client.execute(sql, admin=True)
    except QueryError:
        pass


@pytest.fixture(scope="module")
def tables(client, expected):
    """A secret for anonymous reads, plus a Parquet and a GeoParquet table over the bucket."""
    _drop(client, f"DROP TABLE IF EXISTS {TABLE}")
    _drop(client, f"DROP TABLE IF EXISTS {GEO_TABLE}")
    _drop(client, f"DROP SECRET IF EXISTS {SECRET}")

    client.execute(
        f"CREATE SECRET {SECRET} (TYPE S3, SKIP_SIGNATURE 'true', REGION '{REGION}', "
        f"SCOPE 's3://{BUCKET}')",
        admin=True,
    )
    client.execute(
        f"CREATE EXTERNAL TABLE {TABLE} STORED AS PARQUET LOCATION '{LOCATION}'", admin=True
    )
    client.execute(
        f"CREATE EXTERNAL TABLE {GEO_TABLE} STORED AS GEOPARQUET LOCATION '{LOCATION}'",
        admin=True,
    )
    yield
    _drop(client, f"DROP TABLE IF EXISTS {TABLE}")
    _drop(client, f"DROP TABLE IF EXISTS {GEO_TABLE}")
    _drop(client, f"DROP SECRET IF EXISTS {SECRET}")


def test_row_count_matches_the_bucket(client, tables, expected):
    assert client.count(f"SELECT * FROM {TABLE}") == expected["rows"]


def test_table_is_listed(client, tables):
    assert TABLE in client.tables().json()


def test_depth_range(client, tables, expected):
    rows = client.sql_rows(f"SELECT min(depth), max(depth) FROM {TABLE}")
    depths = expected["depth_counts"]
    assert [int(rows[1][0]), int(rows[1][1])] == [min(depths), max(depths)]


def test_depth_histogram(client, tables, expected):
    rows = client.sql_rows(f"SELECT depth, count(*) FROM {TABLE} GROUP BY depth ORDER BY depth")
    got = {int(depth): int(n) for depth, n in rows[1:]}
    assert got == expected["depth_counts"]


def test_filter_on_depth(client, tables, expected):
    deepest = max(expected["depth_counts"])
    assert (
        client.count(f"SELECT id FROM {TABLE} WHERE depth = {deepest}")
        == expected["depth_counts"][deepest]
    )


def test_filter_on_struct_field(client, tables, expected):
    assert (
        client.count(f"SELECT id FROM {TABLE} WHERE bbox['xmin'] > 0")
        == expected["xmin_positive"]
    )


def test_wkb_geometry_from_parquet_table(client, tables, expected):
    rows = client.sql_rows(
        f"SELECT ST_GeometryType(ST_GeomFromWKB(geometry)) AS kind, count(*) "
        f"FROM {TABLE} GROUP BY kind"
    )
    got = {kind: int(n) for kind, n in rows[1:]}
    assert set(got) <= GEOMETRY_TYPES
    assert sum(got.values()) == expected["rows"]


def test_geoparquet_table_decodes_geometry(client, tables, expected):
    rows = client.sql_rows(
        f"SELECT ST_GeometryType(geometry) AS kind, count(*) FROM {GEO_TABLE} GROUP BY kind"
    )
    got = {kind: int(n) for kind, n in rows[1:]}
    assert set(got) <= GEOMETRY_TYPES
    assert sum(got.values()) == expected["rows"]


def test_parquet_output(client, tables, expected):
    shallowest = min(expected["depth_counts"])
    table = client.parquet_table(
        f"SELECT id, depth, bbox FROM {TABLE} WHERE depth = {shallowest} ORDER BY id LIMIT 1000"
    )
    assert table.num_rows == min(1000, expected["depth_counts"][shallowest])
    assert set(table["depth"].to_pylist()) == {shallowest}
    assert table["id"].to_pylist() == sorted(table["id"].to_pylist())
    assert {f.name for f in table.schema.field("bbox").type} == {"xmin", "xmax", "ymin", "ymax"}


def test_anonymous_caller_reads_the_table(client, tables, expected):
    assert client.count(f"SELECT * FROM {TABLE}", admin=False) == expected["rows"]


def test_admin_reads_the_bucket_by_url(client, tables, expected):
    assert client.count(f"SELECT id FROM read_parquet('{LOCATION}')", admin=True) == expected["rows"]


def test_anonymous_caller_cannot_read_the_bucket_by_url(client, tables):
    resp = client.raw({"sql": f"SELECT count(*) FROM read_parquet('{LOCATION}')"}, admin=False)
    assert resp.status_code == 400
    assert "super-user" in resp.text
