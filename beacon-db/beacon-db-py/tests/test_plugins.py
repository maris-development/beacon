"""Plugins in the embedded database.

`INSTALL` stores a plugin in a folder that all databases of one user share, and loads it. Each later
`connect()` loads every plugin in that folder. `plugins_dir` selects the folder, and
`plugins=False` switches plugins off.
"""

from __future__ import annotations

import os

import pytest

import beacondb

MANIFEST = """\
[plugin]
name = "demo"
version = "0.1.0"
beacon = ">=2"

[sql]
files = ["sql/functions.sql"]
"""

FUNCTIONS = "CREATE FUNCTION demo_double(x BIGINT) RETURNS BIGINT RETURN x * 2;"


@pytest.fixture
def demo_source(tmp_path):
    """The SQL-only `demo` plugin as an unpacked folder. Returns its `file://` URL."""
    source = tmp_path / "demo-source"
    (source / "sql").mkdir(parents=True)
    (source / "beacon-plugin.toml").write_text(MANIFEST)
    (source / "sql" / "functions.sql").write_text(FUNCTIONS)
    return source.as_uri()


@pytest.fixture(scope="module")
def module_plugins_base():
    """The plugins base folder that a module-scoped fixture sees."""
    return os.environ.get("BEACONDB_PLUGINS_DIR")


def test_a_module_fixture_has_a_private_plugins_base(module_plugins_base):
    # A module-scoped fixture runs before each function-scoped fixture.
    assert module_plugins_base


def test_install_and_call(tmp_path, demo_source):
    con = beacondb.connect(plugins_dir=str(tmp_path / "p"))
    con.execute(f"INSTALL demo FROM '{demo_source}'")
    assert con.sql("SELECT demo_double(21)").fetchall() == [(42,)]
    assert (tmp_path / "p" / "demo" / "install.json").exists()
    con.close()


def test_a_new_connection_loads_the_plugin(tmp_path, demo_source):
    first = beacondb.connect(plugins_dir=str(tmp_path / "p"))
    first.execute(f"INSTALL demo FROM '{demo_source}'")
    first.close()

    second = beacondb.connect(plugins_dir=str(tmp_path / "p"))
    assert second.sql("SELECT demo_double(21)").fetchall() == [(42,)]
    second.close()


def test_default_folder_has_version_and_platform(tmp_path, monkeypatch, demo_source):
    monkeypatch.setenv("BEACONDB_PLUGINS_DIR", str(tmp_path / "base"))
    con = beacondb.connect()
    con.execute(f"INSTALL demo FROM '{demo_source}'")
    assert len(list((tmp_path / "base").glob("v*/*-*/demo/install.json"))) == 1
    con.close()


def test_uninstall(tmp_path, demo_source):
    con = beacondb.connect(plugins_dir=str(tmp_path / "p"))
    con.execute(f"INSTALL demo FROM '{demo_source}'")
    con.execute("UNINSTALL demo")
    assert not (tmp_path / "p" / "demo").exists()
    with pytest.raises(beacondb.Error, match="demo_double"):
        con.sql("SELECT demo_double(21)").fetchall()
    con.close()


def test_plugins_false_refuses_install(demo_source):
    con = beacondb.connect(plugins=False)
    with pytest.raises(beacondb.Error, match="plugins are disabled"):
        con.execute(f"INSTALL demo FROM '{demo_source}'")
    con.close()


def test_plugins_false_with_a_dir_is_an_error(tmp_path):
    with pytest.raises(beacondb.ProgrammingError, match="plugins_dir needs plugins=True"):
        beacondb.connect(plugins=False, plugins_dir=str(tmp_path))


def test_read_only_loads_plugins_and_refuses_install(tmp_path, demo_source):
    path = str(tmp_path / "beacon.db")
    con = beacondb.connect(path, plugins_dir=str(tmp_path / "p"))
    con.execute(f"INSTALL demo FROM '{demo_source}'")
    con.close()

    ro = beacondb.connect(path, read_only=True, plugins_dir=str(tmp_path / "p"))
    assert ro.sql("SELECT demo_double(21)").fetchall() == [(42,)]
    with pytest.raises(beacondb.Error, match="read-only"):
        ro.execute("UNINSTALL demo")
    ro.close()


def test_system_plugins_lists_the_plugin(tmp_path, demo_source):
    con = beacondb.connect(plugins_dir=str(tmp_path / "p"))
    con.execute(f"INSTALL demo FROM '{demo_source}'")
    rows = con.sql("SELECT name, status FROM beacon.system.plugins").fetchall()
    assert rows == [("demo", "loaded")]
    con.close()
