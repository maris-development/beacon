"""Shared test setup."""

from __future__ import annotations

import pytest


@pytest.fixture(scope="session", autouse=True)
def _session_plugins_dir(tmp_path_factory):
    """Keep fixtures of every scope out of the plugins folder in the home folder."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("BEACONDB_PLUGINS_DIR", str(tmp_path_factory.mktemp("plugins")))
        yield


@pytest.fixture(autouse=True)
def _private_plugins_dir(tmp_path_factory, monkeypatch):
    """Give each test its own plugins base folder."""
    monkeypatch.setenv("BEACONDB_PLUGINS_DIR", str(tmp_path_factory.mktemp("plugins")))
