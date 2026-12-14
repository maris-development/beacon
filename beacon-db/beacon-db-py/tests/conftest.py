"""Shared test setup."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _private_plugins_dir(tmp_path_factory, monkeypatch):
    """Give each test its own plugins base folder, so no test touches the home folder."""
    monkeypatch.setenv("BEACONDB_PLUGINS_DIR", str(tmp_path_factory.mktemp("plugins")))
