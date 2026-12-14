"""Beacon accepts OIDC bearer tokens from a real Keycloak.

Manual: set BEACON_KEYCLOAK_E2E=1 and follow README.md. Otherwise the file skips itself.
"""

from __future__ import annotations

import os
import time

import pytest
import requests

if os.environ.get("BEACON_KEYCLOAK_E2E") != "1":
    pytest.skip("set BEACON_KEYCLOAK_E2E=1 to run the Keycloak test", allow_module_level=True)

BEACON = os.environ.get("BEACON_URL", "http://localhost:5011")
KEYCLOAK = os.environ.get("KEYCLOAK_URL", "http://localhost:8085")
ADMIN = (
    os.environ.get("BEACON_ADMIN_USERNAME", "admin"),
    os.environ.get("BEACON_ADMIN_PASSWORD", "securepassword"),
)
REALM = f"{KEYCLOAK}/realms/beacon"
TABLE = "oidc_obs"
# This role name is also a realm role in realm.json.
ROLE = "oidc_reader"
START_TIMEOUT_S = 180
# The users and passwords of realm.json.
ALICE = ("alice", "alice-test-password")
BOB = ("bob", "bob-test-password")


def _wait(url: str) -> None:
    deadline = time.monotonic() + START_TIMEOUT_S
    while time.monotonic() < deadline:
        try:
            if requests.get(url, timeout=10).status_code == 200:
                return
        except requests.RequestException:
            # The service is not up yet. Poll again.
            pass
        time.sleep(3)
    pytest.fail(f"{url} did not answer in {START_TIMEOUT_S} s")


def _admin_sql(sql: str, check: bool = True) -> requests.Response:
    response = requests.post(f"{BEACON}/api/query", json={"sql": sql}, auth=ADMIN, timeout=60)
    if check:
        assert response.status_code == 200, f"{sql}: {response.text}"
    return response


def _token(user: tuple[str, str], client_id: str = "beacon-test") -> str:
    response = requests.post(
        f"{REALM}/protocol/openid-connect/token",
        data={
            "grant_type": "password",
            "client_id": client_id,
            "username": user[0],
            "password": user[1],
        },
        timeout=30,
    )
    assert response.status_code == 200, response.text
    return response.json()["access_token"]


def _select(token: str) -> requests.Response:
    return requests.post(
        f"{BEACON}/api/query",
        json={"sql": f"SELECT platform FROM {TABLE} ORDER BY platform", "output": {"format": "csv"}},
        headers={"Authorization": f"Bearer {token}"},
        timeout=60,
    )


@pytest.fixture(scope="module", autouse=True)
def granted_table():
    _wait(f"{REALM}/.well-known/openid-configuration")
    _wait(f"{BEACON}/api/health")
    _admin_sql(f"DROP ROLE {ROLE}", check=False)
    _admin_sql(f"DROP TABLE IF EXISTS {TABLE}")
    _admin_sql(f"CREATE TABLE {TABLE} (temp DOUBLE, platform VARCHAR)")
    _admin_sql(f"INSERT INTO {TABLE} VALUES (10.5, 'SHIP'), (6.0, 'BUOY')")
    _admin_sql(f"CREATE ROLE {ROLE}")
    _admin_sql(f"GRANT SELECT ON TABLE {TABLE} TO ROLE {ROLE}")
    yield
    _admin_sql(f"DROP ROLE {ROLE}", check=False)
    _admin_sql(f"DROP TABLE IF EXISTS {TABLE}")


def test_token_with_granted_role_reads_the_table():
    response = _select(_token(ALICE))

    assert response.status_code == 200, response.text
    assert response.text.split() == ["platform", "BUOY", "SHIP"]


def test_token_without_granted_role_is_refused():
    # Bob has a valid token, but his realm role has no grant in Beacon.
    response = _select(_token(BOB))

    assert response.status_code == 400, response.text


def test_token_for_another_audience_is_rejected():
    # The client other-app has no audience mapper, so its token lacks `aud: beacon`.
    response = _select(_token(ALICE, client_id="other-app"))

    assert response.status_code == 401, response.text


def test_changed_token_is_rejected():
    header, payload, signature = _token(ALICE).split(".")
    flipped = ("A" if signature[0] != "A" else "B") + signature[1:]

    response = _select(f"{header}.{payload}.{flipped}")

    assert response.status_code == 401, response.text


def test_token_holder_cannot_manage_roles():
    response = requests.post(
        f"{BEACON}/api/query",
        json={"sql": "CREATE ROLE oidc_escalation"},
        headers={"Authorization": f"Bearer {_token(ALICE)}"},
        timeout=60,
    )

    assert response.status_code != 200, response.text
    _admin_sql("DROP ROLE oidc_escalation", check=False)
