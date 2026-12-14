# Keycloak OIDC with Beacon

This test shows that Beacon accepts an OIDC bearer token from a real Keycloak. The token
gives the user name and the role names. The grants of those roles live in Beacon.

## Run the test

1. Start Keycloak and Beacon. Set `BEACON_IMAGE` to test a local image.

   ```bash
   docker compose -f integration-tests/keycloak-oidc/docker-compose.yml up -d
   ```

2. Run the test. The test waits until the two services answer.

   ```bash
   BEACON_KEYCLOAK_E2E=1 pytest integration-tests/keycloak-oidc/test_keycloak_oidc.py -v
   ```

3. Stop the services:

   ```bash
   docker compose -f integration-tests/keycloak-oidc/docker-compose.yml down
   ```

## The realm

Keycloak imports `realm.json` at each start. The file holds test values only.

| Item | Value | Purpose |
| --- | --- | --- |
| Realm | `beacon` | The issuer is `http://localhost:8085/realms/beacon`. |
| Client | `beacon-test` | Public client with password grant. Adds `aud: beacon` to the token. |
| Client | `other-app` | Public client without the audience. Beacon must reject its tokens. |
| User | `alice` | Has the realm role `oidc_reader`. The test grants that role in Beacon. |
| User | `bob` | Has the realm role `oidc_other`. That role has no grant in Beacon. |

The passwords are in `realm.json`. The Keycloak admin console is at `http://localhost:8085`.

## Manual check

Get a token and send a query:

```bash
TOKEN=$(curl -s http://localhost:8085/realms/beacon/protocol/openid-connect/token \
  -d grant_type=password -d client_id=beacon-test \
  -d username=alice -d password=<password from realm.json> \
  | python -c "import sys, json; print(json.load(sys.stdin)['access_token'])")

curl -i http://localhost:5011/api/query \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"sql": "SELECT 1"}'
```

## Environment

| Variable | Default |
| --- | --- |
| `BEACON_IMAGE` | `ghcr.io/maris-development/beacon:latest` |
| `BEACON_URL` | `http://localhost:5011` |
| `KEYCLOAK_URL` | `http://localhost:8085` |
| `BEACON_ADMIN_USERNAME` | `admin` |
| `BEACON_ADMIN_PASSWORD` | `securepassword` |

A token keeps the issuer `http://localhost:8085`. If you change the Keycloak port, change
`KC_HOSTNAME` and `BEACON_OIDC_ISSUER` in `docker-compose.yml` too.
