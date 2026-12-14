---
description: Install Beacon. Pick the server, BeaconDB for Python or a client, then pick how you run it. The page shows the command for your choice.
---

<!--
  The picker is theme/components/InstallPicker.vue. Each slot below holds the instructions for one
  choice. The component maps each choice to a slot name, so a new choice needs both a slot here and
  an entry there. Every command comes from the page that the slot links to. Change both together.
-->

# Install Beacon

Pick what you want to install. Then pick how you run it. The box shows the commands for your choice.

<InstallPicker>
<template #server-docker>

Run the server in one container. Open the folder that holds your data first.

```bash
docker run -d \
  --name beacon \
  -p 5001:5001 \
  -e BEACON_ADMIN_USERNAME=admin \
  -e BEACON_ADMIN_PASSWORD=securepassword \
  -v ./datasets:/beacon/data/datasets \
  -v ./tables:/beacon/data/tables \
  -v ./plugins:/beacon/data/plugins \
  ghcr.io/maris-development/beacon:v2.1.0
```

Open <http://localhost:5001>. Keep the `./tables` and `./plugins` volumes: they keep your tables,
users and plugins. Next: [Quick start](/docs/2.1.0/quickstart).

</template>
<template #server-compose>

Write this `docker-compose.yml`. Then run `docker compose up -d`.

```yaml [docker-compose.yml]
services:
    beacon:
        image: ghcr.io/maris-development/beacon:v2.1.0
        container_name: beacon
        restart: unless-stopped
        ports:
            - "5001:5001"   # HTTP API
            - "32011:32011" # Arrow Flight SQL
        environment:
            - BEACON_ADMIN_USERNAME=admin
            - BEACON_ADMIN_PASSWORD=securepassword
        volumes:
            - ./datasets:/beacon/data/datasets
            - ./tables:/beacon/data/tables
            - ./plugins:/beacon/data/plugins
            - ./logs:/beacon/logs
```

For a setup on S3 object storage, see [Deploy a server](/docs/2.1.0/getting-started#s3-compatible-object-storage).

</template>
<template #server-helm>

Install the Helm chart. You need Helm 3.8 or later. The chart version is the Beacon server version.

```bash
helm install beacon oci://ghcr.io/maris-development/charts/beacon \
    --version 2.1.0 --namespace beacon --create-namespace
```

The chart generates an admin password. Show it:

```bash
kubectl -n beacon get secret beacon-admin \
    -o jsonpath='{.data.BEACON_ADMIN_PASSWORD}' | base64 -d; echo
```

The chart runs one replica only. For the persistent volume and all chart values, see
[Kubernetes](/docs/2.1.0/getting-started#kubernetes).

</template>
<template #server-source>

Build the server from the Rust workspace. You need Rust 1.95 or later, PROJ 9.6.2 or later,
`pkg-config` and the protobuf compiler (`protoc`).

```bash
git clone --recurse-submodules https://github.com/maris-development/beacon.git
cd beacon
cargo build --release -p beacon-server
```

The server binary is `target/release/beacon-server`. Set its ports and paths with the
[server settings](/docs/2.1.0/server/configuration).

</template>
<template #beacondb-wheel>

Install BeaconDB from PyPI. It runs the engine inside your Python process. You need no server.

```bash
pip install beacondb                 # with pandas, pyarrow and SQLAlchemy
pip install "beacondb[polars]"       # optional: .pl()
```

One wheel for each platform covers CPython 3.10 and later. Next:
[Getting started with BeaconDB](/docs/2.1.0/beacondb/getting-started).

</template>
<template #beacondb-alpine>

Beacon publishes no wheel for Alpine. Pip compiles the engine from the source distribution. Install
`build-base` before pip:

```bash
apk add --no-cache build-base linux-headers cmake sqlite
pip install beacondb
```

The compile takes a long time. A glibc image such as `python:3.12-slim` installs the wheel instead.
See [Building on Alpine](/docs/2.1.0/beacondb/building#building-on-alpine-musl).

</template>
<template #client-python>

Install the Python SDK. It connects to a Beacon server and returns pandas DataFrames.

```bash
pip install beacon-api
```

```python
from beacon_api import Client

client = Client("http://localhost:5001")
```

Next: [Python SDK](/docs/2.1.0/connect/python).

</template>
<template #client-typescript>

Install the TypeScript SDK. It runs in Node.js 18 and later and in the browser.

```bash
npm install @maris-development/beacon-client
```

Next: [TypeScript SDK](/docs/2.1.0/connect/typescript).

</template>
<template #client-terminal>

Install the terminal client. It needs Python 3.10 or later.

```bash
pip install beacon-datalake-cli
```

This gives you the `beacon-datalake-cli` command. Next: [Terminal](/docs/2.1.0/connect/cli).

</template>
</InstallPicker>

## Server or BeaconDB?

Both forms read the same file formats and run the same SQL.

- Install the **server** when many users or applications need the same data, or when you must
  control who reads which table.
- Install **BeaconDB** when one script or notebook queries files, and you want no server to run.
- Install a **client** when a server already runs, for example a
  [public server](/available-nodes/available-nodes).

[Server or BeaconDB?](/docs/2.1.0/server-or-beacondb) compares the two forms in full.

## Other clients

A Beacon server also speaks Arrow Flight SQL on port `32011`. Connect
[DataGrip or DBeaver](/docs/2.1.0/connect/datagrip) with the JDBC driver, or
[Python with ADBC](/docs/2.1.0/connect/python-adbc). Send plain HTTP requests with the
[HTTP API](/docs/2.1.0/api/). Give an AI agent access with [MCP](/docs/2.1.0/connect/mcp).
