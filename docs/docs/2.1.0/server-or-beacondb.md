---
description: Beacon is one engine in two forms. The Beacon server serves an archive to many clients. BeaconDB runs the engine inside a Python process. This page helps you choose.
---

# Server or BeaconDB?

Beacon is one query engine in two forms:

- The **Beacon server** runs as a process on a machine. Many clients query it over the network.
- **BeaconDB** <Badge type="warning" text="beta" /> is a Python package. The engine runs inside
  your Python process.

Both forms read the same file formats and run the same SQL. A query on a table gives the same
result in both forms.

## Choose

**Use the Beacon server when:**

- many users or applications need the same data,
- you must control who reads which table, or
- clients connect over the network, from a notebook, a BI tool or a web application.

The server targets an institution that holds an archive. Many people need parts of it, and nobody
needs to download all of it. Start with the [Quick Start](/docs/2.1.0/quickstart).

**Use BeaconDB when:**

- you query files from a script or a notebook,
- one process uses the data, and
- you want no server to deploy or to maintain.

BeaconDB targets one person or one application that works with files on a local disk or in a
bucket. Start with
[Getting started with BeaconDB](/docs/2.1.0/beacondb/getting-started).

**Use both** when you want to join your own files with the tables of a server. BeaconDB can
[`ATTACH`](/docs/2.1.0/beacondb/remote-catalogs) a server and query its tables.

## Compare

| | Beacon server | BeaconDB |
| --- | --- | --- |
| Install | A Docker image | `pip install beacondb` |
| Runs | As a server process | Inside your Python process |
| Clients | Many at the same time, over HTTP and Arrow Flight SQL | One process for each `beacon.db` file |
| Users and roles | Yes. See [Access Control](/docs/2.1.0/security/access-control) | No. The process has full access |
| Read files by path | Each client, in the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). A path is relative to that directory | Each query, on local disk |
| Read a bucket by URL (`s3://…`) | The super-user only | Each query, with a [secret](/docs/2.1.0/beacondb/secrets) |
| Tables over many buckets | Yes. The super-user registers them, and clients query them by name | Yes |
| Formats, tables and views | All | All |
| SQL | All | All, but no user or role statements |
| Crawlers | Yes | Yes, with `connect(crawlers=True)` |
| Plugins (beta) | Yes | Yes. See [Plugins in BeaconDB](/docs/2.1.0/sql/plugins#plugins-in-beacondb) |
| REST API, Web Admin UI, MCP | Yes | No |
| Status | Stable | Beta |

Both forms can read any bucket. The difference is who names the bucket. In BeaconDB, your own
process names it. On a server, the super-user names it one time in a table definition. Many
clients then query that table, and no client holds the credentials. See
[Read another bucket](/docs/2.1.0/data-sources/object-storage#read-another-bucket).

## Two Python packages

Beacon has two Python packages. Their names are similar, but they do different work:

| | `beacon-api` | `beacondb` |
| --- | --- | --- |
| What it is | A client for a Beacon server | The engine, inside your process |
| Install | `pip install beacon-api` | `pip install beacondb` |
| Import | `from beacon_api import Client` | `import beacondb` |
| Needs a server | Yes | No |
| Reads | The tables and files that the server gives you | Your own files and buckets |
| Docs | [Python SDK](/docs/2.1.0/connect/python) | [BeaconDB](/docs/2.1.0/beacondb/) |

You can use both in one program. For example, read a server table with `beacon-api`, or
[`ATTACH`](/docs/2.1.0/beacondb/remote-catalogs) the server in BeaconDB and join it with local
files.

## Where to read

The documentation has three parts:

- **Data, Scientific Data and SQL Reference** apply to both forms. A page there shows SQL. Send
  the SQL to a server, or run it with `con.sql()` in BeaconDB.
- **Beacon Server** covers the deployment, the configuration, the access control and the clients.
- **BeaconDB** covers the Python API.

A page that applies to the server only shows a <Badge type="info" text="server only" /> badge.
Each [guide](/docs/2.1.0/guides/) starts with an "Applies to" note.

## Start

- [Quick Start: Server](/docs/2.1.0/quickstart): deploy a server and query it.
- [Quick Start: BeaconDB](/docs/2.1.0/beacondb/getting-started): install the package and run
  a query.
