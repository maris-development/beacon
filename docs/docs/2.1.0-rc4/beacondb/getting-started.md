---
description: Beta. Install BeaconDB, open a database and run your first query. This page also explains the read-only mode.
---

# Getting started with BeaconDB <Badge type="warning" text="beta" />

::: warning Beta. In development
BeaconDB is in beta. The Python API and the `beacon.db` file format can change in a new release
without notice. Report problems in the
[Beacon issue tracker](https://github.com/maris-development/beacon/issues).
:::

::: info Is BeaconDB the right choice?
Use BeaconDB when:

- you query files from a script or a notebook,
- one process uses the data, and
- you want no server to deploy or to maintain.

Do many users need the same data, or must you control who reads it? Then use the Beacon server.
Start with its [Quick Start](/docs/2.1.0-rc4/quickstart). See
[Server or BeaconDB?](/docs/2.1.0-rc4/server-or-beacondb)
:::

## Install

```bash
pip install beacondb                 # with pandas, pyarrow and SQLAlchemy
pip install "beacondb[polars]"       # optional: .pl()
```

The wheel is **abi3** (`cp310-abi3`). One wheel per platform therefore covers CPython 3.10 and later.
Beacon publishes wheels for Linux glibc (`x86_64`, `aarch64`), macOS (`arm64`) and Windows
(`x64`). There is **no wheel for Alpine or musl**. There, pip uses the source distribution and
compiles the engine. See
[platform support](/docs/2.1.0-rc4/beacondb/#platform-support).

## Open a database and query

```python
import beacondb

# A file-backed database (created if missing), or ":memory:" for an ephemeral one.
con = beacondb.connect("beacon.db")

con.sql("SELECT 1 AS a").fetchall()                       # [(1,)]
con.sql("SELECT * FROM read_parquet('obs/*.parquet')").df()
```

`connect()` returns a PEP 249 connection. Read the results as rows with `fetchone`, `fetchmany` or
`fetchall`. Read them as Arrow with `.arrow()`. Read them as a dataframe with `.df()` or `.pl()`.

### In memory or in a file

```python
beacondb.connect(":memory:")     # temporary; Beacon stores nothing
beacondb.connect("beacon.db")    # one portable file; it holds the catalog and the managed tables
```

Each `:memory:` connection gets its own database. Beacon holds a file under an exclusive lock. One
process therefore opens one `beacon.db`. A second `connect()` to the same path in the same process
shares that database. A second process gets a `DatabaseError`.

## DB-API and cursors

```python
cur = con.cursor()
cur.execute("SELECT platform, temperature FROM obs WHERE platform = ?", ["6901234"])
cur.fetchone(); cur.fetchall()
cur.description; cur.rowcount
```

Beacon **binds** the parameters. It never puts them into the string. Use a `?` or `$1` placeholder.
This is safe against injection. `executemany(sql, rows)` runs the statement for each row.

## No users

The embedded database has no users. The process that opens the file has full access. The Beacon
server owns users and roles. See [Access Control](/docs/2.1.0-rc4/security/access-control).

## Read-only

```python
con = beacondb.connect("beacon.db", read_only=True)
con.sql("SELECT * FROM t").df()            # ok
con.execute("INSERT INTO t VALUES (1)")    # refused: opened read-only
```

Beacon refuses every write. This covers DDL, DML and statements with a side effect, such as `ATTACH`
and `CREATE SECRET`. `SELECT` and `SHOW …` still work.

## Next

- [Querying](/docs/2.1.0-rc4/beacondb/querying): the lazy relation, the readers and the file sinks.
- [Bring data in](/docs/2.1.0-rc4/beacondb/data-in): `register()` and `append()`.
- [Read from S3](/docs/2.1.0-rc4/beacondb/s3): public and private buckets.
- The full [SQL reference](/docs/2.1.0-rc4/sql/) applies without a change.
