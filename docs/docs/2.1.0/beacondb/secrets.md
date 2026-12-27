---
description: Beta. Give BeaconDB credentials for object stores and remote Beacons as named secrets. A secret lives in the session or in the beacon.db file.
---

# Secrets <Badge type="warning" text="beta" />

::: warning Beta. In development
BeaconDB is in beta. The Python API and the `beacon.db` file format can change in a new release
without notice. Report problems in the
[Beacon issue tracker](https://github.com/maris-development/beacon/issues).
:::

Give Beacon the credentials of a cloud object store or a remote Beacon server as a named, scoped
`SECRET`. A secret replaces an environment variable. This page uses the shared
[`CREATE SECRET`](/docs/2.1.0/sql/secrets) statement. The notes below cover BeaconDB only. For
full examples with a bucket, see [Read from S3](/docs/2.1.0/beacondb/s3).

## Object store secrets

```python
con.execute("CREATE SECRET my_s3 (TYPE S3, KEY_ID '…', SECRET '…', "
            "REGION 'eu-west-1', SCOPE 's3://my-bucket')")
con.read_parquet("s3://my-bucket/obs/*.parquet").df()   # uses my_s3, no environment variables

con.sql("SHOW SECRETS").df()      # name, type, scope, option_keys, persistent; never the values
con.execute("DROP SECRET my_s3")
```

`TYPE` takes `S3`, `GCS`, `AZURE` or `HTTP`. Without a `SCOPE`, the secret covers the whole backend.
A longer scope overrides it for one bucket. Beacon takes the secret with the longest scope prefix
when it opens a store.

## Session and persistent secrets

By default a secret lives in the session only. Beacon holds it in memory for the process.
`CREATE PERSISTENT SECRET` writes the secret **into the `beacon.db` file, encrypted** with
XChaCha20-Poly1305. A copy of the file therefore holds the credentials for its own buckets:

```python
con = beacondb.connect("beacon.db", secrets_key=…)   # base64 32-byte key (or $BEACON_SECRETS_KEY)
con.execute("CREATE PERSISTENT SECRET my_s3 (TYPE S3, KEY_ID '…', SECRET '…', SCOPE 's3://bucket')")
# reopen later with the same key -> my_s3 is still there
```

A persistent secret needs a **master key**. Set it with `secrets_key=` or with the
`BEACON_SECRETS_KEY` environment variable. BeaconDB **never writes a persistent secret as plaintext**.
A persistent secret also needs a file-backed database, not `:memory:`.

## Secrets for a remote Beacon server

A `TYPE BEACON` secret holds the credentials for
[`ATTACH`](/docs/2.1.0/beacondb/remote-catalogs):

```python
con.execute("CREATE SECRET lake (TYPE BEACON, USERNAME 'analyst', PASSWORD '…')")  # or TOKEN '…'
con.attach("lake", "beacon://datalake:32011", secret="lake")
```

BeaconDB stores the credentials of a session secret with the attached catalog. Without a master key,
they are clear text. See
[In the next session](/docs/2.1.0/beacondb/remote-catalogs#in-the-next-session).
