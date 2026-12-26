---
description: CREATE SECRET stores credentials under a name. A storage secret gives the credentials of one bucket or one backend. A BEACON secret gives the credentials for ATTACH to a remote Beacon server.
---

# Secrets

`CREATE SECRET` stores a credential under a name. The credential never appears in the statement
that uses it, and never appears in a log. Beacon has two kinds of secrets:

- A **storage secret** (`TYPE S3`, `GCS` or `AZURE`) gives the credentials of one bucket or of one
  backend. Beacon uses it when a path or a `LOCATION` names that bucket with a scheme.
- A **Beacon secret** (`TYPE BEACON`) gives the credentials for
  [`ATTACH`](/docs/2.1.0/data-sources/attach) to a remote Beacon server.

Only a super-user can run `CREATE SECRET` and `CREATE PERSISTENT SECRET`.

::: info The datasets directory takes no secret
A path with no scheme names the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). The configuration selects that directory at startup,
and Beacon takes its credentials from the standard `AWS_*` environment chain. See
[Object Storage](/docs/2.1.0/data-sources/object-storage).
:::

## Storage secrets <Badge type="tip" text="New in 2.1" />

A storage secret gives the credentials of the buckets in its `SCOPE`:

```sql
CREATE SECRET other (
    TYPE S3,
    KEY_ID 'your-access-key',
    SECRET 'your-secret-key',
    REGION 'eu-central-1',
    SCOPE 's3://other-bucket'
);

SELECT * FROM read_parquet('s3://other-bucket/obs/*.parquet') LIMIT 10;
```

Only a super-user can read by a URL scheme in a `read_*` function. A table over the bucket works
for each caller with the table grant. See
[Paths and schemes](/docs/2.1.0/data-sources/object-storage#paths-and-schemes).

### Types

| `TYPE` | Alias | Schemes |
| --- | --- | --- |
| `S3` | | `s3://`, `s3a://` |
| `GCS` | `GS` | `gs://` |
| `AZURE` | `AZ` | `az://`, `azure://`, `abfs://`, `abfss://`, `wasb://`, `wasbs://`, `adl://` |

With no `SCOPE`, an `AZURE` secret covers `az://` only.

`TYPE HTTP` secrets have no effect. Beacon reads an `https://` URL without credentials.

### Options

| Option | Meaning |
| --- | --- |
| `KEY_ID` | The access key ID |
| `SECRET` | The secret access key |
| `SESSION_TOKEN` | A session token for temporary credentials |
| `REGION` | The region of the bucket |
| `ENDPOINT` | The endpoint URL, for an S3-compatible service such as SeaweedFS |
| `ALLOW_HTTP` | `'true'` lets the store use an `http://` endpoint |
| `SKIP_SIGNATURE` | `'true'` sends requests with no signature, for a public bucket |
| `SCOPE` | The backend or the bucket that the secret covers |

Beacon does not find the region of a bucket. Give `REGION` for a bucket in a region other than
`AWS_REGION`.

A public bucket needs no keys:

```sql
CREATE SECRET public_data (TYPE S3, SKIP_SIGNATURE 'true', REGION 'us-west-2', SCOPE 's3://public-bucket');
```

An S3-compatible service on plain HTTP needs `ENDPOINT` and `ALLOW_HTTP`:

```sql
CREATE SECRET lab (
    TYPE S3,
    KEY_ID 'your-access-key',
    SECRET 'your-secret-key',
    ENDPOINT 'http://seaweedfs:8333',
    ALLOW_HTTP 'true',
    SCOPE 's3://lab-bucket'
);
```

### Scope

A scope names a whole backend or one bucket:

| `SCOPE` | Covers |
| --- | --- |
| `'s3://'` | Each S3 bucket. This is the default when you give no `SCOPE`. |
| `'s3://other-bucket'` | The bucket `other-bucket` only |

Give a scope with no path.

Two secrets can cover one bucket. Then the secret with the longest scope applies. A bucket that no
secret covers uses the environment of the server (`AWS_*` for S3).

A secret applies to the stores that Beacon builds after it. A store that exists keeps its old
credentials after `DROP SECRET` or a new secret with the same name. A restart applies the change to
all stores.

An Icechunk table does not use storage secrets. It takes its credentials from the environment.

### Tables over another bucket <Badge type="tip" text="New in 2.1" />

A table keeps its `LOCATION`, not its credentials. Beacon forgets a plain secret when the server
stops. After a restart, a table over another bucket then has no credentials. Use one of these:

- `CREATE PERSISTENT SECRET`. See [Session or persistent](#session-or-persistent).
- The credentials in the environment of the server.

## Beacon secrets

```sql
CREATE SECRET wod (TYPE BEACON, USERNAME 'analyst', PASSWORD '…');
```

Use a bearer token instead of a username and password:

```sql
CREATE SECRET wod (TYPE BEACON, TOKEN '…');
```

Name the secret in the `ATTACH` statement:

```sql
CREATE SECRET wod (TYPE BEACON, USERNAME 'analyst', PASSWORD '…');
ATTACH 'beacon://wod.example.org:32011' AS wod WITH ('secret' 'wod');

SELECT count(*) FROM wod.profiles;
```

Beacon attaches the catalog again after a restart. With a
[persistent secret](#session-or-persistent), it stores only the name of the secret. A session secret is
gone after a restart, so Beacon stores the credentials of that secret with the catalog. Without a
master key, they are clear text. See [After a restart](/docs/2.1.0/data-sources/attach#after-a-restart).

The secret name and the catalog alias are independent. They are the same above only for
readability.

## Inspect and remove

```sql
SHOW SECRETS;                 -- name, type, option keys (never values), persistent
DROP SECRET wod;
DROP SECRET IF EXISTS wod;
```

`SHOW SECRETS` never returns a credential value.

## Session or persistent

A plain `CREATE SECRET` lives **in memory only**. Beacon forgets it when the server or the embedded
database stops.

`CREATE PERSISTENT SECRET` writes it **into `beacon.db`, encrypted** with XChaCha20-Poly1305. Beacon
reloads it when it opens the file:

```sql
CREATE PERSISTENT SECRET wod (TYPE BEACON, USERNAME 'analyst', PASSWORD '…');
```

A persistent secret needs a **master key**. Set the `BEACON_SECRETS_KEY` environment variable to
base64 of 32 bytes. `CREATE PERSISTENT SECRET` fails without the key. It never writes a plaintext
credential.

Beacon stores the name and the type in the clear. It encrypts the values.

::: warning Key changes
Beacon decrypts a persistent secret with the same key only. Do you change `BEACON_SECRETS_KEY`? Then
drop each persistent secret. Create each one again under the new key. Run each `ATTACH` with a password
or a token again.
:::

## Next

- [Object Storage](/docs/2.1.0/data-sources/object-storage): the datasets directory and other buckets
- [ATTACH](/docs/2.1.0/data-sources/attach): mirror a remote catalog
- [Remote Tables](/docs/2.1.0/sql/remote-tables): one remote table instead of a whole catalog
- [Access Control](/docs/2.1.0/security/access-control#the-model-at-a-glance): who may run `CREATE SECRET`
