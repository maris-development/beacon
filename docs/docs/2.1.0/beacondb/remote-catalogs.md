---
description: Beta. Attach a Beacon server as a catalog in BeaconDB. Query it as name.schema.table, with Flight SQL pushdown.
---

# Remote catalogs <Badge type="warning" text="beta" />

::: warning Beta. In development
BeaconDB is in beta. The Python API and the `beacon.db` file format can change in a new release
without notice. Report problems in the
[Beacon issue tracker](https://github.com/maris-development/beacon/issues).
:::

Point BeaconDB at a **Beacon server**. BeaconDB mirrors the whole catalog under a local name. You
can then query every remote schema and table as `name.schema.table`:

```python
con.attach("lake", "beacon://datalake.example.org:32011",
           username="analyst", password=…, tls=True)   # or token=… , or nothing for anonymous

con.sql("SELECT platform, avg(temperature) AS t "
        "FROM lake.public.obs WHERE depth < 100 GROUP BY platform").df()

# join LOCAL data against a REMOTE table in one statement
con.sql("SELECT l.*, r.temp FROM local_tbl l JOIN lake.public.ctd r ON l.id = r.id").df()

con.sql("SHOW TABLES FROM lake").df()   # the tables of one catalog
con.attached()        # ['lake']
con.detach("lake")    # True
```

## How it works

This feature runs over **Arrow Flight SQL**. The DataFusion federation optimizer pushes the largest
sub-plan down to the remote server. The sub-plan holds filters, projections, aggregates and joins
*between* remote tables. The remote server runs the sub-plan on its full engine. It then streams back
only the reduced result. The large scan therefore stays on the remote server. Your machine gets
only the answer.

`attach` contacts the remote server at once. It lists the schemas and tables. An unreachable or
unauthorized endpoint therefore fails at that moment, not at the first query. The list is a
snapshot. To get the tables that the remote server creates later, call the same `attach` again.
Beacon resolves the schema of each table at the first use.

The name cannot be `beacon` or the name of another remote. Use only letters, digits, `_` and `-`.
You can attach the same remote server many times under different names.
Connections to the same file in one process share the attached catalogs.

## In the next session

BeaconDB stores each attached catalog in `beacon.db`. The next `connect` attaches it again.
`detach` deletes the stored catalog. A read-only connection also attaches the stored catalogs, but
it refuses `attach` and `detach`.

BeaconDB also stores the credentials:

- With a `secrets_key`, it stores a password or a token encrypted.
- Without a `secrets_key`, it stores them as clear text. Each person who can read `beacon.db` can then
  read them.
- For a [persistent secret](/docs/2.1.0/beacondb/secrets), it stores only the name of the secret. For a
  session secret, it stores the password or the token of the secret.

::: warning Trust the file
BeaconDB contacts the address of each stored catalog when it opens a `beacon.db`. It also sends the
stored credentials to that address. Let only trusted persons write to the file, and open
only a file that you trust.
:::

You can call the same `attach` in each session. The name, the URL and `tls` must be equal to those of
the first call. A remote server that is down does not stop `connect`. See
[After a restart](/docs/2.1.0/data-sources/attach#after-a-restart).

## Credentials

Authenticate with a `username` and `password` pair for HTTP Basic, or with a bearer `token`. Do not
give both. Omit both only if the remote server allows anonymous access. The remote server applies its
own [access control](/docs/2.1.0/security/access-control) to your identity. BeaconDB has no
users for local files, but the remote server decides what your identity can read.

You can also store the credentials as a [secret](/docs/2.1.0/beacondb/secrets). Then
reference the secret:

```python
con.execute("CREATE SECRET lake (TYPE BEACON, USERNAME 'analyst', PASSWORD '…')")
con.attach("lake", "beacon://datalake:32011", secret="lake")
```

## Attach with SQL

The same works as a SQL statement. `con.attached()` shows the catalogs of both methods:

```python
con.execute("ATTACH 'beacon://datalake:32011' AS lake "
            "WITH ('username' 'analyst', 'password' '…', 'tls' 'true')")
con.execute("DETACH lake")
```

See the shared [`ATTACH` reference](/docs/2.1.0/data-sources/attach).
