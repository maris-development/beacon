---
description: ATTACH mirrors a whole remote Beacon catalog under a local name. Query every remote table as name.schema.table, with filters and joins pushed down.
---

# ATTACH

`ATTACH` mirrors the **whole** catalog of a remote Beacon under a local name. You can then query
every remote schema and table as `name.schema.table`. You register no table one at a time. `ATTACH`
is the catalog version of a single
[remote table](/docs/2.1.0/data-sources/remote-tables). Both use Arrow Flight SQL
federation. Both push down filters, aggregates and joins between tables on that remote.

Use `ATTACH` to query many tables from another Beacon, or to explore its catalog. Use a
[remote table](/docs/2.1.0/data-sources/remote-tables) when you need one table under a
fixed local name.

## Attach a catalog

```sql
ATTACH 'beacon://datalake:32011' AS lake
  WITH ('username' 'analyst', 'password' '…', 'tls' 'true');

SELECT platform, avg(temperature) AS t
FROM lake.public.obs
WHERE depth < 100
GROUP BY platform;

DETACH lake;
```

- **URL**: `beacon://host:port`, `grpc://…`, `http(s)://…` or a bare `host:port`. Beacon uses TLS
  with `'tls' 'true'` or with an `https://` URL. The URL can have a username and a
  password: `beacon://analyst:…@host:port`. Write a special character of them as a `%` code, for
  example `%2F` for `/`. The URL can also have a path, for a remote behind a reverse proxy. Beacon
  does not use a part after `?`.
- **Credentials**: give them in the URL, or in exactly one of three options. Use `'username'` and
  `'password'` for HTTP Basic. Use `'token'` for a bearer token. Use `'secret'` with the name of a
  [`TYPE BEACON` secret](/docs/2.1.0/sql/secrets). Omit all of them for anonymous access.
  The remote applies its own [RBAC](/docs/2.1.0/security/access-control) to your identity.
- **Type**: `'type'` is the type of the catalog. The only type is `beacon`, a remote Beacon. It is
  also the type of an `ATTACH` without this option.
- An option that the type does not know is an error. `'tls'` takes only `'true'` or `'false'`.
- Beacon contacts the remote at `ATTACH` time. It lists the schemas and tables as a snapshot. It
  resolves the schema of each table at the first use.
- The snapshot holds the tables of the remote itself. It leaves out each catalog that the remote
  attached.

### Rules for the name

- Use only letters, digits, `_` and `-`.
- Put a name with `-`, or a name that starts with a digit, in double quotes.
- The name cannot be `beacon`, in any case. That is the default catalog.
- The name cannot be in use for another remote. Run `DETACH` first.

You can attach the same remote many times under different names. Each name has its own credentials
and options:

```sql
ATTACH 'beacon://datalake:32011' AS lake WITH ('secret' 'analyst');
ATTACH 'beacon://datalake:32011' AS lake_public;
```

### The default catalog stays `beacon`

A table name without a catalog always means a table of `beacon`. You cannot detach `beacon`.
`SET datafusion.catalog.default_catalog` and `RESET datafusion.catalog.default_catalog` fail.

## List catalogs and tables

```sql
SHOW CATALOGS;                  -- beacon, and each attached catalog

SHOW TABLES;                    -- the tables of beacon
SHOW TABLES FROM lake;          -- the tables of lake, in each schema
SHOW TABLES FROM lake.public;   -- the tables of one schema
```

- `SHOW TABLES` does not list the tables of an attached catalog. Name the catalog after `FROM`.
- One name after `FROM` is always a catalog. For a schema, write `beacon.public` or `lake.public`.
- `IN` works as `FROM`.
- `information_schema.tables` lists the tables of each catalog.
- On a server, only the super-user can run these statements. See
  [Access control](/docs/2.1.0/security/access-control#metadata-schemas-are-the-super-user-s).

## How queries federate

A query over attached tables pushes down like a remote table. Beacon runs the filters, the projected
columns, the `LIMIT` and whole aggregates on the remote. It also runs a join between two tables of
the **same** attached catalog on the remote. Only the reduced result travels over the network. Use
`EXPLAIN` to check what Beacon pushes down. See
[Remote Tables](/docs/2.1.0/data-sources/remote-tables#how-pushdown-works) for the
details and the limitations. They apply here in the same way.

## After a restart

Beacon stores each attached catalog in `beacon.db`. The next start attaches it again and reads its
list of tables again. `DETACH` deletes the stored catalog.

Beacon also stores the credentials, so each `ATTACH` works again after a restart:

| Credentials | Stored in `beacon.db` |
|---|---|
| None | Nothing |
| A [persistent secret](/docs/2.1.0/sql/secrets#session-or-persistent) | The name of the secret |
| A session secret, a password or a token, with a master key | The credentials, encrypted |
| A session secret, a password or a token, without a master key | The credentials, as clear text |

The master key is `BEACON_SECRETS_KEY`. Set it before the `ATTACH` to encrypt the credentials. To
encrypt credentials that are clear text, set the key and run the same `ATTACH` again.

A copy of the clear text can stay in `beacon.db` after that `ATTACH`, and also after a `DETACH`. If
other persons can read the file, change the password or the token on the remote.

::: warning Clear text without a master key
Without a master key, each person who can read `beacon.db` can read the password or the token. Beacon
writes a warning to the log for each such `ATTACH`.
:::

::: warning The text of a statement
The log, `beacon.system.query_metrics` and `beacon.system.failed_queries` keep the text of each
statement, also of a statement that fails. A password or a token in
the text of an `ATTACH` or a `CREATE SECRET` is readable there, and both tables are in `beacon.db`.
Keep `beacon.db` and the log private.
:::

::: warning Trust the file
Beacon contacts the address of each stored catalog when it opens a `beacon.db`. It also sends the
stored credentials to that address. Let only trusted persons write to the file, and open
only a file that you trust.
:::

### Views over an attached catalog

A [view](/docs/2.1.0/sql/create-view) can read an attached table. After a restart, Beacon loads such
a view when the catalog has its connection. If the remote is down, a query on the view gives the
reason, and a later query loads the view. Until then, `SHOW TABLES` does not list the view.

A view keeps the connection that it had when it loaded. After an `ATTACH` with a new password or a new
token, create the view again.

### Run the same `ATTACH` again

You can run the same `ATTACH` again at any time, for example in a script that runs at each start.
Beacon then connects again, reads the new list of tables and stores the credentials of that
statement. The name, the URL and `'tls'` must be equal to those of the first `ATTACH`. The
username and the password in a URL can differ.

### A remote that does not answer

A remote that is down does not stop the start of Beacon. The start waits at most 5 seconds for all
catalogs together. A catalog without a connection keeps its name, and `SHOW CATALOGS` lists it. A
query on it connects again. If that fails, the query gives an error with the reason:

| Reason | Do this |
|---|---|
| `the connection to the remote failed` | Check the remote. After 10 seconds, the next query tries again. If the remote refuses the password or the token, run the same `ATTACH` with the new one, or change the persistent secret. |
| `its secret does not exist` | Check `BEACON_SECRETS_KEY` first. Beacon loads no persistent secret when the key is absent or a different one. If the key is correct, create the secret again with `CREATE PERSISTENT SECRET`. |
| `its credential is not usable` | Run the same `ATTACH` again. The master key is absent or a different one. |
| `its type is unknown` | Use the Beacon version that made the catalog, or run `DETACH`. |
| `its stored definition is not readable` | Run `DETACH` and then `ATTACH`. |

The server log has the full reason. `information_schema.tables` shows no tables of a catalog without
a connection.

## Detach a catalog

```sql
DETACH lake;
```

`DETACH` removes the mirrored catalog from the local session. It changes nothing on the remote
server. A query that runs at that moment continues to its end.

- **To see new remote tables**, run the same `ATTACH` again.
- **A grant stays after `DETACH`.** A grant on `lake.public.obs` applies again to the next catalog
  with the name `lake`. See [Access control](/docs/2.1.0/security/access-control).
- **A comment stays after `DETACH`.** It also applies again to the next catalog with the name
  `lake`. See [Comments on an attached table](/docs/2.1.0/sql/comment-on#comments-on-an-attached-table).

## From a client

`ATTACH` runs on the server, so any client can issue it. Send it as an ordinary statement from the
[Python client](/docs/2.1.0/connect/python), the [CLI](/docs/2.1.0/connect/cli) or the HTTP
API. See [Remote Tables](/docs/2.1.0/sql/remote-tables) for the table-level equivalent.
