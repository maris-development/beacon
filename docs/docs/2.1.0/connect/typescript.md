---
description: "@maris-development/beacon-client is a TypeScript SDK for Beacon. Run SQL or the JSON query DSL from Node.js or the browser. Build queries with a fluent builder."
---

# Beacon TypeScript SDK

`@maris-development/beacon-client` is a TypeScript and JavaScript SDK for a Beacon server. It runs
in **Node.js 18 and later** and in the **browser**. It uses the global `fetch`.
It runs SQL and the [JSON query DSL](/docs/2.1.0/api/querying/json). It
decodes the zstd-compressed Arrow IPC results of Beacon into plain JS row
objects. It also gives a fluent query builder in the style of EF Core and LINQ.

The SDK lives in the Beacon repository, under
[`beacon-clients/beacon-ts`](https://github.com/maris-development/beacon/tree/main/beacon-clients/beacon-ts).

## Install

```bash
npm install @maris-development/beacon-client
```

The SDK has two normal dependencies. `apache-arrow` decodes the result. `fzstd`
is a small zstd decompressor in pure JavaScript. Both install automatically. You
set up nothing. Beacon returns zstd-compressed Arrow IPC. The SDK registers an
fzstd codec with `apache-arrow`. The results therefore decode at once.

## Quick start

```ts
import { BeaconClient } from "@maris-development/beacon-client";

const beacon = new BeaconClient({ url: "http://localhost:5001" });

// Run SQL and get plain JS row objects (decoded from the Arrow stream).
const { rows, queryId, table } = await beacon.query(
  "SELECT temperature, salinity FROM read_netcdf(['file.nc']) LIMIT 5",
);

// Or use the structured JSON query DSL.
const result = await beacon.query({
  select: [{ column: "temperature", alias: "temp_c" }, "salinity"],
  filter: { column: "depth", gt_eq: 0, lt_eq: 100 },
  limit: 100,
});

// Inspect the catalog.
const tables = await beacon.tables();
const info = await beacon.info();
```

Every query returns `{ rows, queryId, table }`. `rows` holds the decoded JS
objects. `queryId` is the `x-beacon-query-id` of the server. Use it to fetch the
query metrics. `table` is the [Arrow](https://arrow.apache.org/) `Table`. It
gives zero-copy access.

## Query builder (EF Core / LINQ-style)

The fluent builder writes the JSON DSL for you. JavaScript cannot overload an
operator. A predicate therefore uses a method, as in `col("d").gte(0)`. It does
not use `d >= 0`. The rest reads like the method syntax of EF Core.

```ts
import { column, func, col } from "@maris-development/beacon-client";

const { rows } = await beacon
  .from({ netcdf: { paths: ["ctd.nc"] } })       // or .fromNetcdf("ctd.nc"), .fromTable("t")
  .select("temperature", column("salinity", "sal"), func("avg", ["temperature"], "mean"))
  .where((x) => x.depth.gte(0).and(x.depth.lte(100)))  // x.<col> → comparison methods
  .orderByDescending("temperature")
  .skip(0)
  .take(100)
  .execute();                                     // → { rows, queryId, table }

// EF-style terminals:
const list = await beacon.from("ctd").select("*").toArray();      // just rows
const one = await beacon.select("temperature").where(col("id").eq(7)).first();

// Other outputs from the same builder:
const arrow = await beacon.from("ctd").select("temperature").toArrow();  // Arrow Table
for await (const batch of beacon.from("ctd").select("temperature").stream()) {
  /* RecordBatch */
}

// Inspect or reuse the DSL without running it:
const dsl = beacon.from("ctd").select("temperature").where(col("d").gte(0)).build();
```

## Admin operations

Give the client admin Basic auth credentials. It can then manage the server.
It registers external tables. It manages crawlers. It also drops tables:

```ts
const beacon = new BeaconClient({
  url: "http://localhost:5001",
  username: "beacon-admin",
  password: "beacon-password",
});
```

The client sends the credentials on every request. The server checks them with
`GET /api/admin/check`. The [REST API reference](/docs/2.1.0/api/) lists every
admin endpoint.

## Call the admin path alias

Beacon serves each endpoint a second time below `/admin`. Set `apiPrefix` to send
each call through that prefix:

```ts
import { ADMIN_API_PREFIX, BeaconClient } from "@maris-development/beacon-client";

const beacon = new BeaconClient({
  url: "http://localhost:5001",
  apiPrefix: ADMIN_API_PREFIX,
  username: "beacon-admin",
  password: "beacon-password",
});

await beacon.tables(); // GET /admin/api/tables
```

Use this when a proxy in front of Beacon protects `/api/*`. The alias needs the
admin credentials for each endpoint. Read the
[admin path alias](/docs/2.1.0/api/#admin-path-alias) for the rules.

`basePath` and `apiPrefix` are separate. `basePath` gives the prefix that the
server runs under (`BEACON_BASE_PATH`). `apiPrefix` comes after it.

## Use in a browser

The SDK works with a bundler. It runs in the browser without a change. The
default CORS policy of Beacon is `*`, and it allows the `Authorization` header. A
browser application can therefore call the server directly. The
[Admin Web UI](/docs/2.1.0/connect/web-admin-ui) uses this SDK only. It is a
good example.
