---
description: Query Beacon with standard SQL on Apache DataFusion. SELECT, WHERE, GROUP BY, JOIN, table functions such as read_netcdf(), DDL and a function reference.
---

# SQL Guide

Beacon uses [Apache DataFusion](https://datafusion.apache.org/) as its query engine. It gives you a
broad standard SQL dialect with `SELECT`, `WHERE`, `GROUP BY`, `JOIN`, `ORDER BY`, window functions
and more. Every transport below speaks the same dialect.

## Run SQL

| Interface | How |
| ------- | --- |
| **HTTP API** (server) | `POST /api/query` with `{ "sql": "..." }`. The SQL interface is on by default. |
| **Arrow Flight SQL** (server) | Any Flight SQL client, such as DataGrip, ADBC or DBeaver. It is on by default. |

## What you can query

**Registered tables**: any [external table](/docs/2.1.0/data-sources/external-tables) or
[view](/docs/2.1.0/server/view):

```sql
SELECT * FROM ocean_profiles LIMIT 100
```

**Files on demand**: use a [table function](/docs/2.1.0/sql/table-functions). You
register no table:

```sql
SELECT * FROM read_netcdf(['ctd/**/*.nc']) LIMIT 100
```

## Reference

- Rules: [Identifiers and case](/docs/2.1.0/sql/identifiers), [Paths and globs](/docs/2.1.0/sql/paths-and-globs) · [Sample data](/docs/2.1.0/sql/sample-data) for the examples
- Query syntax, in clause order: [SELECT](/docs/2.1.0/sql/select) · [JOIN](/docs/2.1.0/sql/join) · [WHERE](/docs/2.1.0/sql/where) · [GROUP BY](/docs/2.1.0/sql/group-by) · [UNION BY NAME](/docs/2.1.0/sql/union-by-name)
- Statements, A to Z: [`ATTACH` and remote tables](/docs/2.1.0/sql/remote-tables) · [COMMENT ON](/docs/2.1.0/sql/comment-on) · [COPY TO](/docs/2.1.0/sql/copy-to) · [CREATE EXTERNAL TABLE](/docs/2.1.0/sql/create-external-table) · [CREATE FUNCTION](/docs/2.1.0/sql/create-function) · [CREATE MATERIALIZED VIEW](/docs/2.1.0/sql/create-materialized-view) · [CREATE SECRET](/docs/2.1.0/sql/secrets) · [CREATE TABLE](/docs/2.1.0/sql/managed-tables) · [CREATE VIEW](/docs/2.1.0/sql/create-view) · [INSTALL](/docs/2.1.0/sql/plugins) · [SUMMARIZE](/docs/2.1.0/sql/summarize)
- Functions: [Table functions](/docs/2.1.0/sql/table-functions) · [Utility table functions](/docs/2.1.0/sql/table-functions-utility) · [Function reference](/docs/2.1.0/sql/function-reference) · [Spatial functions](/docs/2.1.0/sql/spatial-functions)

**Friendly SQL.** Beacon also supports these DataFusion extensions: `SELECT * EXCLUDE (col)`,
`REPLACE (…)`, `GROUP BY ALL`, `QUALIFY`, `UNION BY NAME`, `FROM` first (`FROM t SELECT …`),
`DESCRIBE`, `SHOW TABLES`, `SHOW COLUMNS`, `SHOW CATALOGS`, list literals and trailing commas.
