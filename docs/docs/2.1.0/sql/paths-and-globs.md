---
description: How Beacon matches a path or a glob in a read function and in a LOCATION. In a glob, * crosses folders. A grant on a path uses a different rule.
---

# Paths and globs

A read function, such as `read_parquet`, and the `LOCATION` of an external table take a path. A
path with no scheme is relative to the
[datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory). This page gives the rules
for the path and for the glob characters in it.

## Path forms

| Form | Example | Reads |
| --- | --- | --- |
| A file | `'obs/a1.parquet'` | This one file. |
| A glob | `'obs/*.parquet'` | Each file that matches the pattern. |
| A list | `['obs/a1.parquet', 'ctd/*.parquet']` | Each file of each path. A read function takes a list in `[...]`, a `LOCATION` takes a list in `(...)`. |
| An absolute path | `'/obs/a1.parquet'` | The same file as `'obs/a1.parquet'`. A leading `/` names the datasets directory. |
| A folder | `'obs/'` | Each file under the folder, of each type. |

Use a file or a glob. A folder reads **each** file under it, also a file of a different type. A
`notes.txt` file in `obs/` then stops a Parquet read with an error. A path with no `/` at the end
and no glob, such as `'obs'`, names a file, not a folder.

## Glob characters

| Character | Matches | Example |
| --- | --- | --- |
| `*` | Zero or more characters, **also `/`** | `obs/*.parquet` |
| `**` | The same as `*` | `obs/**/*.parquet` |
| `?` | One character | `obs/a?.parquet` |
| `[ab]` | One character of the set | `obs/[ab]1.parquet` |
| `[a-z]` | One character of the range | `obs/[a-c]1.parquet` |
| `[!a]` | One character that is not in the set | `obs/[!a]1.parquet` |

Beacon does not support `{a,b}`. A read function with `'obs/{a1,b1}.parquet'` finds no file, and
an external table with it gets no columns. Use a list instead.

A match is case-sensitive. `*.parquet` does not match `A3.PARQUET`.

## Example

The datasets directory holds these files:

```text
obs/a1.parquet
obs/a2.parquet
obs/b1.parquet
obs/notes.txt
obs/sub/c1.parquet
obs/sub/deep/d1.parquet
```

Each path reads these files:

| Path | Files that Beacon reads |
| --- | --- |
| `'obs/*.parquet'` | `a1`, `a2`, `b1`, `sub/c1`, `sub/deep/d1` |
| `'obs/**/*.parquet'` | `a1`, `a2`, `b1`, `sub/c1`, `sub/deep/d1` |
| `'obs/*/*.parquet'` | `sub/c1`, `sub/deep/d1` |
| `'obs/*1.parquet'` | `a1`, `b1`, `sub/c1`, `sub/deep/d1` |
| `'obs/a?.parquet'` | `a1`, `a2` |
| `'obs/[ab]1.parquet'` | `a1`, `b1` |
| `'obs/sub/'` | `sub/c1`, `sub/deep/d1` |
| `'obs/'` | Each file, also `notes.txt`. The Parquet read fails on that file. |

`*` crosses folders, so `'obs/*.parquet'` also reads the files in `sub/` and in `sub/deep/`. To
read only the top folder, name a pattern that the deeper files do not match, or give a list.

## A grant on a path uses a different rule

In [`GRANT ... ON PATH`](/docs/2.1.0/security/access-control), `*` stays in one folder and `**`
crosses folders. The same text can thus reach more files in a read than in a grant:

| Pattern | A read reaches | A grant covers |
| --- | --- | --- |
| `obs/*` | Each file under `obs/`, at each depth | Only the files directly in `obs/` |
| `obs/**` | Each file under `obs/`, at each depth | Each file under `obs/`, at each depth |

A read of `obs/*.parquet` with a grant on `obs/*` therefore fails on `obs/sub/c1.parquet`. Grant
`obs/**`, or name the files. See
[How Beacon checks a read](/docs/2.1.0/security/access-control#how-beacon-checks-a-read).

## Related

- [Table functions](/docs/2.1.0/sql/table-functions): each read function and its arguments.
- [`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table#location): the `LOCATION` forms
  of each table type. A Delta, Iceberg or Icechunk table takes a table directory, not a glob.
- [Object Storage](/docs/2.1.0/data-sources/object-storage#paths-and-schemes): a path with a URL
  scheme, such as `s3://`.
