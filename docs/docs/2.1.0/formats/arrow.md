---
description: Read Arrow IPC files with read_arrow() or an external table, and write them with COPY TO.
---

# Arrow IPC

Beacon reads Arrow IPC files (`.arrow`, `.feather`) with zero-copy column access, and it writes
Arrow IPC files.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_arrow` | `ARROW` | Yes |

## Read with a table function

```sql
SELECT * FROM read_arrow('cruises/*.arrow');
```

See [`read_arrow`](/docs/2.1.0/sql/table-functions#read-arrow).

## As an external table

```sql
CREATE EXTERNAL TABLE cruises
STORED AS ARROW
LOCATION 'cruises/**/*.arrow';
```

See [Options](#options) and [`CREATE EXTERNAL TABLE`](/docs/2.1.0/sql/create-external-table).

## Write with COPY TO

```sql
COPY (SELECT * FROM cruises) TO 'exports/cruises.arrow' STORED AS ARROW;
```

See [`COPY TO`](/docs/2.1.0/sql/copy-to).

## Options

Arrow IPC has no format option for a read or a write. The
[table keys](/docs/2.1.0/formats/#table-keys) work on an Arrow table, for example
`skip_invalid_files_on_scan`.
