---
description: Read ODV ASCII files with read_odv_ascii(), on local disk or on S3. Beacon also reads zstd-compressed files.
---

# ODV ASCII

Beacon reads Ocean Data View ASCII files (`.txt`), also when zstd compresses them. Beacon does not
find ODV files in the [datasets directory](/docs/2.1.0/server/datasets#the-datasets-directory) automatically. Point the read function at the files.

| Read function | `STORED AS` | `COPY TO` |
| --- | --- | --- |
| `read_odv_ascii` | None | No |

## Read with a table function

```sql
SELECT * FROM read_odv_ascii('odv/**/*.txt') LIMIT 100;
```

The JSON query API also gives ODV ASCII as the `odv` source. See
[`read_odv_ascii`](/docs/2.1.0/sql/table-functions#read-odv-ascii).

Compress the files with zstd to make the storage and the reads smaller. Beacon finds the compression
and decompresses the file during the read:

```bash
zstd -9 < input.txt > output.txt.zst
```

## As an external table

ODV has no `STORED AS ODV`. Use a [view](/docs/2.1.0/server/view) to give the files a stable
name:

```sql
CREATE VIEW odv_profiles AS
SELECT * FROM read_odv_ascii('odv/**/*.txt');
```

## Write an ODV file

`COPY TO` does not write ODV. The HTTP API gives an ODV collection as a ZIP archive. See the `odv`
format in [output formats](/docs/2.1.0/api/querying/#output-formats).

## Options

ODV ASCII has no `STORED AS` type, so it has no table option. `read_odv_ascii` takes only the paths.
