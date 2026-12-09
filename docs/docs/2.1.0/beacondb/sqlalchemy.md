---
description: Beta. The beacondb:// SQLAlchemy dialect. Use pandas.read_sql, reflection, notebooks and BI tools against an embedded beacondb.
---

# SQLAlchemy <Badge type="warning" text="beta" />

::: warning Beta. In development
BeaconDB is in beta. The Python API and the `beacon.db` file format can change in a new release
without notice. Report problems in the
[Beacon issue tracker](https://github.com/maris-development/beacon/issues).
:::

The package includes a `beacondb://` dialect. `pip install beacondb` also installs SQLAlchemy.
The SQLAlchemy ecosystem therefore works at once. This covers
`pandas.read_sql`, reflection, notebooks and BI tools:

```python
from sqlalchemy import create_engine
engine = create_engine("beacondb:///beacon.db")     # or "beacondb://" for in-memory
# give the connect options in the URL query:
#   beacondb:///beacon.db?read_only=true&datasets=/data

import pandas as pd
pd.read_sql("SELECT platform, avg(temperature) AS t FROM obs GROUP BY platform", engine)
```

The embedded database has no users. A URL with a user name, password or token raises
`sqlalchemy.exc.ArgumentError`. The Beacon server owns users and roles.

Reflection uses the `information_schema` of Beacon. It covers
`inspect(engine).get_table_names()`, `get_columns(...)` and `has_table(...)`. The engine commits
automatically. `commit()` and `rollback()` do nothing, because Beacon has no transaction over
several statements.
