# Upgrade to 0.3.0

Version 0.3.0 adds a read-only SQL adapter for Delta snapshots. Install the
SQL engine alongside the Delta package:

```sh
npm install delta-typescript@0.3.0 iceberg-sql@0.5.0
```

## Query a Delta snapshot with SQL

Import `deltaSource()` from the SQL subpath and register an opened Delta table
with `SqlSession`:

```ts
import { SqlSession } from 'iceberg-sql';
import { deltaSource } from 'delta-typescript/sql';

const sql = new SqlSession().register('events', deltaSource(table));
const result = await sql.query(
  'SELECT event_id, amount FROM events ORDER BY event_id',
);
```

The adapter reads the snapshot used to create it. It preserves exact decimal
and timestamp values, and pushes supported filters into the Delta scan while
SQL checks the final result.
