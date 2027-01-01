# Usage guide

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Create, open, and read a table](#create-open-and-read-a-table) · [Cloud and browser storage](#cloud-and-browser-storage) · [Unity Catalog and CLI](#unity-catalog-and-cli) · [Change table data](#change-table-data) · [Write columns and compact files](#write-columns-and-compact-files) · [Use Variant and identity columns](#use-variant-and-identity-columns) · [Delta table features](#delta-table-features) · [Write durability](#write-durability) · [Run with Bun or Deno](#run-with-bun-or-deno) · [Read more](#read-more)

Use this guide to create, read, and change Delta Lake tables with
`delta-typescript`. Start with the [README](../README.md) for installation and a
short example.

## Create, open, and read a table

Define a schema (the table's column names and types), create a table, and add
rows. Each write returns a handle to the new table version.

```ts
import { createTable, openTable } from 'delta-typescript';

const schema = {
  type: 'struct',
  fields: [
    { name: 'id', type: 'integer', nullable: false, metadata: {} },
    { name: 'label', type: 'string', nullable: true, metadata: {} },
  ],
} as const;

const table = await createTable('./scratch-sales', schema);
const updatedTable = await table.append([
  { id: 1, label: 'north' },
  { id: 2, label: 'south' },
]);

const rows = await updatedTable.read({
  columns: ['id', 'label'],
  where: { op: 'gte', column: 'id', value: 2 },
});
console.log(rows);

const reopenedTable = await openTable('./scratch-sales');
```

`as const` keeps the schema literal types, so `createTable()` carries the row
shape into `append()`, `read()`, and `scan()`.

Build a schema from typed fields or infer it from representative rows:

```ts
import { createTable, inferSchema, s } from 'delta-typescript';

const schema = s.struct({ id: s.long(), label: s.string().nullable() });
const typed = await createTable('./typed-events', schema);
await typed.append([{ id: 1n, label: 'opened' }]);

const rows = [{ id: 2n, label: 'closed' }, { id: 3n, label: null }];
const inferred = await createTable('./inferred-events', inferSchema(rows), { rows });
```

JavaScript numbers in sample rows can infer Delta integer, long, or double
columns. TypeScript models those read values as `number | bigint`. Use
`s.integer()`, `s.long()`, or `s.double()` to choose a fixed type.

For `s.map()`, pass a JavaScript `Map` or an array of key-value pairs.
Each key must be unique after conversion to the declared type. For example,
`1` and `1n` both become `1n` for `s.long()`. Binary keys compare by their
bytes and structured keys compare by their contents. A duplicate raises
`INVALID_ARGUMENT` and leaves the previous table version intact.

`read()` returns an array of rows. Use `columns` to choose returned fields,
`where` to filter rows, and `limit` to cap the result. Reads, deletes, updates,
and predicate overwrites accept the same filter forms: a JavaScript callback,
a `Predicate` object, or a SQL filter string. A `Predicate` filters top-level
scalar columns and supports comparisons, `in`, string prefixes, null checks,
NaN checks, and `and`, `or`, and `not`. SQL filter strings such as
`"id > 5 AND label = 'West'"` are supported as well.
For `CAST(timestamp AS DATE)` in SQL filters, set `timeZone` to the session's
IANA time zone; it defaults to `UTC`.

Return a boolean directly from each JavaScript filter. An `update()` callback
returns an object with the fields to change. Both callbacks run synchronously
and receive independent copies of the row, including nested values. Use the
returned object to apply edits.

You can reuse plain row objects, arrays, maps, dates and byte buffers as soon
as you call `createTable()`, `append()`, `overwrite()` or `merge()`. Each write
captures its data and settings, including nested values, before it waits for
storage. Queued updates, deletes and conflict retries keep the original filter
and assignments. An update callback can reuse a buffer for each returned patch.
Row getters run during normalization, and an `AbortSignal` stays live.

Use `scan()` to process rows as an async iterator:

```ts
for await (const row of updatedTable.scan({ columns: ['id', 'label'] })) {
  console.log(row.id, row.label);
}
```

In Node and the browser, a literal `columns` list gives each result its
selected fields. A filter still receives the full row. For names chosen at
runtime, TypeScript marks each possible field or column vector as optional.
Fixed names in a mixed list stay required.

When migrating shared settings typed as `ReadOptions`, use `as const satisfies`
to keep a fixed selection precise. For a runtime selection, check the field
or vector before using it.

```ts
import type { DeltaRow, ReadOptions } from 'delta-typescript';

const ids = { columns: ['id'] } as const satisfies ReadOptions<DeltaRow<typeof schema>>;
for await (const row of updatedTable.scan(ids)) {
  console.log(row.id);
}

function selectedColumns(name: 'id' | 'label') {
  return updatedTable.readColumnar({ columns: [name] });
}
const selected = await selectedColumns('label');
if (selected.columns.label) {
  console.log(selected.columns.label.length);
}
```

Use `readColumnar()` when downstream code consumes vectors by field:

```ts
const batch = await updatedTable.readColumnar({ columns: ['id', 'label'] });
console.log(batch.rowCount, batch.columns.id, batch.columns.label);
await updatedTable.append(batch);
```

Use `scanColumnar()` to consume bounded batches with the same projection,
filter, limit, and cancellation options as `scan()`.
Columnar reads return `Int32Array` and `BigInt64Array` for non-nullable
integer and long columns. Other columns use arrays. Use `scanColumnar()` for
large results that can be processed a batch at a time. Both columnar APIs
read directly from Parquet columns for supported predicates and apply deletion
vectors before returning results. Row callbacks and row-tracking metadata use
the row reader.

```ts
for await (const batch of updatedTable.scanColumnar({ columns: ['id'], batchSize: 4096 })) {
  console.log(batch.rowCount, batch.columns.id);
}
```

Row and columnar reads return independent `Uint8Array` values for binary
fields, including partition keys and nested items. You can edit one value
and write the rows back with the other values intact.

`appendBatches()` consumes a synchronous or asynchronous stream of columnar
batches in one commit. It reads each input once, combines small batches by
partition, and flushes partial files at the end. Vectors can be indexed arrays
or borrowed objects with `length` and `get(index)`. The producer can reuse
its buffers when the next batch is requested.

The defaults are 100,000 rows per file, a 128 MiB target per file, 64 MiB
across pending partitions and 128 active partitions. The byte limits estimate
uncompressed values. Allow extra space for the input batch, the largest row,
encoding and commit metadata. Tune these with `maxRowsPerFile`,
`targetFileSizeBytes`, `maxBufferedBytes` and `maxActivePartitions`.
Use `createTable(path, schema, { batches })` for an initial streaming commit
or `overwriteBatches(batches)` for an atomic full replacement.

Streaming writes use the current table schema. To supply `sourceSchema`, use
`append()` or `appendArrow()`. For a predicate, dynamic partition overwrite
or schema replacement, use `overwrite()`. Passing these options to the
corresponding batch methods raises `INVALID_ARGUMENT` before the stream starts.

Pass an explicit iterable to `overwriteBatches`. An empty iterable replaces the
table with zero rows. Streaming overwrites run once, with transaction IDs and
automatic retries disabled.

After a known conflict, eligible streams reuse fully staged files when the
write definition still matches. Set `retries: 0` for immediate conflict reporting.
An optional transaction ID skips batches already committed by the application.

```ts
async function* incomingBatches() {
  yield { rowCount: 2, columns: { id: [3, 4], label: ['east', 'west'] } };
  yield { rowCount: 1, columns: { id: [5], label: ['north'] } };
}

const appended = await updatedTable.appendBatches(incomingBatches(), {
  transaction: { appId: 'daily-import', version: 1 },
});
console.log(await appended.operationMetrics());
```

### Order transaction versions by stream

Each `appId` tracks the highest committed transaction version for that stream.
Table creation and appends capture the application ID and version when you
call the method. Supply both fields together, or omit `transaction` for an
ordinary write. Pass an explicit empty array to record an empty batch.
Submit batches in increasing order and await each commit before starting the
next one for the same ID. Once version 16 commits, Delta treats versions 16
and below as already processed, even when they contain different rows.

For Kafka, give each topic partition its own stable application ID. Different
partitions can then commit in parallel. Use the last offset in each ordered
batch as its version.

```ts
const topic = 'orders';
const partition = 3;
const lastOffset = '9007199254740993';
const appId = `sales-import:${topic}:${partition}`;
const transaction = { appId, version: BigInt(lastOffset) };

const saved = await updatedTable.append([{ id: 3, label: 'east' }], { transaction });
console.log(saved.transactionVersion(appId));
```

After a restart, open the latest snapshot and use `transactionVersion(appId)`
to resume. To retry an uncertain commit, submit the same batch with the same
ID and version. `appendBatches()` checks the marker before consuming the
stream. If you set `delta.setTransactionRetentionDuration`, choose a duration
that covers your longest replay window.

### Commit several stream positions together

Use `appendWithTransactions` to append rows from multiple streams in one
table version. Supply a distinct application ID for each stream. The rows
and every marker become visible together. An empty row array advances
only the markers.

```ts
const savedBatch = await updatedTable.appendWithTransactions(
  [{ id: 3, label: 'east' }, { id: 4, label: 'west' }],
  [{ appId: 'orders:0', version: 12n }, { appId: 'orders:1', version: 8n }],
);
```

If the snapshot already covers every marker, the call reuses that snapshot
and skips the write. A partially covered batch or a concurrent commit raises
`COMMIT_CONFLICT`. Refresh the table and rebuild the rows and markers for
the remaining offsets. This method makes one commit attempt.

### Exchange Arrow batches

For fields with matching names and types, pass batches from Iceberg's
`scanArrow()` directly to Delta's `appendArrowBatches()`. Delta's Arrow schema
and buffers preserve exact scalar, nested, decimal, timestamp, and Variant
values, including Variant integer widths and the UUID, float, and time types.
JavaScript row and columnar reads expose UUIDs as strings, floats as numbers,
and times as microsecond `bigint` values.

The streaming writer reads each Arrow vector on demand, so it can flush a
file or stop on cancellation partway through a large record batch.

```ts
import { scanArrow } from 'iceberg-typescript/arrow';
import type { LocalTable } from 'iceberg-typescript/table';
import type { DeltaTable } from 'delta-typescript';

declare const source: LocalTable;
declare const destination: DeltaTable;

const copied = await destination.appendArrowBatches(
  scanArrow(source, { columns: ['id', 'label'], batchSize: 4096 }),
);
console.log(copied.version);
```

Use `overwriteArrowBatches()` to publish a complete replacement from a file
reader, a stream of record batches, or another table's `scanArrow()`. The
writer reads the source once and commits all partitions together. With change
data feed enabled, readers receive the previous rows as deletes and the new
rows as inserts. Pass an empty iterable to publish an empty snapshot.

```ts
const refreshed = await destination.overwriteArrowBatches(
  sourceTable.scanArrow({ batchSize: 4096 }),
  { maxBufferedBytes: 8 * 1024 * 1024 },
);
```

Use `appendArrow()` for one batch. Set `sourceSchema` in its options when the
batch uses a schema that is evolving into the destination schema.

### Query with embedded SQL

Register a Delta snapshot with either `spark-sql` or `iceberg-sql`.

```ts
import { openTable } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';
import { SqlSession } from 'spark-sql';

const table = await openTable('./events');
const session = new SqlSession().register('events', deltaSource(table));
const result = await session.query('SELECT COUNT(*) FROM events');
console.log(result.rows);
```

Use the same adapter with `SqlSession` from `iceberg-sql`. The adapter streams
selected columns from the supplied snapshot in batches. Use
`deltaSource(await table.atVersion(version))` to query an earlier snapshot.
For SQL writes, register `writableDeltaSource` with `spark-sql`. Each statement
reads a fixed snapshot. Successful writes advance the provider for subsequent
statements. The original Delta handle continues to refer to its own version.

```ts
import { writableDeltaSource } from 'delta-typescript/sql';

const sales = writableDeltaSource(await openTable('./scratch-sales'));
const db = new SqlSession().register('sales', sales);
await db.execute("INSERT INTO sales (id, label) SELECT 10, 'east'");
await db.execute("UPDATE sales SET label = 'west' WHERE id = 10");
const result = await db.query('SELECT * FROM sales VERSION AS OF 1');
```

`INSERT INTO` and full-table `INSERT OVERWRITE` stream their input.
Use row-local conditions for `UPDATE` and `DELETE`. `MERGE INTO` keeps the
source rows and a lookup index in memory and streams the target. Size the
source for that working set. Each mutation uses the table's native commit
and change feed handling.

`latest()` returns a new handle for the newest table version. Use that handle
after writes made through another handle:

```ts
const latestTable = await table.latest();
```

For tables populated by `lakehouse-kafka`, `restore(version)` restores the
partition offsets together with the data files. It keeps writer epochs added
since that version, with their offsets reset to zero, so older writers stay
fenced. This applies to the reserved `kafka-lakehouse-ts-v1|` partition IDs.
Other applications keep their current transaction versions. Restart the
Kafka sink from the restored checkpoint and replay the removed events.

Use `atVersion(version)` or `atTimestamp(timestamp)` to open an earlier
snapshot. These calls return generic rows by default. Pass `{ schema }` to validate the
selected snapshot and infer its row type. `restore(version, { schema })` uses
the same option to type the restored snapshot. Use `history({ limit: 20 })` to
inspect recent commits. The same schema option works when opening an existing table:

```ts
const salesSchema = s.struct({ id: s.integer(), label: s.string().nullable() });
const reopenedTable = await openTable('./scratch-sales', { schema: salesSchema });
const ids = await reopenedTable.read({ columns: ['id'] });
const original = await reopenedTable.atVersion(0n, { schema: salesSchema });
```

Schema validation compares logical column names, types, nullability, and
whether each field has a default, identity, or generated value. Column mapping
IDs, identity counters, and field order can differ. An explicit row type such as
`openTable<Sale>(path)` supplies a TypeScript assertion for callers that manage
the schema separately.

## Cloud and browser storage

For a custom `DeltaStorage`, set `maxWholeFileReadBytes` to favor range reads
when a scan needs only a few columns. A value of `128 * 1024` keeps the
single-request path for files up to 128 KiB. The default ceiling is 512 KiB.
A smaller ceiling trades additional range requests for fewer transferred
bytes when the file size is known and the storage supports ranges.

Cloud storage adapters have focused entry points for S3, Cloudflare R2, Google
Cloud Storage, and Azure Blob Storage. Install the SDK for each cloud adapter
you use. Each adapter supports atomic create-if-absent commits. For example,
use the standard AWS credential chain with S3:

```ts
import { DeltaTable } from 'delta-typescript';
import { S3Storage } from 'delta-typescript/s3';

const storage = new S3Storage({ bucket: 'analytics', region: 'eu-central-1' });
const table = await DeltaTable.open(storage);
```

The first S3 commit verifies conditional creates with a marker at
`.delta-lake-ts-internal/.delta-lake-ts-condition-check-v1` under the table
prefix. Grant the S3 credential `s3:PutObject` access to the table prefix so
the marker, data files, and `_delta_log` objects can be written.

Import `R2Storage` from `delta-typescript/r2`, `GcsStorage` from
`delta-typescript/gcs`, and `AzureBlobStorage` from `delta-typescript/azure`. R2
accepts an S3-compatible endpoint and credentials, or a Cloudflare Workers R2
binding through the root `R2BindingStorage` export. `GcsStorage` uses
Application Default Credentials. You can also pass a `client` that implements
`GcsClient` from `delta-typescript/gcs`. The adapter exposes this interface
through `storage.client`. Keep your SDK client variable for additional Google
Cloud Storage operations. `AzureBlobStorage` accepts a container URL
and Azure credential, or a connection string and container name. Set
`allowExternalFiles: true` on a storage adapter when a trusted table references
HTTP(S) data files; the default configuration reads files from the table's
storage location.

Public and presigned tables can use range reads through `HttpStorage`. Supply a
listing function for the table's directory index:

```ts
import { BrowserDeltaTable, HttpStorage } from 'delta-typescript/browser';

const storage = new HttpStorage({
  baseUrl: 'https://data.example.net/sales/',
  list: (directory) => directoryIndex.list(directory),
});
const table = await BrowserDeltaTable.open(storage);
const recent = await table.read({ where: "date >= '2025-01-01'" });
```

For redirected browser reads, use a same-origin redirect endpoint so the client
can inspect each target and apply the cross-origin header rules before following
it.

The browser entry contains read-only table APIs, `HttpStorage`, and
`R2BindingStorage` for browser, Worker, and edge runtimes.

## Unity Catalog and CLI

`UnityCatalogClient` looks up a three-part table name and requests short-lived
table credentials. Pass a storage factory to connect the returned location and
credentials to a storage adapter. Long-lived table handles refresh credentials
before they expire and call the factory with the refreshed credentials:

```ts
import { UnityCatalogClient } from 'delta-typescript';
import { S3Storage } from 'delta-typescript/s3';

const catalog = new UnityCatalogClient({ endpoint, token });
const table = await catalog.openTable('main.analytics.events', {
  storage: (info, credentials) => {
    const aws = credentials.aws_temp_credentials;
    if (!aws) {throw new Error('The table did not return AWS credentials');}
    const location = new URL(info.storage_location);
    return new S3Storage({
      bucket: location.hostname,
      prefix: decodeURIComponent(location.pathname.slice(1)),
      credentials: {
        accessKeyId: aws.access_key_id,
        secretAccessKey: aws.secret_access_key,
        sessionToken: aws.session_token,
      },
    });
  },
});
```

Inspect a local table with
`npx --package=delta-typescript delta inspect ./table`. Add
`--vacuum-preview` to include a list of files eligible for vacuum.

### Catalog-managed tables

Use `openCatalogTable()` with a `DeltaCatalog` implementation for tables that
use catalog-managed commits. The adapter resolves the table by name, supplies
its storage and latest ratified version, and atomically ratifies commit proposals.

```ts
import { openCatalogTable, type DeltaCatalog } from 'delta-typescript';

declare const catalog: DeltaCatalog;
const table = await openCatalogTable(catalog, 'main.analytics.events');
const updated = await table.append([{ id: 1 }]);
```

`resolveTable()` returns the coherent latest version and the ratified commits
still held by the catalog. A commit can contain inline bytes or a staged path.
`commit()` receives the complete Delta actions and transaction ID. Return
`conflict` for a definitively rejected proposal and raise an error when the
outcome is uncertain. The adapter can authorize maintenance through
`authorizeMaintenance()`. Checkpoints use published versions.

## Change table data

- `append(rows)` adds rows.
- `overwrite(rows)` replaces the table rows. Its options also support a row
  predicate or dynamic partition overwrite.
- `update({ where, values })` applies a patch to matching rows.
- `delete({ where })` removes matching rows.
- `merge(rows, { keys })` matches source rows by the selected key columns and
  applies the configured insert, update, or delete behavior.

For example, update one row and merge a new set of rows:

```ts
const updated = await updatedTable.update({
  where: { op: 'eq', column: 'id', value: 2 },
  values: { label: 'east' },
});

const merged = await updated.merge(
  [
    { id: 2, label: 'east' },
    { id: 3, label: 'west' },
  ],
  { keys: ['id'] },
);
```

For conditional merges, provide a SQL join expression and ordered clauses.
Conditions and assignments use the `source` and `target` aliases. The first
matching clause in each group applies. Place unconditional clauses last.

```ts
import { s } from 'delta-typescript';

const incomingSchema = s.struct({ id: s.integer(), label: s.string(), action: s.string() });
const result = await merged.merge([{ id: 2, label: 'east', action: 'update' }], {
  sourceSchema: incomingSchema,
  on: 'source.id = target.id',
  whenMatched: [
    { action: 'delete', condition: "source.action = 'delete'" },
    { action: 'update', condition: "source.action = 'update'", set: { label: 'source.label' } },
  ],
  whenNotMatched: [{ action: 'insert', values: { id: 'source.id', label: 'source.label' } }],
  whenNotMatchedBySource: [{ action: 'delete', condition: 'target.id < 0' }],
});
console.log(await result.operationMetrics());
```

`whenNotMatched` expressions use the source alias. `whenNotMatchedBySource`
expressions use the target alias. Set `evolveSchema: true` with `sourceSchema`
to add incoming columns.

Delta indexes equality between top-level source and target columns when
every match requires that equality. The types can be identical or any
combination of `byte`, `short`, `integer` and `long`. A source ID outside the
target type's range can still trigger `whenNotMatched`. For example,
`source.id = target.id AND (target.seq IS NULL OR source.seq > target.seq)`
checks the full condition only for matching IDs. This also works with
`IN`, `BETWEEN`, casts and arithmetic. The planner can skip casts for unrelated pairs.
An equality used for pruning must hold across every branch of an `OR`.

A source row that fails the sequence check can still trigger `whenNotMatched`.
To ignore stale updates, put the sequence check in the `whenMatched` condition
instead. Delta can skip unrelated files unless the merge has a
`whenNotMatchedBySource` clause.

Concurrent append writers refresh to the latest table snapshot and retry commit
conflicts up to 32 times by default. A short capped backoff spreads retries
across writers. Set the `retries` option on `append()` to choose a different
retry count.

On tables with column mapping, a retry requires every existing column path to
keep its ID and physical name. Adding a nullable column is compatible. Dropping
and recreating a column under the same name causes `COMMIT_CONFLICT`. Reopen
the table and verify the new column before resubmitting the batch.

When the table definition remains unchanged, eligible appends, including
transactional writes, reuse staged data files and assign row-tracking IDs for
the new version. For busy tables, start with a bounded number of writers and
measure retry frequency and end-to-end latency together.

Use `onRetry` on any append method to observe each successful
snapshot refresh after a conflict. The callback runs before the next attempt.
It reports the one-based retry number, contested log version, scheduled backoff,
refresh time, and files and bytes available for reuse. `transactionSkipped`
is true when another commit already covers this transaction.

```ts
await updatedTable.append([{ id: 4, label: 'west' }], {
  onRetry({ retry, conflictVersion, backoffMs, refreshMs, reusedFiles, reusedBytes, transactionSkipped }) {
    console.log({ retry, conflictVersion, backoffMs, refreshMs, reusedFiles, reusedBytes, transactionSkipped });
  },
});
```

A conflict that exhausts the retry budget reaches the caller with
`deltaCode === 'COMMIT_CONFLICT'`. Reopen the table and reuse the original
transaction ID and version when retrying the batch.

Writes accept `maxStringBytes` to set the maximum UTF-8 size of each string.
The default and maximum are 64 MiB. Strings must contain valid Unicode.

`optimize()` also refreshes and replans after commit conflicts, with eight retries
by default. Set its `retries` option to choose the count. Progress callbacks can
run again as each attempt plans and writes its files.
When the selected input files and table definition remain unchanged, eligible
optimizations reuse their staged output across retries.

For `update()`, `delete()`, `merge()`, and `overwrite()`, set `retries` to
replan against the latest snapshot. The default is a single attempt. Replanning
includes concurrent changes and requires the same table definition. Schema replacement uses a single attempt. Progress
callbacks can run again on each attempt. For example, an overwrite with retries
applies to the latest matching rows.

For pure `update()` and `delete()` callbacks, set `retryCallbacks: true` alongside
a positive retry count. Each retry evaluates the callbacks on fresh rows, so
keep side effects such as sending notifications outside the callbacks.
Retry-enabled updates and deletes sharing a storage instance run in order
within the process. Independent writers use optimistic commits and randomized
backoff.

```ts
const updated = await table.update({
  where: row => row.id % 2 === 0,
  values: row => ({ v: row.v + 1 }),
  retries: 5,
  retryCallbacks: true,
})
```

`append()` and key-based `merge()` can add nullable columns in the same commit.
Pass the incoming schema with the `sourceSchema` option. Use `renameColumn()`,
`dropColumn()`, and `widenColumn()` to evolve an existing schema. TypeScript
infers the new row shape after a literal top-level column edit. Dynamic edits,
source schema evolution, and `restore()` return generic rows. Pass the expected
schema to `latest()` to get a validated row type for the resulting table.

Write timestamp columns with a timestamp string or a `bigint` in
microseconds. Zoned timestamp columns also accept a `Date`. Use
`new Date(milliseconds)` to write an epoch-millisecond value. For time travel,
`atTimestamp(number)` uses epoch milliseconds. Omit
nullable, default, and generated fields when the table can supply their values.
Use `DeltaWriteRow<typeof schema>` for input data and `DeltaRow<typeof schema>`
for read results. `merge()` checks its key names against the typed table.

When a generated expression converts a zoned timestamp to a date, pass the
session's IANA `timeZone` to each write that evaluates the expression. For
example, use `table.update({ where: 'id = 1', values: { label: 'closed' },
timeZone: 'America/New_York' })` to compute the date in New York.

## Write columns and compact files

Columnar writes accept a row count and one array per column. The same
`append()` and `overwrite()` methods accept rows or column vectors. The
`ColumnarBatch` type describes this input.

```ts
const columnarTable = await updatedTable.append({
  rowCount: 2,
  columns: {
    id: new Int32Array([3, 4]),
    label: ['east', 'west'],
  },
});
```

Use `createTable()` with the `columnar` option to create a populated table, or
`overwrite()` to replace rows in an open table. Use `optimize()` to
compact files. With `{ copyRowGroups: true }`, it can reduce file count by
copying compatible Parquet row groups while retaining their contents.

## Use Variant and identity columns

Variant columns store semi-structured values. JavaScript values can include
primitives, `bigint`, `Date`, `Uint8Array`, arrays, and plain objects. Reads
preserve Variant dates, decimals, and timestamps as tagged `VariantScalar`
values, so their type and precision survive a rewrite. `Date` inputs create a
Variant timestamp with millisecond precision; use `variantScalarValue()` for
exact decimal, date, and sub-millisecond timestamp values. Enable Variant
shredding with `variantShredding: true` when creating a table, or with
`delta.enableVariantShredding=true` in `setProperties()`. The reader
reconstructs values from both shredded and unshredded Parquet files.

```ts
import { createTable, s, VARIANT_NULL, variantScalarValue } from 'delta-typescript';

const schema = s.struct({ payload: s.variant().nullable() });

const table = await createTable('./scratch-events', schema, {
  variantShredding: true,
});
await table.append([
  { payload: { kind: 'opened', details: { source: 'web', extra: null } } },
  { payload: variantScalarValue({ type: 'timestamp', value: 1_700_000_000_123_456n }) },
  { payload: VARIANT_NULL },
  { payload: null },
]);
```

A top-level `null` is SQL NULL. Use `VARIANT_NULL` for a Variant value that
contains JSON `null`. Nulls inside Variant arrays and objects are ordinary
JavaScript `null` values. A `VariantScalar` has a `type` tag and an exact
integer or decimal payload, such as `{ type: 'decimal', unscaled: 1234n,
scale: 2 }`.

Identity columns use a `long` field with `delta.identity.start`,
`delta.identity.step`, and `delta.identity.allowExplicitInsert` metadata.
Omitted values are generated in the configured direction. The table schema
stores the latest `delta.identity.highWaterMark` after each commit. Set
`delta.identity.allowExplicitInsert` to `true` to provide values directly.
Table rewrites retain stored identity values.

```ts
import { createTable } from 'delta-typescript';

const identitySchema = {
  type: 'struct',
  fields: [
    {
      name: 'id',
      type: 'long',
      nullable: false,
      metadata: {
        'delta.identity.start': 1,
        'delta.identity.step': 1,
        'delta.identity.allowExplicitInsert': false,
      },
    },
    { name: 'event', type: 'string', nullable: false, metadata: {} },
  ],
} as const;

const identityTable = await createTable('./scratch-identity', identitySchema);
await identityTable.append([{ event: 'opened' }, { event: 'closed' }]);
```

## Delta table features

- Use `setProperties()` to enable change data feed, in-commit timestamps,
  deletion vectors, row tracking, type widening, and V2 checkpoints. For table
  creation, `createTable()` also accepts `changeDataFeed`,
  `inCommitTimestamps`, `deletionVectors`, `rowTracking`, and
  `checkpointPolicy` options.
- Enable change data feed to read row changes with `changes(start, end)`.
  The method reads change-data files when present. When a commit replaces a
  deletion vector on the same Parquet file, the reader compares both vectors
  in one scan. It emits newly deleted rows as `delete` and restored rows as
  `insert` in physical row order within that file. Each payload uses the schema
  of its commit. Use `_commit_version` and a field check to narrow values
  across a rename. The change type, version, and timestamp retain their
  `ChangeType`, `bigint`, and `Date` types across commits.
- Read row IDs and commit versions with `read({ includeRowTracking: true })`.
  A literal `true` adds `_metadata` to each row or batch of vectors. With a
  runtime boolean, TypeScript makes `_metadata` optional.
- For partial row changes, `delete()`, `update()`, and `merge()` can record
  deleted row positions in a deletion vector while keeping the Parquet file.
  Reads support inline vectors from Spark and Rust Kernel as well as shared
  sidecar files. Scans and restores check row positions against the Parquet
  footer. With deletion vectors enabled, `delete()` and `update()` use
  Parquet statistics to skip row groups that fall outside the predicate.
  When reading these tables from Python with `deltalake`, select the DataFusion
  engine with `table.to_pandas(engine="datafusion")`. Use this engine for
  deletion vector support in place of the default PyArrow reader. See the
  [Delta-rs querying guide](https://delta-io.github.io/delta-rs/latest/usage/querying-delta-tables/).
- Set clustering columns with `clusterBy` in `createTable()` or with
  `setClusteringColumns()`. New files include the required statistics, and
  `optimize()` sorts eligible rows by the selected columns.
- Store partition columns in each Parquet file with
  `materializePartitionColumns: true` or the table property
  `delta.feature.materializePartitionColumns=supported`. Set
  `delta.writePartitionColumnsToParquet=true` to request the same layout with
  a writer setting.
- Validate SQL check expressions with `addConstraint()`. Set a column default
  with `setColumnDefault()` and apply it with the exported `DEFAULT` value.
- Write classic or V2 checkpoints with `checkpoint()`. Automatic checkpoints
  use an interval of 10 commits by default; configure `delta.checkpointInterval`
  to choose another interval.
- Preview eligible data files with `vacuumDryRun()` and remove them with
  `vacuum()`. Preview expired log entries and checkpoint files with
  `metadataCleanupDryRun()`, then remove them with `metadataCleanup()` while
  retaining an anchor checkpoint for the remaining history.
- Follow new change data with `changesSince(version)`, which reads commits after
  the given version.

Pass an `AbortSignal` to reads, writes, `optimize()`, and `vacuum()` to cancel
work. Reads and writes also accept `onProgress` callbacks for file and row
progress. Cancellation is checked before commit publication. Once publication
starts, the operation reports the commit outcome.

Snapshot reads use available Delta log compaction files to reduce the number of
individual commits read. History and change data continue to use the original
commits.

For new Parquet files, `delta.parquet.format.version` selects DataPageV1
(`1.0.0`) or DataPageV2 (`2.x.x`). `delta.parquet.compression.codec` accepts
`uncompressed`, `none`, `snappy`, `gzip`, `lz4_raw`, and `zstd`. Unset
settings use DataPageV1 and ZSTD.

Optional sizing properties configure the Parquet layout. Set
`delta.parquet.row-group-size-bytes`, `delta.parquet.page-size-bytes`, and
`delta.parquet.page-row-limit` to positive integers. Their writer defaults are
128 MiB per row group, 1 MiB per page, and 20,000 rows per page.
For broad reader compatibility, keep each row group within 1,048,576 rows,
4,194,304 values per column, and 16,777,216 selected values in total. Readers
also support Parquet pages up to 128 MiB and footers up to 16 MiB.
Writes cap files at 1,048,576 rows and page row limits at 1,048,576 rows.
Wide tables and nested values can use smaller files to stay within reader limits.

Inspect `deltaParquetReadLimits` from `delta-typescript` to size a batch for
the reader. Its frozen fields include `rowGroupRows`, `columnValues` and
`rowGroupValues`. Use `isDeltaReadLimitError(error)` to read `resource`,
`actual`, `limit` and `unit` when a count exceeds a ceiling. The optional
`limitName` field identifies a key in `deltaParquetReadLimits`, such as
`rowGroupRows`. Use `deltaParquetReadLimits[error.limitName]` when the key is
present. Older Parquet readers can supply a measurement with `limitName` set
to `undefined`. These errors retain the `CORRUPT_DATA` code and preserve the
original Parquet error as `cause` when the reader supplies the measurements.

### Use a measured layout for integer-heavy transfers

For the six-column transfer workload in the [storage benchmark](../benchmarks/README.md#delta-and-iceberg-storage-comparison), this profile wrote 8,240,182 Parquet bytes across 18 data files for 900,000 rows:

```ts
const transferTable = await table.setProperties({
  'delta.parquet.compression.codec': 'snappy',
  'delta.parquet.format.version': '2.0.0',
  'delta.parquet.row-group-size-bytes': '134217728',
  'delta.parquet.page-size-bytes': '1048576',
  'delta.parquet.page-row-limit': '20000',
});

await transferTable.append(batch, { maxRowsPerFile: 100_000 });
```

The aligned Iceberg profile wrote 8,248,768 Parquet bytes for the same rows.
This profile is ready for tables where matching those measured settings is
useful. The properties apply to newly written Parquet files.

## Write durability

Local writes sync staged files and publish each commit exclusively by default.
On Linux, synced writes also flush directory entries before reporting success.
The Windows filesystem path uses exclusive publication and file syncing.

To use buffered writes, pass `syncWrites: false` when creating the table and
when opening it for writes:

```ts
await createTable('./scratch-buffered', schema, { syncWrites: false });
const table = await openTable('./scratch-buffered', { syncWrites: false });
```

The table metadata records the selected policy, and each mutation checks it.
Buffered writes publish commits exclusively and favor throughput over
per-commit durability. Use synced writes when multiple engines share a table
or when each commit should be durable before the call returns.

If a commit raises `DeltaCommitOutcomeUnknownError`, reopen the table and
compare `error.commitId` with the `txnId` in commit history before retrying.

## Run with Bun or Deno

The ESM package runs directly in Bun and Deno after dependencies are
installed. Deno needs read permission for the package and table, and write
permission for tables that change.

For Bun, install dependencies, build, and run the example:

```sh
bun install --no-save --ignore-scripts
bun ./node_modules/typescript/bin/tsc
bun example.mjs
```

For Deno, install dependencies, build, and run the example with table-folder
permissions:

```sh
deno install --node-modules-dir=auto --no-lock
deno run --no-check --node-modules-dir=manual --allow-read --allow-write \
  --allow-env=TMPDIR,TMP,TEMP node_modules/typescript/bin/tsc
deno run --no-lock --node-modules-dir=manual \
  --allow-read="$PWD" --allow-write="$PWD" example.mjs
```

## Read more

- [Parity suite](../parity/README.md) compares operations with Spark and
  delta-rs.
- [Benchmark guide](../benchmarks/README.md) explains the performance runs.
