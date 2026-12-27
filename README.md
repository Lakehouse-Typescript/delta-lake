# Delta TypeScript — Delta Lake tables in JavaScript

Read and write Delta Lake tables in TypeScript and JavaScript on Node.js, Bun, and Deno. Store rows in Parquet files and follow each table change through the `_delta_log` transaction log.

[![npm version](https://img.shields.io/npm/v/delta-typescript)](https://www.npmjs.com/package/delta-typescript)
[![weekly downloads](https://img.shields.io/npm/dw/delta-typescript)](https://www.npmjs.com/package/delta-typescript)
[![license](https://img.shields.io/npm/l/delta-typescript)](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/delta-typescript)](https://www.npmjs.com/package/delta-typescript)

Node.js 22.15.0+ · [`delta-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/FEATURES.md) · [Guides](#documentation) · [Development](#development) · [License](#license)

## Quick start

The installed command is `delta`. Its aliases are `delta-ts` and `delta-typescript`.
For scripts that used `delta-lake inspect`, use `delta inspect`.

Use Node.js 22.15 or later, Bun 1.4.5, or Deno 2.9.6. Install the package.

```sh
npm install delta-typescript
```

Save this example as `example.mjs` in your app, then run `node example.mjs`.
Start with a fresh `scratch-sales` directory name. The first read prints
an empty array, and the second prints the rows for `north` and `south`.
Each handle reads the table version it represents.

```js
import { createTable, s } from 'delta-typescript';

const schema = s.struct({
  id: s.integer(),
  label: s.string().nullable(),
});

const table = await createTable('./scratch-sales', schema);
const updatedTable = await table.append([
  { id: 1, label: 'north' },
  { id: 2, label: 'south' },
], { retries: 2 });
console.log(await table.read({ columns: ['id'] }));
const rows = await updatedTable.read({ columns: ['id', 'label'] });
console.log(rows);
```

The first read returns `[]` because `table` still points to the empty version.
The second reads the version returned by `append()` and shows both regions.
For a larger table, use `for await (const row of updatedTable.scan({ columns: ['id'] }))`
with a loop body that processes each ID as it arrives.

Try the [local Spark and Iceberg example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/delta-spark-iceberg.md)
to filter Delta rows and read the same Parquet files through an Iceberg mirror.

## What you can do

- Create and open tables, read rows, and append, replace, update, delete, or
  merge data.
- Read selected columns and filter rows with predicates or SQL strings.
- Build typed schemas with `s.struct()` or infer them from sample rows, then
  read selected data as column vectors.
- Write columnar data, use Variant and identity columns, and compact files.
- Connect S3, R2, Google Cloud Storage, Azure Blob Storage, or read-only HTTP
  storage. The `delta-typescript/browser` entry supports browser and edge reads.
- Work with Delta features such as change data feed, deletion vectors, row
  tracking, type widening, clustering, and V2 checkpoints.
- Read table history, follow change data, restore an earlier version, and run
  maintenance operations.
- Inspect a table with
  `npx --package=delta-typescript delta inspect ./table`.

The [usage guide](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/docs/guide.md) shows how to create, read, change, and store
tables.

### Read selected active files

Use paths from the same snapshot to split a scan across readers.
`selectFiles` returns a read-only view with `schema`, `scan` and
`scanColumnar`. It preserves snapshot order, partition values and deletion
vectors. Each selected path must be active and unique.

Append this to `example.mjs` to scan the snapshot returned by `append()`.

```ts
const paths = updatedTable.files().slice(0, 2).map(file => file.path)
for await (const batch of updatedTable.selectFiles(paths).scanColumnar()) {
  console.log(batch.rowCount)
}
```

## Choose a storage provider

The quick start allows two retries after the initial commit attempt when
another writer wins a conflict. `updatedTable` keeps the inferred `id` and
`label` fields across attempts. A write that supplies a new `sourceSchema`
can evolve the table, so its return type is wider.

| Import path | Install alongside `delta-typescript` |
| --- | --- |
| `delta-typescript/s3` | `@aws-sdk/client-s3` |
| `delta-typescript/r2` | `@aws-sdk/client-s3` |
| `delta-typescript/gcs` | `@google-cloud/storage` |
| `delta-typescript/azure` | `@azure/storage-blob` and `@azure/core-auth` |

## Documentation

- Generate the public API reference with `npm run docs:api`; CI uploads the HTML
  as the `api-reference` artifact.
- [Usage guide](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/docs/guide.md): create, read, write, and maintain tables.
- [Parity suite](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/parity/README.md): compare behavior with Spark and delta-rs.
- [Benchmark guide](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/benchmarks/README.md): rerun performance measurements.
- [Archived benchmark results](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/benchmarks/results.json).

## Narrow caught errors

Import `isDeltaError` from `delta-typescript` or `delta-typescript/errors` to
narrow a caught value. `isDeltaError(error, 'COMMIT_CONFLICT')` checks the
class and the exact `deltaCode`. Pass several values to handle a group, or
just the error to match the whole class. Use `getDeltaErrorCode` for errors
from another bundle.

## Development

Run the build and Node.js suite from the repository root:

```sh
npm ci
npm run build
npm test
```

The project also provides `npm run test:bun`, `npm run test:deno`, and
`npm run test:race`. Spark and delta-rs are used in the comparison suites.
See the [parity suite guide](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/parity/README.md) for setup instructions.

### Check which files a merge reads

Use composite keys to narrow candidate files with independent column bounds.
The pruning fixtures keep files with unknown bounds and check equivalent
UTF-8 keys against the merge predicate.

```sh
npm run build
node --test test/merge-pruning.test.mjs
```

## Lakehouse TypeScript ecosystem

Open-source data infrastructure libraries for TypeScript and JavaScript.

- [iceberg-typescript](https://www.npmjs.com/package/iceberg-typescript) — Apache Iceberg tables.
- [delta-typescript](https://www.npmjs.com/package/delta-typescript) — Delta Lake tables.
- [iceberg-sql](https://www.npmjs.com/package/iceberg-sql) — Embedded SQL.
- [iceberg-catalog](https://www.npmjs.com/package/iceberg-catalog) — REST catalog and SQL server.
- [parquet-typescript](https://www.npmjs.com/package/parquet-typescript) — Parquet files.
- [avro-type](https://www.npmjs.com/package/avro-type) — Avro files and serialization.

## License

[Apache License 2.0](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/LICENSE)

[lh-pkg]: https://www.npmjs.com/package/delta-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
