# Delta Lake for TypeScript and JavaScript — Tables and snapshots

Read and write Delta Lake tables in Node.js, Bun and Deno with `delta-typescript`. Store rows in Parquet files and use the `_delta_log` transaction log to query earlier snapshots.

Node.js 22.15+ · [`delta-typescript` on npm](https://www.npmjs.com/package/delta-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

[![npm version](https://img.shields.io/npm/v/delta-typescript)](https://www.npmjs.com/package/delta-typescript)
[![weekly downloads](https://img.shields.io/npm/dw/delta-typescript)](https://www.npmjs.com/package/delta-typescript)
[![license](https://img.shields.io/npm/l/delta-typescript)](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/delta-typescript)](https://www.npmjs.com/package/delta-typescript)

## Quick start

Start in a fresh directory.

```sh
npm install delta-typescript
```

Save this as `example.mjs` and run `node example.mjs`. Keep both table handles to compare the snapshots before and after the append.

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

The first read returns `[]`. The second shows the north and south rows. Each table handle points to a specific version, so earlier readers keep their original snapshot.

## Choose a storage provider

For cloud storage, install the client for your chosen provider.

| Import path | Install alongside `delta-typescript` |
| --- | --- |
| `delta-typescript/s3` | `@aws-sdk/client-s3` |
| `delta-typescript/r2` | `@aws-sdk/client-s3` |
| `delta-typescript/gcs` | `@google-cloud/storage` |
| `delta-typescript/azure` | `@azure/storage-blob` and `@azure/core-auth` |

Try the [local Spark and Iceberg example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/delta-spark-iceberg.md)
to filter Delta rows and read the same Parquet files through an Iceberg mirror.

[Usage guide](docs/guide.md) · [File scans and development](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/GUIDE.md) · [Parity checks](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/parity/README.md)
