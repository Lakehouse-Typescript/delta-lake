# Delta Lake for TypeScript and JavaScript - Read and write versioned tables

Use `delta-typescript` in Node.js, Bun or Deno. Each write creates a new table version. The transaction log in `_delta_log` records which Parquet files make up each snapshot.

Node.js 22.15+ · [`delta-typescript` on npm](https://www.npmjs.com/package/delta-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

[![npm version](https://img.shields.io/npm/v/delta-typescript)](https://www.npmjs.com/package/delta-typescript)
[![weekly downloads](https://img.shields.io/npm/dw/delta-typescript)](https://www.npmjs.com/package/delta-typescript)
[![license](https://img.shields.io/npm/l/delta-typescript)](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/delta-typescript)](https://www.npmjs.com/package/delta-typescript)

## Quick start

Compare two snapshots of the same sales table. Start in a fresh directory so the example can create `./scratch-sales`.

```sh
npm install delta-typescript
```

Save this as `example.mjs` and run `node example.mjs`. Keep both table handles so you can compare the table before and after `append`.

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

Both reads happen after the append. Why do they return different rows?

- `table.read()` still returns `[]`. The original handle points to the empty table.
- `updatedTable.read()` returns `north` and `south`. The handle returned by `append` points to the new snapshot.

Each reader can keep working with its own version as more rows arrive.

## Choose a storage provider

Install the client that matches the storage path you import.

| Import path | Install alongside `delta-typescript` |
| --- | --- |
| `delta-typescript/s3` | `@aws-sdk/client-s3` |
| `delta-typescript/r2` | `@aws-sdk/client-s3` |
| `delta-typescript/gcs` | `@google-cloud/storage` |
| `delta-typescript/azure` | `@azure/storage-blob` and `@azure/core-auth` |

Try the [local Spark and Iceberg example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/delta-spark-iceberg.md)
to filter Delta rows and read the same Parquet files through an Iceberg mirror.

## Command line

Run `npx delta --help` to see available options. Run `npx delta --version` to check the installed version.

After running `example.mjs`, use `npx delta inspect ./scratch-sales --vacuum-preview` to review cleanup candidates. The [publication replay](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/publication-replay.md) shows how readers reopen a specific version after a column rename.

[Usage guide](docs/guide.md) · [File scans and development](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/GUIDE.md) · [Parity checks](https://github.com/Lakehouse-Typescript/delta-lake/blob/main/parity/README.md)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `delta`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `delta` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/delta" --version
```
