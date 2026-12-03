# delta-lake-ts

Read and write Delta Lake tables with TypeScript or JavaScript. A Delta table
stores its data in Parquet files and its history in the `_delta_log` folder.
This library runs on Node.js, Bun, and Deno.

## Quick start

The project supports Node.js 24+, Bun 1.4.5, and Deno 2.9.6.
From a clone of this repository, install dependencies and build the package:

```sh
npm ci
npm run build
```

Save this example as `example.mjs` in the repository root, then run
`node example.mjs`.

```js
import { createTable } from 'delta-lake-ts';

const schema = {
  type: 'struct',
  fields: [
    { name: 'id', type: 'integer', nullable: false, metadata: {} },
    { name: 'label', type: 'string', nullable: true, metadata: {} },
  ],
};

const table = await createTable('./scratch-sales', schema);
const updatedTable = await table.append([
  { id: 1, label: 'north' },
  { id: 2, label: 'south' },
]);
const rows = await updatedTable.read({ columns: ['id', 'label'] });
console.log(rows);
```

`createTable()` creates the table folder. `append()` returns a handle to the
new table version, and `read()` returns its rows. The package also includes
TypeScript declarations for type checking.

## What you can do

- Create and open tables, read rows, and append, replace, update, delete, or
  merge data.
- Read selected columns and filter rows with predicates or SQL strings.
- Build typed schemas with `s.struct()` or infer them from sample rows, then
  read selected data as column vectors.
- Write columnar data, use Variant and identity columns, and compact files.
- Connect S3, R2, Google Cloud Storage, Azure Blob Storage, or read-only HTTP
  storage. The `delta-lake-ts/browser` entry supports browser and edge reads.
- Work with Delta features such as change data feed, deletion vectors, row
  tracking, type widening, clustering, and V2 checkpoints.
- Read table history, follow change data, restore an earlier version, and run
  maintenance operations.
- Inspect a table from the command line with `npx delta-lake-ts inspect ./table`.

The [usage guide](docs/guide.md) shows common operations, advanced features,
runtime setup, cloud access, and write durability.

## Documentation

- [Usage guide](docs/guide.md): create, read, write, and maintain tables.
- [Parity suite](parity/README.md): compare behavior with Spark and delta-rs.
- [Benchmark guide](benchmarks/README.md): rerun performance measurements.
- [Archived benchmark results](benchmarks/results.json).

## Development

Run the build and Node.js suite from the repository root:

```sh
npm ci
npm run build
npm test
```

The project also provides `npm run test:bun`, `npm run test:deno`, and
`npm run test:race`. Spark and delta-rs are used in the comparison suites.
See the [parity suite guide](parity/README.md) for setup instructions.
