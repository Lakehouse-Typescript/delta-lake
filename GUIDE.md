# Delta Lake file scans and development

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Selected files](#read-selected-active-files) · [API documentation](#documentation) · [Development](#development)

## CLI

The installed command is `delta`. Its aliases are `delta-ts` and `delta-typescript`.
For scripts that used `delta-lake inspect`, use `delta inspect`.

## Commit retries

The quick start allows two retries after the initial commit attempt when
another writer wins a conflict. `updatedTable` keeps the inferred `id` and
`label` fields across attempts. A write that supplies a new `sourceSchema`
can evolve the table, so its return type is wider.

## Read selected active files

Use paths from the same snapshot to split a scan across readers.
`selectFiles` returns a read-only view with `schema`, `scan` and
`scanColumnar`. It preserves snapshot order, partition values and deletion
vectors. Each selected path must be active and unique.

Append this to [the quick start](README.md#quick-start) in `example.mjs` to scan the snapshot returned by `append()`.

```ts
const paths = updatedTable.files().slice(0, 2).map(file => file.path)
for await (const batch of updatedTable.selectFiles(paths).scanColumnar()) {
  console.log(batch.rowCount)
}
```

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
