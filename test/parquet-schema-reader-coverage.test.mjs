import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parquetMetadata, parquetSchema } from './parquet-utils.mjs';
import { readDataRows, writeDataRows } from '../dist/parquet.js';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });

test('reads projected flat and nested columns through parquet-typescript', async () => {
  const fields = [
    field('id', 'integer', false),
    field('record', { type: 'struct', fields: [field('name', 'string'), field('count', 'integer', false)] }),
    field('items', { type: 'array', elementType: 'integer', containsNull: true }),
  ];
  const expected = [
    { id: 1, record: null, items: [1, null] },
    { id: 2, record: { name: 'two', count: 2 }, items: [] },
  ];
  const encoded = writeDataRows(expected, fields, 'none');
  const metadata = parquetMetadata(encoded.bytes);
  const tree = parquetSchema({ schema: metadata.schema });
  assert.deepEqual(tree.children.map(({ element }) => element.name), ['id', 'record', 'items']);
  const storage = {
    async read(_key, range) {
      return range ? encoded.bytes.subarray(range.start, range.end) : encoded.bytes;
    },
  };
  assert.deepEqual(await Array.fromAsync(readDataRows(storage, {
    path: 'part.parquet', size: encoded.bytes.length, partitionValues: {},
  }, fields, [], 'none')), expected);
});
