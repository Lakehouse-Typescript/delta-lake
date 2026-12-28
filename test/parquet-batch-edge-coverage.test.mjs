import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readDataRows, readFlatColumns, writeDataRows } from '../dist/parquet.js';
import { columnValues } from '../dist/parquet-batch-read.js';
import { columnStatistics } from '../dist/statistics.js';
import { rewriteParquetMetadata } from './parquet-utils.mjs';

const fields = [
  { name: 'id', type: 'integer', nullable: false, metadata: {} },
  { name: 'serial', type: 'long', nullable: false, metadata: {} },
];
const bytes = writeDataRows([{ id: 1, serial: 11n }, { id: 2, serial: 22n }], fields, 'none').bytes;
const storageFor = (contents) => ({ read: async () => contents });
const actionFor = (contents) => ({ path: 'part.parquet', size: contents.length, partitionValues: {} });

test('reads schema-evolved columns that are absent from an older Parquet file', async () => {
  const oldBytes = writeDataRows([{ id: 1 }, { id: 2 }], [fields[0]], 'none').bytes;
  const rows = await Array.fromAsync(readDataRows(storageFor(oldBytes), actionFor(oldBytes), [
    fields[0], { name: 'newColumn', type: 'string', nullable: true, metadata: {} },
  ], [], 'none'));
  assert.deepEqual(rows, [{ id: 1, newColumn: null }, { id: 2, newColumn: null }]);
});

test('rejects malformed Parquet column buffers returned by the chunk reader', () => {
  assert.throws(() => columnValues([{ rowStart: 0, rowEnd: 2, columnData: 'invalid' }], 0, 2),
    { deltaCode: 'CORRUPT_DATA' });
});

test('reuses decoded string arrays when one chunk covers the group', () => {
  const strings = Object.freeze(['first', null, 'last']);
  const chunks = [{ rowStart: 10, rowEnd: 13, columnData: strings }];
  assert.equal(columnValues(chunks, 10, 13), strings);
  assert.deepEqual(columnValues(chunks, 11, 13), [null, 'last']);
});

test('joins shared Int64 page chunks without copying', () => {
  const shared = BigInt64Array.from([11n, 22n]);
  const values = columnValues([
    { rowStart: 0, rowEnd: 1, columnData: shared.subarray(0, 1) },
    { rowStart: 1, rowEnd: 2, columnData: shared.subarray(1, 2) },
  ], 0, 2);
  assert.deepEqual(values, shared);
  assert.equal(values.buffer, shared.buffer);
});

test('copies separately allocated Int64 page chunks', () => {
  const first = BigInt64Array.of(11n);
  const second = BigInt64Array.of(22n);
  const values = columnValues([
    { rowStart: 0, rowEnd: 1, columnData: first },
    { rowStart: 1, rowEnd: 2, columnData: second },
  ], 0, 2);
  assert.deepEqual(values, BigInt64Array.of(11n, 22n));
  assert.notEqual(values.buffer, first.buffer);
});

test('fills missing column chunks and classifies complex statistics', () => {
  assert.deepEqual(columnValues([], 0, 0), []);
  assert.deepEqual(Array.from(columnValues([
    { rowStart: 1, rowEnd: 2, columnData: BigInt64Array.of(7n) },
    { rowStart: 2, rowEnd: 3, columnData: BigInt64Array.of(8n) },
  ], 0, 2)), [undefined, 7n]);
  assert.deepEqual(columnStatistics({
    path: 'part.parquet', size: 1, partitionValues: {},
    stats: '{"numRecords":2,"nullCount":{"id":0},"minValues":{"id":1},"maxValues":{"id":2}}',
  }, { name: 'id', type: { type: 'array', elementType: 'integer', containsNull: true } }, 'none'), {
    mayHaveNull: false, mayHaveValue: true,
  });
});

test('returns no flat-column result for malformed row counts and empty groups', async () => {
  const cases = [
    (metadata) => { metadata.num_rows = -1n; },
    (metadata) => { metadata.row_groups[0].num_rows = -1n; },
    (metadata) => { metadata.num_rows = 0n; },
    (metadata) => { metadata.num_rows = 3n; },
  ];
  for (const edit of cases) {
    const changed = rewriteParquetMetadata(bytes, edit);
    assert.equal(await readFlatColumns(storageFor(changed), actionFor(changed), [fields[0]]), undefined);
  }
  const emptyGroup = rewriteParquetMetadata(bytes, (metadata) => {
    metadata.row_groups[0].num_rows = 0n;
    metadata.num_rows = 0n;
  });
  assert.deepEqual(await readFlatColumns(storageFor(emptyGroup), actionFor(emptyGroup), [fields[0]]), []);
});

test('validates the file row count and propagates corrupt flat-column footers', async () => {
  const invalidCount = rewriteParquetMetadata(bytes, (metadata) => { metadata.num_rows = -1n; });
  await assert.rejects(Array.fromAsync(readDataRows(storageFor(invalidCount), actionFor(invalidCount), [fields[0]], [], 'none')),
    { deltaCode: 'CORRUPT_DATA' });
  await assert.rejects(readFlatColumns(storageFor(Uint8Array.of(1, 2, 3)),
    { path: 'broken.parquet', size: 3 }, [fields[0]]));
});

test('fails batch reads when Parquet metadata contains unsupported row counts', async () => {
  const badFile = rewriteParquetMetadata(bytes, (metadata) => { metadata.row_groups[0].num_rows = -1n; });
  await assert.rejects(Array.fromAsync(readDataRows(storageFor(badFile), actionFor(badFile), [fields[0]], [], 'none')),
    { deltaCode: 'CORRUPT_DATA' });
});
