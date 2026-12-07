import assert from 'node:assert/strict';
import { test } from 'node:test';
import { prepareDataWriter, readParquetRecords } from '../dist/parquet.js';

test('writes and reads a large Snappy file with the synchronous codec', async () => {
  const values = Array.from({ length: 34_000 }, (_, index) => `label-${String(index).padStart(8, '0')}`);
  const writer = prepareDataWriter([{ name: 'label', type: 'string', nullable: false, metadata: {} }], 'none', undefined,
    { codec: 'SNAPPY', pageVersion: 2 });
  const encoded = writer.encode([values], values.length);
  const rows = await readParquetRecords({ read: async () => encoded.bytes }, 'snappy-large-file.parquet');
  assert.equal(rows.length, values.length);
  assert.equal(rows[0].label, values[0]);
  assert.equal(rows.at(-1).label, values.at(-1));
});
