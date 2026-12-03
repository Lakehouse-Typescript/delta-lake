import assert from 'node:assert/strict';
import { test } from 'node:test';
import { compressLz4Raw } from '../dist/lz4-compress.js';
import { fileRecordCount, columnStatistics, statsForDeletionVector } from '../dist/statistics.js';
import { readData } from '../dist/storage.js';

test('caches file statistics and rewrites deletion vector counts without losing JSON numbers', () => {
  const file = {
    path: 'part.parquet',
    size: 10,
    dataChange: true,
    partitionValues: {},
    stats: '{"numRecords":2,"minValues":{"id":1},"maxValues":{"id":3},"nullCount":{"id":0}}',
  };
  assert.equal(fileRecordCount(file), 2n);
  assert.equal(fileRecordCount(file), 2n);
  assert.deepEqual(columnStatistics(file, { name: 'id', type: 'integer', nullable: false, metadata: {} }, 'none'), {
    minimum: 1, maximum: 3, mayHaveNull: false, mayHaveValue: true,
  });
  assert.equal(statsForDeletionVector(file, 2n), file.stats);
  const updated = JSON.parse(statsForDeletionVector(file, 4n));
  assert.equal(updated.numRecords, 4);
  assert.equal(updated.tightBounds, false);
  assert.equal(updated.minValues.id, 1);

  const malformed = { path: 'bad.parquet', size: 1, dataChange: true, partitionValues: {}, stats: 'not json' };
  assert.equal(fileRecordCount(malformed), undefined);
  assert.equal(fileRecordCount(malformed), undefined);
  assert.deepEqual(columnStatistics({ ...file, stats: '{"numRecords":2,"minValues":{"id":2147483648},"maxValues":{"id":3}}' }, {
    name: 'id', type: 'integer', nullable: false, metadata: {},
  }, 'none'), { maximum: 3, mayHaveNull: true, mayHaveValue: true });
  assert.deepEqual(JSON.parse(statsForDeletionVector(malformed, 5n)), { numRecords: 5, tightBounds: false });

  assert.equal(fileRecordCount({ stats_parsed: { numRecords: 2 } }), 2n);
  assert.equal(fileRecordCount({ stats_parsed: { numRecords: -1n } }), undefined);
  const reversed = { ...file, stats: '{"numRecords":3,"minValues":{"id":9},"maxValues":{"id":1},"nullCount":{"id":0}}' };
  assert.deepEqual(columnStatistics(reversed, { name: 'id', type: 'integer', nullable: false, metadata: {} }, 'none'), {
    mayHaveNull: false, mayHaveValue: true,
  });
});

test('compresses long LZ4 matches and rejects unconfigured external reads', async () => {
  const compressed = compressLz4Raw(new Uint8Array(20_000).fill(7));
  assert.ok(compressed.length > 0);
  await assert.rejects(readData({ read: async () => new Uint8Array() }, 'file:///outside/data.parquet'), /External Delta data path is disabled/);
  await assert.rejects(readData({ read: async () => new Uint8Array() }, '../outside/data.parquet'), /Invalid Delta data path/);
});
