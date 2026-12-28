import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fileRecordCount, columnStatistics, statsForDeletionVector } from '../dist/statistics.js';
import { dataLocation, readData } from '../dist/storage.js';
import { sameBytes } from '../dist/writer-commit-utils.js';
import { unwrapPreservedVariantValue } from '../dist/variant.js';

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

test('scan statistics preserve exact numeric bounds with and without a JSON reviver', () => {
  const minimum = (type, literal) => columnStatistics({ stats: '{"minValues":{"value":' + literal + '}}' },
    { name: 'value', type, nullable: true, metadata: {} }, 'none').minimum;
  assert.equal(minimum('decimal(20,2)', '-999999999999999'), -99999999999999900n);
  assert.equal(minimum('long', '9007199254740993'), 9007199254740993n);
  assert.equal(minimum('long', '900719925474099.3E1'), 9007199254740993n);
  assert.equal(minimum('decimal(20,3)', '0.125'), 125n);
  assert.equal(minimum('decimal(20,3)', '125e-3'), 125n);
  assert.equal(fileRecordCount({ stats: '{"numRecords":1.0000000000000001}' }), undefined);
});

test('rejects unconfigured external reads and validates utility edge cases', async () => {
  assert.throws(() => dataLocation('%ZZ'), /Invalid Delta data path/);
  const boxed = Object.create({ value: 7 });
  assert.strictEqual(unwrapPreservedVariantValue(boxed), boxed);
  assert.equal(sameBytes(Uint8Array.of(1), new Uint8Array()), false);
  assert.equal(sameBytes(Uint8Array.of(1, 2), Uint8Array.of(1, 3)), false);
  await assert.rejects(readData({ read: async () => new Uint8Array() }, 'file:///outside/data.parquet'), /External Delta data path is disabled/);
  await assert.rejects(readData({ read: async () => new Uint8Array() }, '../outside/data.parquet'), /Invalid Delta data path/);
});
