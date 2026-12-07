import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DeltaError } from '../dist/errors.js';
import { assertParquetPageValues, maxParquetPageBytes, maxParquetPageValues, normalizeParquetError } from '../dist/parquet-limits.js';

test('normalizes Parquet and storage errors while preserving unrelated thrown values', () => {
  const existing = new DeltaError('INVALID_ARGUMENT', 'already normalized');
  assert.equal(normalizeParquetError(existing), existing);
  assert.equal(normalizeParquetError('thrown value'), 'thrown value');

  const direct = Object.assign(new Error('direct'), { icebergCode: 'INVALID_METADATA' });
  assert.equal(normalizeParquetError(direct).deltaCode, 'INVALID_METADATA');

  const storage = Object.assign(new Error('denied'), { icebergCode: 'ACCESS_DENIED' });
  assert.equal(normalizeParquetError(storage).deltaCode, 'IO_FAILURE');

  const unknown = Object.assign(new Error(''), { icebergCode: 'FUTURE_ERROR' });
  const normalized = normalizeParquetError(unknown);
  assert.equal(normalized.deltaCode, 'CORRUPT_DATA');
  assert.equal(normalized.message, 'Invalid or corrupt Parquet data');
  assert.equal(normalized.cause, unknown);

  const hostile = new Proxy(new Error('hostile'), {
    getOwnPropertyDescriptor() {throw new Error('descriptor trap');},
  });
  assert.equal(normalizeParquetError(hostile), hostile);

  const range = normalizeParquetError(new RangeError('bad range'));
  assert.equal(range.deltaCode, 'CORRUPT_DATA');
  assert.equal(range.message, 'bad range');
  const ordinary = new Error('ordinary');
  assert.equal(normalizeParquetError(ordinary), ordinary);
});

test('accepts the Parquet page value limit and rejects invalid value counts', () => {
  assertParquetPageValues(0);
  assertParquetPageValues(maxParquetPageValues);
  assert.throws(() => assertParquetPageValues(0.5), { deltaCode: 'CORRUPT_DATA' });
  assert.throws(() => assertParquetPageValues(maxParquetPageValues + 1), { deltaCode: 'CORRUPT_DATA' });
  assert.equal(maxParquetPageBytes, 256 * 1024 * 1024);
});
