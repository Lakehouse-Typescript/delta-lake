import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DeltaError, DeltaReadLimitError, isDeltaReadLimitError } from 'delta-typescript/errors';
import { deltaParquetReadLimits, isDeltaReadLimitError as fromRoot } from 'delta-typescript';
import {
  assertParquetPageValues, assertParquetRowGroup, maxParquetPageBytes, maxParquetPageValues, normalizeParquetError,
} from '../dist/parquet-limits.js';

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
  assert.throws(() => assertParquetPageValues(maxParquetPageValues + 1), { deltaCode: 'CORRUPT_DATA', limitName: 'parquetPageValues' });
  assert.equal(maxParquetPageBytes, 128 * 1024 * 1024);
});

test('Delta distinguishes limits from malformed counts and retains the measured value', () => {
  const limits = deltaParquetReadLimits;
  assert(Object.isFrozen(limits));
  assert.equal(fromRoot, isDeltaReadLimitError);
  const rows = BigInt(limits.rowGroupRows);
  const count = BigInt(limits.columnValues);
  const column = (name, num_values) => ({ meta_data: { num_values, path_in_schema: [name] } });
  const group = { num_rows: rows, columns: [column('n', count)] };
  assertParquetRowGroup(group);
  assert.throws(() => assertParquetRowGroup({ ...group, num_rows: rows + 1n }), (error) => {
    assert(error instanceof DeltaReadLimitError);
    assert(isDeltaReadLimitError(error));
    assert(isDeltaReadLimitError(error, 'Parquet footer', 'Parquet row group'));
    assert.equal(isDeltaReadLimitError(error, 'Parquet footer'), false);
    assert.equal(error.deltaCode, 'CORRUPT_DATA');
    assert.equal(error.actual, rows + 1n);
    assert.equal(error.limitName, 'rowGroupRows');
    assert.equal(error.limit, limits[error.limitName]);
    assert.equal(error.unit, 'rows');
    return true;
  });
  assert.throws(() => assertParquetRowGroup({ ...group, num_rows: -1n }), (error) =>
    error instanceof DeltaError && !isDeltaReadLimitError(error));
  const tooWide = { ...group, columns: [column('n', count + 1n)] };
  assert.throws(() => assertParquetRowGroup(tooWide), { actual: count + 1n, limit: limits.columnValues, limitName: 'columnValues' });
  const columns = ['a', 'b', 'c', 'd', 'e'].map((name) => column(name, count));
  assertParquetRowGroup({ ...group, columns }, ['a', 'b', 'c', 'd']);
  assert.throws(() => assertParquetRowGroup({ ...group, columns }), {
    actual: count * 5n, limit: limits.rowGroupValues, limitName: 'rowGroupValues',
  });
});

test('Parquet budget details cross the adapter with the original error attached', () => {
  const error = Object.assign(new Error('page too large'), {
    icebergCode: 'DATA_SIZE_LIMIT', actual: 101, limit: 100, unit: 'bytes', resource: 'Parquet stored page size',
  });
  const normalized = normalizeParquetError(error);
  assert.equal(normalized.limitName, undefined);
  assert(isDeltaReadLimitError(normalized));
  assert.equal(normalized.cause, error);
  assert.equal(normalized.actual, 101);
  assert.equal(normalized.limit, 100);
  assert.equal(normalized.unit, 'bytes');
  assert.equal(normalized.resource, error.resource);
  for (const limitName of ['parquetStoredPageBytes', 'parquetPageValues', 'futureLimit', 'toString', 1]) {
    const source = Object.assign(new Error('translated'), error, { resource: 'translated', limitName });
    const translated = normalizeParquetError(source);
    assert(isDeltaReadLimitError(translated));
    assert.equal(translated.limitName, Object.hasOwn(deltaParquetReadLimits, limitName) ? limitName : undefined);
    assert.equal(translated.cause, source);
    assert.equal(translated.resource, 'translated');
  }
  const manual = new DeltaReadLimitError('legacy', 3, 2, 'bytes', { cause: error });
  assert.equal(manual.limitName, undefined);
  assert.equal(manual.cause, error);
  const legacy = Object.assign(new Error('page too large'), { icebergCode: 'DATA_SIZE_LIMIT' });
  assert.equal(normalizeParquetError(legacy).cause, legacy);
  assert.equal(isDeltaReadLimitError(normalizeParquetError(legacy)), false);
});
