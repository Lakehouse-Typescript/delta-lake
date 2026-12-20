import assert from 'node:assert/strict';
import { test } from 'node:test';
import { variantScalar } from 'parquet-typescript/internal';
import { prepareDataWriter, writeDataRows } from '../dist/parquet-output.js';
import { readDataRows } from '../dist/parquet.js';
import { VARIANT_NULL } from '../dist/schema.js';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const variantField = field('payload', 'variant');
const scalar = (type, value) => variantScalar.variantScalar(type === 'decimal'
  ? { type, unscaled: 123n, scale: 2 }
  : { type, value });

test('writes Variant inputs and computes shredded scalar bounds', () => {
  const rows = [
    { payload: {
      text: 'alpha', flag: false, small: -5, medium: -500, large: -50_000,
      ratio: -1.5, counter: -2n, date: new Date('2024-01-01T00:00:00Z'),
      bytes: Uint8Array.of(1, 2), local: scalar('timestamp', 1n), missing: null,
    } },
    { payload: {
      text: 'zeta', flag: true, small: 5, medium: 500, large: 50_000,
      ratio: 2.5, counter: 2n, date: new Date('2025-01-01T00:00:00Z'),
      bytes: Uint8Array.of(1, 3), local: scalar('timestamp', 3n), missing: null,
    } },
  ];
  const encoded = writeDataRows(rows, [variantField], 'none', undefined, { variantShredding: true });
  assert.ok(encoded.bytes.byteLength > 0);
  assert.ok(encoded.bounds.get('payload').minimum);
  assert.ok(encoded.bounds.get('payload').maximum);

  const specialValues = [
    scalar('float', 1.5), scalar('date', 12), scalar('decimal', 123n), scalar('time', 123n),
    scalar('uuid', '123e4567-e89b-12d3-a456-426614174000'), scalar('timestamp_ns', 123n),
  ];
  assert.doesNotThrow(() => writeDataRows(specialValues.map((value) => ({ payload: { value } })),
    [variantField], 'none', undefined, { variantShredding: true }));

  const date = new Date('2024-02-03T04:05:06.000Z');
  assert.doesNotThrow(() => writeDataRows([{ payload: date }], [variantField], 'none'));
  date.setTime(Number.NaN);
  assert.throws(() => writeDataRows([{ payload: date }], [variantField], 'none'), { deltaCode: 'INVALID_ARGUMENT' });
});

test('rejects unsafe Variant structures and invalid Parquet writer inputs', () => {
  const cyclic = {};
  cyclic.self = cyclic;
  for (const value of [cyclic, new Map(), () => 1, Symbol('value')]) {
    assert.throws(() => writeDataRows([{ payload: value }], [variantField], 'none'), { deltaCode: 'INVALID_ARGUMENT' });
  }
  const accessor = {};
  Object.defineProperty(accessor, 'hidden', { enumerable: true, get() {return 1;} });
  assert.throws(() => writeDataRows([{ payload: accessor }], [variantField], 'none'), { deltaCode: 'INVALID_ARGUMENT' });

  const fields = [field('id', 'integer', false)];
  assert.throws(() => prepareDataWriter(fields, 'none').encode([[1, 2]], 1), { deltaCode: 'INVALID_ARGUMENT' });
});

test('writes frozen normalized columns without changing their values', () => {
  const ids = Object.freeze([1, 2, 3]);
  const labels = Object.freeze(['alpha', 'beta', 'gamma']);
  const encoded = prepareDataWriter([field('id', 'integer', false), field('label', 'string', false)], 'none')
    .encode([ids, labels], 3);

  assert.ok(encoded.bytes.byteLength > 0);
  assert.deepEqual(ids, [1, 2, 3]);
  assert.deepEqual(labels, ['alpha', 'beta', 'gamma']);
});

test('handles equal, missing, and mixed Variant path statistics', () => {
  const field = variantField;
  const equalValues = writeDataRows([
    { payload: { counter: 4n, local: scalar('timestamp', 7n), ratio: 5, 'bad-key': 1 } },
    { payload: { counter: 4n, local: scalar('timestamp', 7n), ratio: 5, 'bad-key': 2 } },
    { payload: { local: scalar('timestamp', 7n), ratio: 5, 'bad-key': 2 } },
  ], [field], 'none', undefined, { variantShredding: true });
  assert.ok(equalValues.bounds.get('payload').minimum);
  assert.ok(equalValues.bounds.get('payload').maximum);

  const mixedWidths = writeDataRows([
    { payload: { count: 1 } },
    { payload: { count: 300 } },
  ], [field], 'none', undefined, { variantShredding: true });
  assert.deepEqual(mixedWidths.bounds.get('payload'), { nullCount: 0 });
});

test('writes top-level Variant nulls and computes ordinary null-only bounds', () => {
  const variantNulls = writeDataRows([
    { payload: VARIANT_NULL },
    { payload: undefined },
  ], [variantField], 'none');
  assert.equal(variantNulls.bytes.byteLength > 0, true);

  const nullableId = field('id', 'integer');
  const allNulls = writeDataRows([{ id: null }, { id: null }], [nullableId], 'none');
  assert.deepEqual(allNulls.bounds.get('id'), { nullCount: 2 });

  const equalValues = writeDataRows([{ id: 4 }, { id: 4 }], [nullableId], 'none');
  assert.deepEqual(equalValues.bounds.get('id'), { minimum: 4, maximum: 4, nullCount: 0 });

  const empty = writeDataRows([], [nullableId], 'none');
  assert.equal(empty.bounds, undefined);
});

test('reads top-level Variant nulls and writes nested void fields', async () => {
  const variantBytes = writeDataRows([{ payload: null }], [variantField], 'none').bytes;
  const rows = await Array.fromAsync(readDataRows({ read: async () => variantBytes }, {
    path: 'variant-null.parquet', size: variantBytes.length, partitionValues: {},
  }, [variantField], [], 'none'));
  assert.deepEqual(rows, [{ payload: null }]);

  const profile = field('profile', { type: 'struct', fields: [field('missing', 'void'), field('id', 'integer')] });
  assert.ok(writeDataRows([{ profile: { missing: null, id: 3 } }], [profile], 'none').bytes.length > 0);
});

test('omits Parquet values for the void Delta type', () => {
  const encoded = writeDataRows([{ unavailable: null, id: 1 }], [field('unavailable', 'void'), field('id', 'integer')], 'none');
  assert.ok(encoded.bytes.byteLength > 0);
});
