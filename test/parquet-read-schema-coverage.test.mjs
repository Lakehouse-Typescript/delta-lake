import assert from 'node:assert/strict';
import { test } from 'node:test';
import { variantEncode, variantScalar } from 'parquet-typescript/internal';
import { bindReadValue, physicalMatches, resolveField } from '../dist/parquet-read-schema.js';
import { VARIANT_NULL } from '../dist/schema.js';
import { unwrapPreservedVariantValue } from '../dist/variant.js';

const field = (name, type, metadata = {}) => ({ name, type, nullable: true, metadata });
const node = (element, children = []) => ({ element, children, path: [], count: 1 });
const leaf = (name, type, repetition_type = 'OPTIONAL', metadata = {}) => node({ name, type, repetition_type, ...metadata });
const listNode = (element) => node({ name: 'items', logical_type: { type: 'LIST' } }, [
  node({ name: 'list', repetition_type: 'REPEATED' }, [element]),
]);
const mapNode = (key, value) => node({ name: 'items', logical_type: { type: 'MAP' } }, [
  node({ name: 'key_value', repetition_type: 'REPEATED' }, [key, value]),
]);
const variantNode = (children, marker = { logical_type: { type: 'VARIANT' } }) => node({ name: 'variant', ...marker }, children);
const encoded = (input) => variantEncode.encodeVariant(input);
const scalar = (input) => variantScalar.variantScalar(input);

test('resolves Parquet fields by physical name or field ID', () => {
  const physical = leaf('physical-name', 'INT32');
  const byName = field('logical-name', 'integer', { 'delta.columnMapping.physicalName': 'physical-name' });
  assert.equal(resolveField(byName, [physical], 'name'), physical);
  assert.equal(resolveField(byName, [physical], 'none'), undefined);
  const byId = field('logical-name', 'integer', { 'delta.columnMapping.id': 9 });
  const identified = leaf('renamed', 'INT32', 'OPTIONAL', { field_id: 9 });
  assert.equal(resolveField(byId, [identified], 'id'), identified);
  assert.equal(resolveField(byId, [physical], 'id'), undefined);
  assert.throws(() => resolveField(field('missing', 'integer'), [physical], 'name'), { deltaCode: 'INVALID_METADATA' });
  assert.throws(() => resolveField(field('bad-id', 'integer'), [physical], 'id'), { deltaCode: 'INVALID_METADATA' });
});

test('matches supported physical scalars, structs, arrays, and Variant schemas', () => {
  const long = leaf('long', 'INT64');
  assert.equal(physicalMatches('long', long), true);
  assert.equal(physicalMatches('long', leaf('long', 'INT64', 'OPTIONAL', {
    logical_type: { type: 'INTEGER', isSigned: true, bitWidth: 64 }, converted_type: 'INT_64',
  })), true);
  assert.equal(physicalMatches('long', leaf('long', 'INT64', 'OPTIONAL', { logical_type: { type: 'INTEGER', isSigned: false, bitWidth: 64 } })), false);
  assert.equal(physicalMatches('integer', leaf('integer', 'INT32')), true);
  assert.equal(physicalMatches('integer', leaf('integer', 'INT32', 'OPTIONAL', { converted_type: 'INT_32' })), false);
  assert.equal(physicalMatches('string', leaf('text', 'BYTE_ARRAY', 'OPTIONAL', { logical_type: { type: 'STRING' } })), true);
  assert.equal(physicalMatches('string', leaf('text', 'BYTE_ARRAY', 'OPTIONAL', { converted_type: 'UTF8' })), true);
  assert.equal(physicalMatches('binary', leaf('bytes', 'BYTE_ARRAY')), true);
  assert.equal(physicalMatches('binary', leaf('bytes', 'BYTE_ARRAY', 'OPTIONAL', { logical_type: { type: 'STRING' } })), false);
  assert.equal(physicalMatches('double', long), false);
  assert.equal(physicalMatches('integer', undefined), false);

  const recordType = { type: 'struct', fields: [field('id', 'integer'), field('text', 'string')] };
  const record = node({ name: 'record' }, [leaf('id', 'INT32'), leaf('text', 'BYTE_ARRAY', 'OPTIONAL', { converted_type: 'UTF8' })]);
  assert.equal(physicalMatches(recordType, record), true);
  assert.equal(physicalMatches(recordType, node({ name: 'record' }, [leaf('text', 'BYTE_ARRAY'), leaf('id', 'INT32')])), false);
  assert.equal(physicalMatches({ type: 'struct', fields: [field('__proto__', 'string')] },
    node({ name: 'record' }, [leaf('__proto__', 'BYTE_ARRAY')])), false);
  assert.equal(physicalMatches({ type: 'struct', fields: [] }, node({ name: 'record' }, [leaf('extra', 'INT32')])), false);

  const itemType = { type: 'array', elementType: 'integer', containsNull: true };
  assert.equal(physicalMatches(itemType, listNode(leaf('element', 'INT32'))), true);
  assert.equal(physicalMatches(itemType, node({ name: 'items', converted_type: 'LIST' }, [
    node({ name: 'bag', repetition_type: 'REPEATED' }, [leaf('item', 'INT32')]),
  ])), true);
  const tuple = node({ name: 'items', converted_type: 'LIST' }, [
    node({ name: 'array', repetition_type: 'REPEATED' }, [leaf('item', 'INT32')]),
  ]);
  assert.equal(physicalMatches(itemType, tuple), false);
  assert.equal(physicalMatches({ type: 'array', elementType: { type: 'struct', fields: [field('item', 'integer')] }, containsNull: false }, tuple), true);
  assert.equal(physicalMatches(itemType, node({ name: 'items', logical_type: { type: 'LIST' } }, [])), false);
  assert.equal(physicalMatches(itemType, listNode(node({ name: 'list' }, [leaf('a', 'INT32'), leaf('b', 'INT32')]))), false);
  assert.equal(physicalMatches({ type: 'map', keyType: 'integer', valueType: 'string', valueContainsNull: true }, mapNode(leaf('key', 'INT32'), leaf('value', 'BYTE_ARRAY'))), false);

  const variantChildren = [
    leaf('metadata', 'BYTE_ARRAY', 'REQUIRED'),
    leaf('value', 'BYTE_ARRAY', 'OPTIONAL'),
  ];
  assert.equal(physicalMatches('variant', variantNode(variantChildren)), true);
  assert.equal(physicalMatches('variant', variantNode([...variantChildren, leaf('typed_value', 'INT32', 'OPTIONAL')])), true);
  assert.equal(physicalMatches('variant', variantNode(variantChildren, {})), true);
  assert.equal(physicalMatches('variant', variantNode(variantChildren, { converted_type: 'JSON' })), false);
  assert.equal(physicalMatches('variant', variantNode([variantChildren[0]])), false);
  assert.equal(physicalMatches('variant', variantNode([variantChildren[0], variantChildren[1], leaf('typed_value', 'INT32')])), true);
  assert.equal(physicalMatches('variant', variantNode([leaf('metadata', 'BYTE_ARRAY'), variantChildren[1]])), false);
  assert.equal(physicalMatches('variant', variantNode([variantChildren[0], leaf('value', 'BYTE_ARRAY', 'REQUIRED', { converted_type: 'UTF8' })])), false);
  assert.equal(physicalMatches('variant', variantNode([variantChildren[0], variantChildren[1], leaf('typed_value', 'INT32', 'REQUIRED')])), false);
  assert.equal(physicalMatches('variant', variantNode([variantChildren[0], variantChildren[1], leaf('extra', 'INT32', 'OPTIONAL')])), false);
});

test('binds structs, arrays, maps, and physical column mapping', () => {
  assert.equal(bindReadValue('void', undefined, 'none')('ignored'), null);
  assert.equal(bindReadValue('integer', undefined, 'none')(null), null);

  const rowType = { type: 'struct', fields: [
    field('id', 'integer', { 'delta.columnMapping.physicalName': 'col-id' }),
    field('missing', 'string', { 'delta.columnMapping.physicalName': 'col-missing' }),
    field('__proto__', 'string', { 'delta.columnMapping.physicalName': 'col-proto' }),
  ] };
  const rowNode = node({ name: 'row' }, [leaf('col-id', 'INT32'), leaf('col-proto', 'BYTE_ARRAY')]);
  const readRow = bindReadValue(rowType, rowNode, 'name');
  const row = readRow({ 'col-id': 7, 'col-proto': 'safe' });
  assert.deepEqual(row, { id: 7, missing: null, ['__proto__']: 'safe' });
  assert.equal(Object.getPrototypeOf(row), Object.prototype);

  const arrayType = { type: 'array', elementType: 'integer', containsNull: true };
  const readArray = bindReadValue(arrayType, listNode(leaf('element', 'INT32')), 'none');
  assert.deepEqual(readArray([1, null, 3]), [1, null, 3]);
  assert.equal(readArray(null), null);
  assert.throws(() => readArray('not-an-array'), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => bindReadValue(arrayType, leaf('wrong', 'INT32'), 'none'), { deltaCode: 'INVALID_ARGUMENT' });

  const mapType = { type: 'map', keyType: 'integer', valueType: 'string', valueContainsNull: true };
  const readMap = bindReadValue(mapType, mapNode(leaf('key', 'INT32', 'REQUIRED'), leaf('value', 'BYTE_ARRAY')), 'none');
  assert.deepEqual(readMap({ key_value: [{ key: 1, value: 'one' }, { key: 2, value: null }] }), new Map([[1, 'one'], [2, null]]));
  assert.equal(readMap(null), null);
  assert.throws(() => readMap({ key_value: {} }), { deltaCode: 'INVALID_ARGUMENT' });
  const incompleteMap = bindReadValue(mapType, mapNode(leaf('key', 'INT32', 'REQUIRED'), undefined), 'none');
  assert.throws(() => incompleteMap({ key_value: [] }), /Invalid Parquet map entries/);
  assert.throws(() => bindReadValue(mapType, undefined, 'none')({}), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => bindReadValue(mapType, leaf('bad', 'INT32'), 'none'), { deltaCode: 'INVALID_ARGUMENT' });
});

test('converts dates, decimals, timestamps, and ordinary scalar values', () => {
  const date = bindReadValue('date', leaf('day', 'INT32', 'OPTIONAL', { logical_type: { type: 'DATE' } }), 'name');
  assert.equal(date(0), '1970-01-01');
  assert.equal(date(1n), '1970-01-02');
  assert.equal(date('2024-01-01'), '2024-01-01');
  assert.equal(bindReadValue('date', leaf('day', 'INT32', 'OPTIONAL', { converted_type: 'DATE' }), 'name')(2), '1970-01-03');
  assert.throws(() => date(3_000_000_000), { deltaCode: 'INVALID_ARGUMENT' });

  const decimalNode = leaf('amount', 'BYTE_ARRAY', 'OPTIONAL', { logical_type: { type: 'DECIMAL', precision: 5, scale: 1 } });
  assert.equal(bindReadValue('decimal(6,2)', decimalNode, 'name')(123), '12.30');
  assert.equal(bindReadValue('decimal(6,2)', leaf('amount', 'INT64', 'OPTIONAL', { precision: 6, scale: 2 }), 'name')(123n), '1.23');
  assert.equal(bindReadValue('decimal(6,2)', leaf('amount', 'INT64', 'OPTIONAL', { logical_type: { type: 'DECIMAL', precision: 6, scale: 2 } }), 'name')(123n), '1.23');
  assert.throws(() => bindReadValue('decimal(4,2)', decimalNode, 'name'), { deltaCode: 'CORRUPT_DATA' });
  const badScale = bindReadValue('decimal(6,2)', leaf('amount', 'INT64', 'OPTIONAL', { scale: 3 }), 'name');
  assert.throws(() => badScale(100), { deltaCode: 'CORRUPT_DATA' });
  assert.throws(() => bindReadValue('decimal(3,0)', undefined, 'name')(1000), { deltaCode: 'CORRUPT_DATA' });
  assert.throws(() => bindReadValue('decimal(6,2)', undefined, 'name')('not-a-decimal'), { deltaCode: 'CORRUPT_DATA' });

  const millis = leaf('ts', 'INT64', 'OPTIONAL', { logical_type: { type: 'TIMESTAMP', unit: 'MILLIS', isAdjustedToUTC: true } });
  const micros = leaf('ts', 'INT64', 'OPTIONAL', { logical_type: { type: 'TIMESTAMP', unit: 'MICROS', isAdjustedToUTC: true } });
  const nanos = leaf('ts', 'INT96');
  assert.equal(bindReadValue('timestamp', millis, 'name')(1), 1000n);
  assert.equal(bindReadValue('timestamp', micros, 'name')(2), 2n);
  assert.equal(bindReadValue('timestamp', nanos, 'name')(1001n), 1n);
  assert.equal(bindReadValue('timestamp', leaf('ts', 'INT64', 'OPTIONAL', { converted_type: 'TIMESTAMP_MILLIS' }), 'name')(3), 3000n);
  assert.equal(bindReadValue('timestamp', leaf('ts', 'INT64', 'OPTIONAL', { converted_type: 'TIMESTAMP_MICROS' }), 'name')(3), 3n);
  assert.equal(bindReadValue('timestamp_ntz', leaf('day', 'INT32', 'OPTIONAL', { logical_type: { type: 'DATE' } }), 'name')(1), 86_400_000_000n);
  assert.equal(bindReadValue('timestamp_ntz', undefined, 'name')('1970-01-01T00:00:00.000001'), 1n);
  assert.equal(bindReadValue('timestamp', undefined, 'name')('1970-01-01T00:00:00Z'), 0n);
  assert.throws(() => bindReadValue('timestamp', millis, 'name')('bad'), { deltaCode: 'CORRUPT_DATA' });

  assert.equal(bindReadValue('long', longNode(), 'name')(3), 3n);
  assert.equal(bindReadValue('long', longNode(), 'name')(3n), 3n);
  assert.equal(bindReadValue('long', longNode(), 'none')(4n), 4n);
  assert.equal(bindReadValue('string', undefined, 'name')('text'), 'text');
  assert.equal(bindReadValue('boolean', undefined, 'name')(true), true);
  assert.equal(bindReadValue('integer', undefined, 'name')(5), 5);
  assert.throws(() => bindReadValue('integer', undefined, 'name')('5'), { deltaCode: 'INVALID_ARGUMENT' });
});

function longNode() {
  return leaf('long', 'INT64', 'OPTIONAL', { logical_type: { type: 'INTEGER', isSigned: true, bitWidth: 64 } });
}

test('decodes Variant payloads and normalizes special scalar values', () => {
  const readVariant = bindReadValue('variant', undefined, 'none');
  assert.equal(readVariant(null), null);
  assert.throws(() => readVariant({ metadata: Uint8Array.of(1), value: 'not bytes' }), /Invalid Parquet Variant value bytes/);
  assert.equal(unwrapPreservedVariantValue(readVariant(encoded(null))), VARIANT_NULL);
  assert.deepEqual(unwrapPreservedVariantValue(readVariant(encoded({ items: [1, true], label: 'ok' }))), { items: [1, true], label: 'ok' });
  assert.equal(unwrapPreservedVariantValue(readVariant(encoded(scalar({ type: 'float', value: 1.5 })))), 1.5);
  const uuid = scalar({ type: 'uuid', value: '123e4567-e89b-12d3-a456-426614174000' });
  const time = scalar({ type: 'time', value: 123n });
  assert.equal(unwrapPreservedVariantValue(readVariant(encoded(uuid))), '123e4567-e89b-12d3-a456-426614174000');
  assert.equal(unwrapPreservedVariantValue(readVariant(encoded(time))), 123n);
  for (const type of ['date', 'decimal', 'timestamp', 'timestamptz', 'timestamp_ns', 'timestamptz_ns']) {
    let value;
    if (type === 'decimal') {value = scalar({ type, unscaled: 123n, scale: 2 });}
    else if (type === 'date') {value = scalar({ type, value: 12 });}
    else {value = scalar({ type, value: 123n });}
    const result = unwrapPreservedVariantValue(readVariant(encoded(value)));
    assert.equal(result.type, type);
  }
  assert.throws(() => readVariant(5), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => readVariant({ metadata: Uint8Array.of(1) }), { deltaCode: 'INVALID_ARGUMENT' });
  assert.deepEqual(readVariant({ metadata: [1], value: [2] }), { metadata: [1], value: [2] });

  const validNode = variantNode([leaf('metadata', 'BYTE_ARRAY', 'REQUIRED'), leaf('value', 'BYTE_ARRAY', 'REQUIRED')]);
  assert.deepEqual(unwrapPreservedVariantValue(bindReadValue('variant', validNode, 'none')(encoded({ ok: true }))), { ok: true });
  assert.throws(() => bindReadValue('variant', leaf('variant', 'BYTE_ARRAY'), 'none'), { deltaCode: 'UNSUPPORTED_FEATURE' });
});

test('UUID-annotated Iceberg fields read as independent 16-byte Delta binary values', () => {
  const uuid = leaf('id', 'FIXED_LEN_BYTE_ARRAY', 'OPTIONAL', { type_length: 16, logical_type: { type: 'UUID' } });
  const text = '00112233-4455-6677-8899-aabbccddeeff';
  const expected = Uint8Array.from({ length: 16 }, (_, index) => index * 17);
  for (const mode of ['none', 'name', 'id']) {
    const read = bindReadValue('binary', uuid, mode);
    assert.equal(read(null), null);
    assert.deepEqual(read(text), expected);
    assert.deepEqual(read(text.toUpperCase()), expected);
    const repeated = read(expected);
    repeated.fill(0);
    assert.deepEqual(read(text), expected);
    const list = bindReadValue({ type: 'array', elementType: 'binary', containsNull: true }, listNode(uuid), mode);
    assert.deepEqual(list([text, null, text]), [expected, null, expected]);
    for (const bad of [text.slice(1), 'x' + text.slice(1), new Uint8Array(15)]) {
      assert.throws(() => read(bad), { deltaCode: 'CORRUPT_DATA' });
    }
  }
  const malformed = leaf('id', 'FIXED_LEN_BYTE_ARRAY', 'OPTIONAL', { type_length: 12, logical_type: { type: 'UUID' } });
  assert.throws(() => bindReadValue('binary', malformed, 'none'), { deltaCode: 'CORRUPT_DATA' });
  const raw = bindReadValue('binary', leaf('id', 'BYTE_ARRAY'), 'none');
  assert.throws(() => raw(text), { deltaCode: 'INVALID_ARGUMENT' });
  assert.deepEqual(raw(new Uint8Array([255])), new Uint8Array([255]));
});
