import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  UnsupportedDeltaFeatureError, actionKey, asRecord, canWiden, changeDataEnabled, checkReader,
  checkWriter, columnMapping, columnMappingMaxId, deletionVectorsEnabled, fieldId, inCommitTimestampsEnabled,
  json, parseJson, physicalName, protocolWithFeatures, readSchema, versionName, versionNumber,
} from '../dist/protocol.js';
import {
  containsType, decimalString, decimalType, decimalUnscaled, isRecord, maxLong, minLong,
  normalizeField, normalizeRow, normalizeValue, own, parsePartition, rowNormalizer, serializePartition,
  setRowValue, timestampParsers, validateSchema,
} from '../dist/schema.js';
import { s } from '../dist/schema-builder.js';

const field = (name, type, nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const struct = (...fields) => ({ type: 'struct', fields });
const metadata = (schema, configuration = {}, partitionColumns = [], provider = 'parquet') => ({
  id: 'table-id',
  format: { provider, options: {} },
  schemaString: JSON.stringify(schema),
  partitionColumns,
  configuration,
});

test('round-trips integer JSON and versions without losing precision', () => {
  assert.deepEqual(parseJson('{"small":12,"name":"table"}'), { small: 12, name: 'table' });
  assert.deepEqual(parseJson('{"large":9007199254740993,"negative":-9007199254740994}'), {
    large: 9007199254740993n, negative: -9007199254740994n,
  });
  assert.equal(json({ version: 9007199254740993n }), '{"version":9007199254740993}');
  assert.equal(versionNumber(12), 12n);
  assert.equal(versionNumber(12n), 12n);
  assert.equal(versionName(12n), '00000000000000000012');
  assert.equal(versionNumber(maxLong), maxLong);
  for (const value of [1.5, Number.MAX_SAFE_INTEGER + 1, -1, maxLong + 1n]) {
    assert.throws(() => versionNumber(value), {
      name: 'DeltaError', deltaCode: 'VERSION_ERROR',
    });
  }
  assert.throws(() => versionName(-1n), {
    name: 'DeltaError', deltaCode: 'VERSION_ERROR',
  });
  assert.equal(actionKey({ path: 'file.parquet' }), '["file.parquet",null]');
  assert.equal(actionKey({ path: 'file.parquet', deletionVector: {
    storageType: 'p', pathOrInlineDv: 'inline', offset: 3, sizeInBytes: 4, cardinality: 5,
  } }), '["file.parquet",["p","inline",3]]');
});

test('checks and upgrades protocol feature lists', () => {
  const upgraded = protocolWithFeatures({ minReaderVersion: 2, minWriterVersion: 5 }, ['deletionVectors'], ['rowTracking']);
  assert.equal(upgraded.minReaderVersion, 3);
  assert.equal(upgraded.minWriterVersion, 7);
  assert.ok(upgraded.readerFeatures.includes('columnMapping'));
  assert.ok(upgraded.readerFeatures.includes('deletionVectors'));
  assert.ok(upgraded.writerFeatures.includes('rowTracking'));
  assert.ok(upgraded.writerFeatures.includes('deletionVectors'));
  assert.doesNotThrow(() => checkReader(upgraded));
  assert.doesNotThrow(() => checkReader({ minReaderVersion: 2, minWriterVersion: 5 }));

  for (const protocol of [
    { minReaderVersion: 4, minWriterVersion: 1 },
    { minReaderVersion: 1, minWriterVersion: 0 },
    { minReaderVersion: 1, minWriterVersion: 1.2 },
    { minReaderVersion: 3, minWriterVersion: 7 },
    { minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['future'], writerFeatures: ['future'] },
    { minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['deletionVectors'], writerFeatures: [] },
    { minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['columnMapping'], writerFeatures: [1] },
  ]) {assert.throws(() => checkReader(protocol));}
  assert.throws(() => protocolWithFeatures({ minReaderVersion: 1, minWriterVersion: 8 }), UnsupportedDeltaFeatureError);
});

test('validates mapped names and IDs and reads table schemas', () => {
  const nested = struct(
    field('id', 'integer', false, { 'delta.columnMapping.id': 1, 'delta.columnMapping.physicalName': 'col-1' }),
    field('nested', struct(field('value', 'string', true, {
      'delta.columnMapping.id': 4, 'delta.columnMapping.physicalName': 'col-4',
    })), true, { 'delta.columnMapping.id': 2, 'delta.columnMapping.physicalName': 'col-2' }),
  );
  const mapProtocol = { minReaderVersion: 2, minWriterVersion: 5 };
  const mapMetadata = metadata(nested, { 'delta.columnMapping.mode': 'name', 'delta.columnMapping.maxColumnId': '3' });
  assert.equal(columnMapping(mapProtocol, mapMetadata), 'name');
  assert.equal(columnMapping({ minReaderVersion: 1, minWriterVersion: 1 }, mapMetadata), 'none');
  assert.equal(physicalName(nested.fields[0], 'none'), 'id');
  assert.equal(physicalName(nested.fields[0], 'name'), 'col-1');
  assert.equal(fieldId(nested.fields[0]), 1);
  assert.equal(columnMappingMaxId(mapMetadata, nested), 4);
  assert.throws(() => columnMapping(mapProtocol, metadata(nested, { 'delta.columnMapping.mode': 'other' })), UnsupportedDeltaFeatureError);
  assert.throws(() => physicalName(field('id', 'integer'), 'id'), /Missing physical column name/);
  assert.throws(() => fieldId(field('id', 'integer', true, { 'delta.columnMapping.id': 0 })), /Invalid Delta column ID/);
  assert.throws(() => columnMappingMaxId(metadata(nested, { 'delta.columnMapping.maxColumnId': '-1' }), nested), /Invalid Delta maximum column ID/);

  assert.deepEqual(readSchema({ minReaderVersion: 1 }, metadata(nested)), nested);
  assert.throws(() => readSchema({ minReaderVersion: 1 }, metadata(nested, {}, [], 'csv')), UnsupportedDeltaFeatureError);
  assert.throws(() => readSchema({ minReaderVersion: 1 }, metadata(nested, {}, ['id', 'id'])), /Invalid Delta partition columns/);
  assert.throws(() => readSchema({ minReaderVersion: 1 }, metadata(nested, {}, ['missing'])), /Invalid Delta partition columns/);
  const timestampSchema = struct(field('local', 'timestamp_ntz'));
  assert.throws(() => readSchema({ minReaderVersion: 1 }, metadata(timestampSchema)), /timestampNtz/);
  assert.deepEqual(readSchema({ minReaderVersion: 3, readerFeatures: ['timestampNtz'] }, metadata(timestampSchema)), timestampSchema);
  assert.throws(() => readSchema({ minReaderVersion: 1 }, metadata(struct(field('id', 'integer')), {}, ['id', 'id'])), /Invalid Delta partition columns/);
});

test('checks widening, writer support, table features, and checkpoint maps', () => {
  assert.equal(canWiden('integer', 'long', false), true);
  assert.equal(canWiden('float', 'double', false), true);
  assert.equal(canWiden('date', 'timestamp_ntz', false), true);
  assert.equal(canWiden('byte', 'decimal(3,0)', true), true);
  assert.equal(canWiden('byte', 'decimal(3,0)', false), false);
  assert.equal(canWiden('decimal(4,2)', 'decimal(5,3)', false), true);
  assert.equal(canWiden('string', 'integer', false), false);
  assert.equal(changeDataEnabled({ minReaderVersion: 1, minWriterVersion: 4 }, { configuration: { 'delta.enableChangeDataFeed': 'true' } }), true);
  assert.equal(inCommitTimestampsEnabled({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['inCommitTimestamp'] }, {
    configuration: { 'delta.enableInCommitTimestamps': 'true' },
  }), true);
  assert.equal(deletionVectorsEnabled({ minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['deletionVectors'], writerFeatures: ['deletionVectors'] }, {
    configuration: { 'delta.enableDeletionVectors': 'true' },
  }), true);
  assert.equal(asRecord(new Map([['key', 1]])).key, 1);
  assert.equal(asRecord([{ key: 'key', value: 2 }]).key, 2);
  assert.throws(() => asRecord([{ key: 2, value: 2 }]), /Invalid Delta map entry/);
  assert.throws(() => asRecord(null), /Invalid Delta action object/);

  const simpleSchema = struct(field('id', 'integer'));
  const baseMetadata = metadata(simpleSchema);
  assert.equal(checkWriter({ minReaderVersion: 1, minWriterVersion: 1 }, baseMetadata, simpleSchema, false), undefined);
  assert.throws(() => checkWriter({ minReaderVersion: 1, minWriterVersion: 8 }, baseMetadata, simpleSchema, false), UnsupportedDeltaFeatureError);
  assert.throws(() => checkWriter({ minReaderVersion: 1, minWriterVersion: 7 }, baseMetadata, simpleSchema, false), /writer features require writer version 7/);
  assert.equal(checkWriter({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: [] }, baseMetadata, simpleSchema, false), undefined);
  assert.throws(() => checkWriter({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['future'] }, baseMetadata, simpleSchema, false), UnsupportedDeltaFeatureError);
  assert.throws(() => checkWriter({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking'] }, baseMetadata, simpleSchema, false), /requires the domainMetadata/);
  assert.throws(() => checkWriter({ minReaderVersion: 1, minWriterVersion: 2 }, {
    ...baseMetadata, configuration: { 'delta.appendOnly': 'true' },
  }, simpleSchema, true), /append-only/);
  assert.throws(() => checkWriter({ minReaderVersion: 1, minWriterVersion: 1 }, baseMetadata, struct(), false), /empty Delta schema/);

  assert.throws(() => checkWriter({
    minReaderVersion: 3, minWriterVersion: 7, readerFeatures: [],
    writerFeatures: ['clustering', 'domainMetadata'],
  }, { ...baseMetadata, partitionColumns: ['id'] }, simpleSchema, false), /cannot be combined with partition columns/);
  assert.throws(() => asRecord(new Map([[1, 'value']])), /Invalid Delta map key/);
  assert.throws(() => readSchema({
    minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['typeWidening'], writerFeatures: ['typeWidening'],
  }, metadata(struct(field('id', 'integer', true, { 'delta.typeChanges': [{}] })))), /Unsupported Delta type change/);
  assert.throws(() => s.decimal(0, -1), /Invalid Delta decimal precision or scale/);
});

test('normalizes nested and primitive values and validates boundary cases', () => {
  assert.equal(isRecord({}), true);
  assert.equal(isRecord(Object.create(null)), true);
  assert.equal(isRecord([]), false);
  assert.equal(isRecord(null), false);
  assert.equal(own({ id: 1 }, 'id'), 1);
  assert.equal(own({ id: 1 }, 'missing'), undefined);
  assert.equal(own([], 'length'), undefined);

  assert.equal(decimalType('decimal(8,2)').scale, 2);
  assert.equal(decimalType('decimal(8)'), undefined);
  assert.throws(() => decimalType('decimal(39,0)'), /Invalid Delta type/);
  assert.equal(decimalUnscaled('-12.30', 4, 2), -1230n);
  assert.equal(decimalString(-1n, 2), '-0.01');
  assert.equal(decimalString(123n, 0), '123');
  assert.throws(() => decimalUnscaled(1, 4, 2), /Expected a decimal string/);
  assert.throws(() => decimalUnscaled('1.234', 4, 2), /Invalid Delta decimal/);
  assert.throws(() => decimalUnscaled('1000', 3, 0), /exceeds its precision/);

  const arrayType = { type: 'array', elementType: 'integer', containsNull: true };
  const mapType = { type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: true };
  assert.deepEqual(normalizeValue([1, null], arrayType, false), [1, null]);
  assert.deepEqual(normalizeValue({ one: 1, two: null }, mapType, false), new Map([['one', 1], ['two', null]]));
  assert.deepEqual(normalizeValue(new Map([['one', 1]]), mapType, false), new Map([['one', 1]]));
  assert.deepEqual(normalizeValue([['one', 1]], mapType, false), new Map([['one', 1]]));
  assert.throws(() => normalizeValue('bad', arrayType, false), /Expected a Delta array/);
  assert.throws(() => normalizeValue(null, 'integer', false), /non-nullable/);
  assert.throws(() => normalizeValue({}, { type: 'map', keyType: 'integer', valueType: 'string', valueContainsNull: true }, false), /Expected a Delta map/);
  assert.throws(() => normalizeValue([[1]], mapType, false), /Invalid Delta map entry/);
  assert.throws(() => normalizeValue([[null, 1]], mapType, false), /non-nullable/);
  assert.equal(normalizeValue(1.25, 'float', false), Math.fround(1.25));
  assert.equal(normalizeValue('2024-02-29', 'date', false), '2024-02-29');
  assert.equal(normalizeValue(new Date('2024-02-29T12:00:00Z'), 'date', false), '2024-02-29');
  assert.throws(() => normalizeValue('2023-02-29', 'date', false), /calendar date/);
  assert.equal(normalizeValue(new Date(0), 'timestamp', false), 0n);
  assert.equal(normalizeValue('1970-01-01T00:00:00.123456Z', 'timestamp', false), 123456n);
  assert.equal(normalizeValue('1970-01-01 00:00:00.123456', 'timestamp_ntz', false), 123456n);
  for (const type of ['timestamp', 'timestamp_ntz']) {
    assert.equal(normalizeValue(123456n, type, false), 123456n);
    assert.throws(() => normalizeValue(Date.now(), type, false), { deltaCode: 'INVALID_ARGUMENT' });
  }
  assert.throws(() => normalizeValue('1970-01-01T00:00:00Z', 'timestamp_ntz', false), /Invalid Delta timestamp/);
  assert.throws(() => normalizeValue(new Date(0), 'timestamp_ntz', false), /Expected a bigint or a safe integer/);
  assert.throws(() => normalizeValue(Number.MAX_SAFE_INTEGER + 1, 'long', false), /safe integer/);
  assert.equal(normalizeValue(minLong, 'long', false), minLong);
  assert.equal(normalizeValue(maxLong, 'long', false), maxLong);
  assert.throws(() => normalizeValue(maxLong + 1n, 'long', false), /signed 64-bit range/);

  assert.equal(timestampParsers.timestampFromMilliseconds(2n), 2000n);
  assert.equal(timestampParsers.timestampFromMicroseconds(2n), 2n);
  assert.equal(timestampParsers.timestampFromNanoseconds(-1001n), -2n);
  assert.equal(timestampParsers.dateFromDays(1), '1970-01-02');
  assert.equal(containsType({ type: 'array', elementType: 'timestamp_ntz', containsNull: true }, 'timestamp_ntz'), true);
  assert.equal(containsType({ type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: false }, 'long'), false);
});

test('normalizes rows and partition values while rejecting malformed schemas', () => {
  const schema = struct(field('__proto__', 'string'), field('amount', 'integer'), field('time', 'timestamp'));
  validateSchema(schema);
  assert.throws(() => validateSchema([]), /must be a struct/);
  assert.throws(() => validateSchema(struct(field('id', 'integer'), field('ID', 'long'))), /Duplicate Delta column/);
  assert.throws(() => validateSchema(struct(field('bad', { type: 'array', elementType: 'integer' }))), /Unsupported or invalid Delta type/);
  assert.throws(() => validateSchema(struct(field('bad', { type: 'map', keyType: 'string', valueType: 'integer' }))), /Unsupported or invalid Delta type/);
  assert.throws(() => normalizeRow({ amount: 1, extra: true }, schema), /Unknown Delta column/);
  const normalized = normalizeRow({ ['__proto__']: 'safe', amount: 2, time: 0n }, schema);
  assert.equal(Object.hasOwn(normalized, '__proto__'), true);
  assert.deepEqual(normalizeField({ value: 4 }, field('value', 'long'), true), 4);
  assert.throws(() => normalizeField({ value: 'bad' }, field('value', 'integer')), /Column value/);
  assert.deepEqual(rowNormalizer(struct(field('id', 'integer')))({ id: 3 }), { id: 3 });
  const row = {};
  setRowValue(row, '__proto__', 'safe');
  assert.equal(Object.hasOwn(row, '__proto__'), true);

  assert.equal(parsePartition('', field('id', 'integer')), null);
  assert.equal(parsePartition(null, field('id', 'integer')), null);
  assert.equal(parsePartition('12', field('id', 'integer')), 12);
  assert.equal(parsePartition('-9223372036854775808', field('id', 'long')), minLong);
  assert.equal(parsePartition('true', field('active', 'boolean')), true);
  assert.equal(parsePartition('false', field('active', 'boolean')), false);
  assert.deepEqual(parsePartition('abc', field('bytes', 'binary')), Uint8Array.of(97, 98, 99));
  assert.throws(() => parsePartition('maybe', field('active', 'boolean')), /Invalid value/);
  assert.throws(() => parsePartition('bad', field('complex', { type: 'array', elementType: 'integer', containsNull: true })), /Invalid value/);
  assert.equal(serializePartition(0n, field('time', 'timestamp')), '1970-01-01T00:00:00.000000Z');
  assert.equal(serializePartition(0n, field('local', 'timestamp_ntz')), '1970-01-01 00:00:00.000000');
  assert.equal(serializePartition(Uint8Array.of(65, 66), field('binary', 'binary')), 'AB');
  assert.equal(serializePartition(new Uint8Array(), field('binary', 'binary')), null);
  assert.equal(parsePartition('', field('binary', 'binary')), null);
  assert.throws(() => serializePartition('', field('text', 'string')), /cannot distinguish an empty partition/);
});
