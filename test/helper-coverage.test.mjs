import assert from 'node:assert/strict';
import { test } from 'node:test';
import { columnPath, editColumn, planSourceSchema, widenColumnType } from '../dist/schema-evolution.js';
import { applyProperties, parseBooleanProperty } from '../dist/properties.js';
import { compressParquet, parquetPageVersion, parquetWriteCodec, parquetWriteOptions } from '../dist/parquet-write-options.js';
import { dayMillis, hourMillis, retentionMillis } from '../dist/retention.js';
import { projectRows } from '../dist/row-projection.js';
import {
  assignMapping, captureColumnarInput, checkChangeColumns, checkFieldNames,
  partitionValuesFor, preserveRowTracking, rowTrackingSymbol,
} from '../dist/writer.js';

const field = (name, type, nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const struct = (...fields) => ({ type: 'struct', fields });

test('plans source schema additions and case-insensitive nested patches', () => {
  const target = struct(
    field('id', 'integer', false),
    field('profile', struct(field('name', 'string'))),
    field('items', { type: 'array', elementType: 'integer', containsNull: true }),
  );
  const source = struct(
    field('ID', 'integer', false),
    field('profile', struct(field('NAME', 'string'), field('age', 'integer'))),
    field('items', { type: 'array', elementType: 'integer', containsNull: true }),
    field('tag', 'string'),
  );
  const plan = planSourceSchema(target, source, { minReaderVersion: 1, minWriterVersion: 1 }, { configuration: {} });
  assert.equal(plan.schema.fields[0].name, 'id');
  assert.equal(plan.schema.fields[1].type.fields[1].name, 'age');
  assert.equal(plan.schema.fields[1].type.fields[1].nullable, true);
  assert.equal(plan.schema.fields[3].name, 'tag');
  assert.equal(plan.sourceColumns.get('ID'), 'id');
  assert.deepEqual(plan.normalize({ ID: 4, profile: { NAME: 'Ada', age: 36 }, items: [1, null], tag: 'new' }), {
    ID: 4, profile: { NAME: 'Ada', age: 36 }, items: [1, null], tag: 'new',
  });
  assert.deepEqual(plan.project({ ID: 4, profile: { NAME: 'Ada', age: 36 }, items: [1, null], tag: 'new' }), {
    id: 4, profile: { name: 'Ada', age: 36 }, items: [1, null], tag: 'new',
  });
  assert.deepEqual(plan.merge({ id: 4, profile: { name: 'Ada', age: 36 }, tag: 'old' }, {
    id: 4, profile: { age: 37 },
  }), { profile: { name: 'Ada', age: 37 } });
  assert.throws(() => plan.normalize({ ID: 4, extra: true }), /Unknown Delta column/);
  assert.throws(() => planSourceSchema(target, struct(field('new', 'integer', true, { CURRENT_DEFAULT: '1' })), {
    minReaderVersion: 1, minWriterVersion: 1,
  }, { configuration: {} }), /cannot introduce write expressions/);
  assert.throws(() => planSourceSchema(target, struct(field('id', 'long')), {
    minReaderVersion: 1, minWriterVersion: 1,
  }, { configuration: {} }), /Incompatible source schema/);
});

test('assigns fresh column mapping metadata to evolved nested fields', () => {
  const target = struct(field('id', 'integer', false, {
    'delta.columnMapping.id': 1,
    'delta.columnMapping.physicalName': 'physical-id',
  }));
  const source = struct(
    field('id', 'integer'),
    field('details', struct(field('label', 'string')), true, {
      'delta.columnMapping.id': 50,
      'delta.columnMapping.physicalName': 'source-name',
    }),
  );
  const plan = planSourceSchema(target, source, { minReaderVersion: 2, minWriterVersion: 5 }, {
    configuration: { 'delta.columnMapping.mode': 'name', 'delta.columnMapping.maxColumnId': '1' },
  });
  const added = plan.schema.fields[1];
  assert.equal(added.metadata['delta.columnMapping.id'], 2);
  assert.match(added.metadata['delta.columnMapping.physicalName'], /^col-/);
  assert.equal(added.type.fields[0].metadata['delta.columnMapping.id'], 3);
  assert.equal(plan.configuration['delta.columnMapping.maxColumnId'], '3');
});

test('evolves void, array, and map types while keeping map keys stable', () => {
  const target = struct(
    field('payload', 'void'),
    field('attributes', { type: 'map', keyType: 'string', valueType: 'void', valueContainsNull: true }),
    field('unchanged', 'decimal(8, 2)'),
  );
  const source = struct(
    field('payload', { type: 'array', elementType: struct(field('value', 'integer', true, {
      'delta.columnMapping.id': 99,
      'delta.typeChanges': [{ fromType: 'byte', toType: 'integer' }],
    })), containsNull: true }),
    field('attributes', { type: 'map', keyType: 'string', valueType: struct(field('label', 'string')), valueContainsNull: true }),
    field('unchanged', 'decimal(8,2)'),
  );
  const plan = planSourceSchema(target, source, { minReaderVersion: 1, minWriterVersion: 1 }, { configuration: {} });
  assert.equal(plan.schema.fields[0].type.type, 'array');
  assert.equal(plan.schema.fields[0].type.elementType.fields[0].metadata['delta.columnMapping.id'], undefined);
  assert.equal(plan.schema.fields[0].type.elementType.fields[0].metadata['delta.typeChanges'], undefined);
  const projected = plan.project({
    payload: [{ value: 3 }],
    attributes: new Map([['color', { label: 'blue' }]]),
    unchanged: '1.25',
  });
  assert.deepEqual(projected.payload, [{ value: 3 }]);
  assert.deepEqual(projected.attributes, new Map([['color', { label: 'blue' }]]));
  assert.equal(projected.unchanged, '1.25');

  assert.throws(() => planSourceSchema(
    struct(field('items', { type: 'map', keyType: 'void', valueType: 'integer', valueContainsNull: false })),
    struct(field('items', { type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: false })),
    { minReaderVersion: 1, minWriterVersion: 1 },
    { configuration: {} },
  ), /cannot change map keys/);
});

test('edits column paths and records valid widening changes', () => {
  const schema = struct(
    field('user', struct(field('name', 'string'), field('age', 'integer'))),
    field('values', { type: 'array', elementType: 'integer', containsNull: false }),
    field('rows', { type: 'array', elementType: struct(field('value', 'integer')), containsNull: false }),
    field('only', struct(field('child', 'boolean'))),
  );
  assert.deepEqual(columnPath('name'), ['name']);
  assert.deepEqual(columnPath(['user', 'age']), ['user', 'age']);
  assert.throws(() => columnPath(''), /one or more names/);
  assert.throws(() => columnPath([]), /one or more names/);
  assert.throws(() => columnPath(['user', null]), /one or more names/);

  const renamed = editColumn(schema, ['user', 'age'], (item) => ({ ...item, type: 'long' }));
  assert.equal(renamed.fields[0].type.fields[1].type, 'long');
  const dropped = editColumn(schema, ['user', 'name'], () => undefined);
  assert.deepEqual(dropped.fields[0].type.fields.map(({ name }) => name), ['age']);
  const arrayEdit = editColumn(schema, ['rows', 'element', 'value'], (item) => ({ ...item, type: 'long' }));
  assert.equal(arrayEdit.fields[2].type.elementType.fields[0].type, 'long');
  assert.throws(() => editColumn(schema, ['only', 'child'], () => undefined), /Cannot drop the last field/);
  assert.throws(() => editColumn(schema, ['missing'], (item) => item), /Unknown Delta column/);

  const widened = widenColumnType(schema, ['values', 'element'], 'long', true);
  assert.equal(widened.fields[1].type.elementType, 'long');
  assert.deepEqual(widened.fields[1].metadata['delta.typeChanges'], [{
    fromType: 'integer', toType: 'long', fieldPath: 'element',
  }]);
  const nestedArray = widenColumnType(schema, ['rows', 'element', 'value'], 'long', true);
  assert.equal(nestedArray.fields[2].type.elementType.fields[0].type, 'long');
  const mapSchema = struct(field('attributes', { type: 'map', keyType: 'integer', valueType: 'integer', valueContainsNull: false }));
  assert.equal(widenColumnType(mapSchema, ['attributes', 'key'], 'long', true).fields[0].type.keyType, 'long');
  assert.equal(widenColumnType(mapSchema, ['attributes', 'value'], 'long', true).fields[0].type.valueType, 'long');
  const voidSchema = struct(field('missing', 'void'));
  assert.equal(widenColumnType(voidSchema, ['missing'], 'long', false).fields[0].type, 'long');
  const invalidHistory = struct(field('id', 'integer', true, { 'delta.typeChanges': 'bad' }));
  assert.throws(() => widenColumnType(invalidHistory, ['id'], 'long', true), /Invalid Delta type change metadata/);
  assert.deepEqual(widenColumnType(schema, ['user', 'age'], 'integer', false), schema);
  assert.throws(() => widenColumnType(schema, ['user', 'age'], 'long', false), /Cannot widen Delta column/);
  assert.throws(() => widenColumnType(schema, ['user'], 'long', true), /complex Delta type/);
  assert.throws(() => widenColumnType(schema, ['missing'], 'long', true), /Unknown Delta column/);
  assert.throws(() => widenColumnType(schema, ['user', 'age'], 'not-a-type', true), /Unsupported or invalid Delta type/);
});

test('validates property changes and retention intervals', () => {
  const protocol = {
    minReaderVersion: 3,
    minWriterVersion: 7,
    readerFeatures: ['v2Checkpoint'],
    writerFeatures: ['appendOnly', 'v2Checkpoint'],
  };
  const updated = applyProperties({ custom: 'keep', 'delta.appendOnly': 'false' }, protocol, {
    custom: 'replace',
    'delta.appendOnly': 'true',
    'delta.enableChangeDataFeed': 'true',
    'delta.deletedFileRetentionDuration': 'interval 2 weeks 3 hours',
    'delta.checkpointInterval': '12',
    'delta.checkpointPolicy': 'v2',
    'delta.parquet.compression.codec': 'zstd',
    'delta.parquet.format.version': '2.6.0',
  });
  assert.equal(updated.custom, 'replace');
  assert.equal(updated['delta.deletedFileRetentionDuration'], 'interval 2 weeks 3 hours');
  assert.equal(updated['delta.parquet.compression.codec'], 'zstd');
  assert.equal(updated['delta.parquet.format.version'], '2.6.0');
  const removed = applyProperties(updated, protocol, { custom: null });
  assert.equal(Object.hasOwn(removed, 'custom'), false);
  assert.equal(retentionMillis('1 day 2 hours 3 minutes 4 seconds 5 milliseconds'), dayMillis + 2 * hourMillis + 180_000 + 4_005);
  assert.equal(retentionMillis('INTERVAL 30 DAYS'), 30 * dayMillis);
  assert.equal(retentionMillis('1 microsecond'), 1);
  assert.equal(retentionMillis('1 second 500 microseconds'), 1_001);

  for (const [change, expected] of [
    [{ 'delta.appendOnly': 'yes' }, /must be true or false/],
    [{ 'delta.enableDeletionVectors': 'yes' }, /must be true or false/],
    [{ 'delta.checkpointInterval': '0' }, /positive integer/],
    [{ 'delta.checkpointInterval': '1.5' }, /positive integer/],
    [{ 'delta.checkpointPolicy': 'future' }, /classic or v2/],
    [{ 'delta.parquet.compression.codec': 'brotli' }, /Unsupported Parquet write codec/],
    [{ 'delta.parquet.format.version': '2.x' }, /Invalid Parquet page format version/],
    [{ 'delta.unknownProperty': 'value' }, /Unsupported Delta property change/],
    [{ '': 'value' }, /property name must not be empty/],
    [{ custom: 1 }, /property values must be strings/],
  ]) {assert.throws(() => applyProperties({}, protocol, change), expected);}
  assert.throws(() => applyProperties({}, { minReaderVersion: 1, minWriterVersion: 1 }, { 'delta.appendOnly': 'true' }), /does not support append-only/);
  assert.throws(() => applyProperties({}, { minReaderVersion: 1, minWriterVersion: 1 }, { 'delta.checkpointPolicy': 'v2' }), /does not support V2 checkpoints/);
  assert.throws(() => applyProperties({}, { minReaderVersion: 1, minWriterVersion: 7 }, { 'delta.appendOnly': 'true' }), /does not support append-only/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.checkpointInterval': '9007199254740992' }), /positive integer/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.enableTypeWidening': 'True' }), /must be true or false/);
  assert.equal(applyProperties({}, protocol, { 'delta.enableRowTracking': 'TrUe' })['delta.enableRowTracking'], 'TrUe');
  assert.equal(applyProperties({ 'delta.enableRowTracking': 'true' }, protocol, { 'delta.enableRowTracking': null })['delta.enableRowTracking'], undefined);
  assert.equal(applyProperties({}, protocol, { 'DELTA.FEATURE.MATERIALIZEPARTITIONCOLUMNS': 'supported' })['delta.feature.materializePartitionColumns'], 'supported');
  assert.equal(applyProperties({ 'delta.feature.materializePartitionColumns': 'supported' }, protocol,
    { 'delta.feature.materializePartitionColumns': null })['delta.feature.materializePartitionColumns'], undefined);
  assert.throws(() => applyProperties({}, protocol, { 'delta.feature.materializePartitionColumns': 'true' }), /must be supported/);
  assert.equal(parseBooleanProperty(undefined, 'flag'), undefined);
  assert.equal(parseBooleanProperty('TRUE', 'flag'), true);
  assert.equal(parseBooleanProperty('False', 'flag'), false);
  assert.throws(() => parseBooleanProperty('yes', 'flag'), /Invalid Delta boolean property/);
  for (const interval of ['', '2 days and 1 hour', '1.5 days', '999999999999999999 days']) {
    assert.throws(() => retentionMillis(interval), /Invalid Delta retention interval/);
  }
});

test('parses all Parquet write options and compression codecs', () => {
  assert.deepEqual(parquetWriteOptions({}), { codec: 'ZSTD', pageVersion: 1 });
  assert.deepEqual(parquetWriteOptions({ 'delta.enableVariantShredding': 'true' }), {
    codec: 'ZSTD', pageVersion: 1, variantShredding: true,
  });
  assert.deepEqual(parquetWriteOptions({ 'delta.enableVariantShredding': 'false' }), {
    codec: 'ZSTD', pageVersion: 1, variantShredding: false,
  });
  assert.throws(() => parquetWriteOptions({ 'delta.enableVariantShredding': 'yes' }), /must be true or false/);
  assert.equal(parquetPageVersion('1.0.0'), 1);
  assert.equal(parquetPageVersion('2.0.15'), 2);
  for (const [name, codec] of [['none', 'UNCOMPRESSED'], ['uncompressed', 'UNCOMPRESSED'], ['snappy', 'SNAPPY'],
    ['gzip', 'GZIP'], ['zstd', 'ZSTD'], ['lz4_raw', 'LZ4_RAW']]) {
    assert.equal(parquetWriteCodec(name), codec);
  }
  const bytes = Uint8Array.of(1, 2, 3);
  assert.equal(compressParquet('UNCOMPRESSED', bytes), bytes);
  for (const codec of ['SNAPPY', 'GZIP', 'ZSTD', 'LZ4_RAW']) {
    assert.ok(compressParquet(codec, bytes).byteLength > 0);
  }
});

test('projects rows through cached and fallback readers safely', () => {
  const readers = projectRows([
    { name: '__proto__', get: (index) => index },
    { name: 'id', get: (index) => index + 1 },
  ]);
  const row = readers(4);
  assert.equal(Object.hasOwn(row, '__proto__'), true);
  assert.deepEqual(row, { ['__proto__']: 4, id: 5 });

  const cached = projectRows([
    { name: '__proto__', get: (index) => index * 2 },
    { name: 'id', get: (index) => index * 3 },
  ]);
  assert.deepEqual(cached(3), { ['__proto__']: 6, id: 9 });
  assert.deepEqual(projectRows([])(0), {});

  const manyColumns = projectRows(Array.from({ length: 129 }, (_, index) => ({
    name: `field-${index}`,
    get: (rowIndex) => rowIndex + index,
  })));
  const wide = manyColumns(1);
  assert.equal(wide['field-0'], 1);
  assert.equal(wide['field-128'], 129);
});

test('evicts old projections and falls back when generated readers are blocked', () => {
  for (let index = 0; index < 130; index++) {
    const name = `cache-entry-${index}`;
    assert.equal(projectRows([{ name, get: (row) => row + index }])(1)[name], index + 1);
  }

  const OriginalFunction = globalThis.Function;
  try {
    globalThis.Function = function blockedReader() { throw new EvalError('blocked'); };
    const fallback = projectRows([{ name: 'safe', get: (row) => row + 1 }]);
    assert.deepEqual(fallback(4), { safe: 5 });
  } finally {
    globalThis.Function = OriginalFunction;
  }
});

test('validates write helpers and snapshots typed columnar inputs', () => {
  const mapped = assignMapping(struct(
    field('id', 'integer'),
    field('nested', struct(field('name', 'string'))),
    field('items', { type: 'array', elementType: struct(field('value', 'long')), containsNull: true }),
  ), 10);
  assert.equal(mapped.maxId, 15);
  const ids = [
    mapped.schema.fields[0].metadata['delta.columnMapping.id'],
    mapped.schema.fields[1].metadata['delta.columnMapping.id'],
    mapped.schema.fields[1].type.fields[0].metadata['delta.columnMapping.id'],
    mapped.schema.fields[2].metadata['delta.columnMapping.id'],
    mapped.schema.fields[2].type.elementType.fields[0].metadata['delta.columnMapping.id'],
  ];
  assert.deepEqual(ids, [11, 12, 13, 14, 15]);
  assert.throws(() => assignMapping(struct(field('id', 'integer')), 2_147_483_647), /IDs are exhausted/);

  checkChangeColumns(struct(field('id', 'integer')));
  assert.throws(() => checkChangeColumns(struct(field('_COMMIT_VERSION', 'long'))), /Reserved Change Data Feed column/);
  checkFieldNames(struct(field('nested', struct(field('safe', 'string')))), false);
  checkFieldNames(struct(field('__proto__', 'string'), field('two words', 'string')), true);
  assert.throws(() => checkFieldNames(struct(field('two words', 'string')), false), /Invalid Delta write column name/);
  assert.throws(() => checkFieldNames(struct(field('__proto__', 'string')), false), /Invalid Delta write column name/);
  assert.throws(() => checkFieldNames(struct(field('bad\0name', 'string')), true), /Invalid Delta write column name/);

  const numbers = new Int32Array([1, 2]);
  const labels = ['a', 'b'];
  const captured = captureColumnarInput({ rowCount: 2, columns: { numbers, labels, absent: undefined } });
  numbers[0] = 9;
  labels[0] = 'changed';
  assert.deepEqual([...captured.columns.numbers], [1, 2]);
  assert.deepEqual([...captured.columns.labels], ['a', 'b']);
  assert.equal(captureColumnarInput(captured), captured);
  assert.throws(() => captureColumnarInput({ rowCount: -1, columns: {} }), /Invalid Delta columnar row count/);
  assert.throws(() => captureColumnarInput({ rowCount: 1, columns: [] }), /Expected Delta column vectors/);
  assert.throws(() => captureColumnarInput({ rowCount: 2, columns: { short: [1] } }), /invalid vector length/);

  const mappedPartition = field('region', 'string', true, { 'delta.columnMapping.physicalName': 'col-region' });
  assert.deepEqual(partitionValuesFor({ region: 'eu', id: 7 }, [mappedPartition, field('id', 'integer')], 'none'), {
    region: 'eu', id: '7',
  });
  assert.deepEqual(partitionValuesFor({ region: 'eu' }, [mappedPartition], 'name'), { 'col-region': 'eu' });

  const tracked = { id: 1 };
  preserveRowTracking(tracked, { rowId: 8n, rowCommitVersion: 2n });
  assert.deepEqual(tracked[rowTrackingSymbol], { rowId: 8n, rowCommitVersion: 2n });
});
