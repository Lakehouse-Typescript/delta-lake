import assert from 'node:assert/strict';
import { test } from 'node:test';

import { DEFAULT } from '../dist/expressions.js';
import { createTable } from '../dist/index.js';
import { columnPath, editColumn, planSourceSchema, widenColumnType } from '../dist/schema-evolution.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type = 'integer', nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const struct = (...fields) => ({ type: 'struct', fields });
const schema = (...fields) => struct(...fields);
const array = { type: 'array', elementType: 'integer', containsNull: false };
const map = { type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: true };

const directory = (t) => tempDirectory(t, 'delta-schema-evolution-');

test('projects and merges arrays and maps during schema evolution', () => {
  const source = struct(field('id', 'integer', false), field('items', array), field('lookup', map));
  const plan = planSourceSchema(source, source, { minReaderVersion: 1, minWriterVersion: 1 }, { configuration: {} });
  const row = { id: 1, items: [2, 3], lookup: new Map([['a', 4]]) };
  const normalized = plan.normalize(row);
  assert.deepEqual(plan.merge({ id: 0, items: [], lookup: new Map() }, normalized), row);

  assert.throws(() => plan.project({ ...row, items: 'invalid' }), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => plan.project({ ...row, lookup: 'invalid' }), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => plan.project(null), { deltaCode: 'INTERNAL_ERROR' });
});

test('cleans newly introduced array and map metadata during schema evolution', () => {
  const target = struct(field('id', 'integer', false));
  const source = struct(field('id', 'integer', false), field('items', array), field('lookup', map));
  const plan = planSourceSchema(target, source, { minReaderVersion: 1, minWriterVersion: 1 }, { configuration: {} });
  const row = { id: 3, items: [4, 5], lookup: new Map([['key', 6]]) };
  assert.deepEqual(plan.project(plan.normalize(row)), row);
});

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
  assert.deepEqual(plan.normalize({ ID: 4, profile: { NAME: 'User01', age: 36 }, items: [1, null], tag: 'new' }), {
    ID: 4, profile: { NAME: 'User01', age: 36 }, items: [1, null], tag: 'new',
  });
  assert.deepEqual(plan.project({ ID: 4, profile: { NAME: 'User01', age: 36 }, items: [1, null], tag: 'new' }), {
    id: 4, profile: { name: 'User01', age: 36 }, items: [1, null], tag: 'new',
  });
  assert.deepEqual(plan.merge({ id: 4, profile: { name: 'User01', age: 36 }, tag: 'old' }, {
    id: 4, profile: { age: 37 },
  }), { profile: { name: 'User01', age: 37 } });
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
    field('mapping', { type: 'map', keyType: 'string',
      valueType: struct(field('count', 'integer'), field('label', 'string')), valueContainsNull: true }),
    field('plainItems', { type: 'array', elementType: 'short', containsNull: true }),
  );
  assert.deepEqual(columnPath('name'), ['name']);
  assert.deepEqual(columnPath(['user', 'age']), ['user', 'age']);
  assert.throws(() => columnPath(''), /one or more names/);
  assert.throws(() => columnPath([]), /one or more names/);
  assert.throws(() => columnPath(['user', null]), /one or more names/);
  assert.throws(() => columnPath(['rows', '']), /one or more names/);

  const renamed = editColumn(schema, ['user', 'age'], (item) => ({ ...item, type: 'long' }));
  assert.equal(renamed.fields[0].type.fields[1].type, 'long');
  const dropped = editColumn(schema, ['user', 'name'], () => undefined);
  assert.deepEqual(dropped.fields[0].type.fields.map(({ name }) => name), ['age']);
  const arrayEdit = editColumn(schema, ['rows', 'element', 'value'], (item) => ({ ...item, type: 'long' }));
  assert.equal(arrayEdit.fields[2].type.elementType.fields[0].type, 'long');
  const mapEdit = editColumn(schema, ['mapping', 'value', 'count'], () => undefined);
  assert.deepEqual(mapEdit.fields[4].type.valueType.fields.map(({ name }) => name), ['label']);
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
  assert.throws(() => widenColumnType(schema, ['mapping', 'key'], 'integer', true), /Cannot widen|map keys/);
  const shortWidened = widenColumnType(schema, ['plainItems', 'element'], 'integer', true);
  assert.equal(shortWidened.fields[5].type.elementType, 'integer');
  const voidSchema = struct(field('missing', 'void'));
  assert.equal(widenColumnType(voidSchema, ['missing'], 'long', false).fields[0].type, 'long');
  const invalidHistory = struct(field('id', 'integer', true, { 'delta.typeChanges': 'bad' }));
  assert.throws(() => widenColumnType(invalidHistory, ['id'], 'long', true), /Invalid Delta type change metadata/);
  assert.deepEqual(widenColumnType(schema, ['user', 'age'], 'integer', false), schema);
  assert.throws(() => widenColumnType(schema, ['user', 'age'], 'long', false), /Cannot widen Delta column/);
  assert.throws(() => widenColumnType(schema, ['user'], 'long', true), /complex Delta type/);
  assert.throws(() => widenColumnType(schema, ['missing'], 'long', true), /Unknown Delta column/);
  assert.throws(() => widenColumnType(schema, ['values', 'unexpected'], 'long', true), /Unknown Delta column/);
  assert.throws(() => widenColumnType(schema, ['user', 'age'], 'not-a-type', true), /Unsupported or invalid Delta type/);
});

test('binds source schema changes recursively and rejects unsafe metadata', async (t) => {
  const target = schema(
    field('id', 'integer', false),
    field('records', { type: 'array', elementType: schema(field('value', 'integer')), containsNull: true }),
    field('lookup', { type: 'map', keyType: 'string', valueType: schema(field('count', 'integer'), field('prior', 'string')), valueContainsNull: true }),
    field('amount', 'decimal(8,2)'),
  );
  const table = await createTable(await directory(t), target, { columnMapping: 'id' });
  const source = schema(
    field('ID', 'integer', false, { 'delta.columnMapping.id': 999 }),
    field('records', { type: 'array', elementType: schema(field('value', 'integer'), field('extra', 'string')), containsNull: true }),
    field('lookup', { type: 'map', keyType: 'string', valueType: schema(field('count', 'integer'), field('label', 'string')), valueContainsNull: true }),
    field('amount', 'decimal(8,2)'),
    field('newField', 'long', false, { 'delta.typeChanges': [] }),
  );
  const mappedTarget = table.schema;
  const plan = planSourceSchema(mappedTarget, source, table.protocol, table.metadata);
  assert.equal(plan.schema.fields[0].name, 'id');
  assert.equal(plan.schema.fields[0].metadata['delta.columnMapping.id'], 1);
  assert.equal(plan.schema.fields[4].metadata['delta.columnMapping.id'], 10);
  assert.equal(plan.configuration['delta.columnMapping.maxColumnId'], '10');
  const normalized = plan.normalize({ ID: 4, records: [{ value: 2, extra: 'x' }], lookup: new Map([['a', { count: 3, label: 'b' }]]), amount: '12.30', newField: 5n });
  assert.deepEqual(plan.project(normalized), {
    id: 4,
    records: [{ value: 2, extra: 'x' }],
    lookup: new Map([['a', { count: 3, label: 'b' }]]),
    amount: '12.30', newField: 5n,
  });
  assert.deepEqual(plan.merge({ id: 1, records: null, lookup: null, amount: '1.00' }, {
    ID: 4, records: null, lookup: null,
  }), { id: 4, records: null, lookup: null });
  assert.throws(() => plan.normalize({ ID: 4, extra: 1 }), /Unknown Delta column/);
  for (const metadata of [
    { CURRENT_DEFAULT: '1' },
    { 'delta.generationExpression': 'id + 1' },
    { 'delta.invariants': '{}' },
    { 'delta.identity.start': '1' },
  ]) {
    assert.throws(() => planSourceSchema(mappedTarget, schema(field('new', 'integer', true, metadata)), table.protocol, table.metadata), /write expressions/);
  }
  assert.throws(() => planSourceSchema(mappedTarget, schema(field('id', 'string', false)), table.protocol, table.metadata), /Incompatible source schema/);
});

test('projects recursive array and map evolution and rejects invalid map key edits', () => {
  const target = struct(field('payload', 'void'), field('retained', 'integer'));
  const source = struct(
    field('PAYLOAD', { type: 'array', containsNull: true, elementType: {
      type: 'map', keyType: 'string', valueType: 'long', valueContainsNull: true,
    } }),
    field('extra', struct(field('label', 'string', true, { 'delta.columnMapping.id': 8 }))),
  );
  const evolution = planSourceSchema(target, source,
    { minReaderVersion: 1, minWriterVersion: 2 }, { configuration: {} });
  const normalized = evolution.normalize({
    PAYLOAD: [new Map([['one', 4n]])], extra: { label: 'new' },
  });
  assert.deepEqual(evolution.project(normalized), {
    payload: [new Map([['one', 4n]])], extra: { label: 'new' },
  });
  assert.deepEqual(evolution.merge({ payload: [] }, normalized), {
    payload: [new Map([['one', 4n]])], extra: { label: 'new' },
  });
  assert.equal(evolution.project({ PAYLOAD: null }).payload, null);
  assert.equal(evolution.project({ PAYLOAD: DEFAULT }).payload, DEFAULT);

  const mapTarget = struct(field('values', {
    type: 'map', keyType: 'void', valueType: 'integer', valueContainsNull: true,
  }));
  const mapSource = struct(field('values', {
    type: 'map', keyType: 'integer', valueType: 'integer', valueContainsNull: true,
  }));
  assert.throws(() => planSourceSchema(mapTarget, mapSource,
    { minReaderVersion: 1, minWriterVersion: 2 }, { configuration: {} }), /cannot change map keys/);
  assert.throws(() => columnPath([]), /one or more names/);
  assert.throws(() => editColumn(target, ['missing'], (type) => type), /Unknown Delta column/);
});
