import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DEFAULT } from '../dist/expressions.js';
import { columnPath, editColumn, planSourceSchema } from '../dist/schema-evolution.js';

const field = (name, type, nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const struct = (...fields) => ({ type: 'struct', fields });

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
