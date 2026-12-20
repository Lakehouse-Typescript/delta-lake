import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const struct = (...fields) => ({ type: 'struct', fields });
const id = field('id', 'integer', false);

const directory = (t) => tempDirectory(t, 'delta-schema-');

test('applies source schema projection to column vectors', async (t) => {
  const path = await directory(t);
  const schema = struct(id, field('entry', struct(field('name', 'string'))));
  const table = await createTable(path, schema, { rows: [{ id: 1, entry: { name: 'first' } }] });
  const sourceSchema = struct(field('ID', 'integer', false),
    field('ENTRY', struct(field('Name', 'string'), field('points', 'integer'))));
  const updated = await table.append({
    rowCount: 1, columns: { ID: [2], ENTRY: [{ Name: 'second', points: 7 }] },
  }, { sourceSchema });
  assert.deepEqual((await updated.read()).sort((a, b) => a.id - b.id), [
    { id: 1, entry: { name: 'first', points: null } },
    { id: 2, entry: { name: 'second', points: 7 } },
  ]);
});

test('retries concurrent append schema changes and assigns mapped fields once', async (t) => {
  const path = await directory(t);
  const original = await createTable(path, struct(id), { columnMapping: 'id', rows: [{ id: 0 }] });
  const sourceSchema = struct(field('ID', 'integer', false), field('gift', 'string', false));
  await Promise.all([
    original.append([{ ID: 1, gift: 'blue' }], { sourceSchema }),
    original.append([{ ID: 2, gift: 'red' }], { sourceSchema }),
  ]);
  const table = await openTable(path);
  assert.equal(table.version, 2n);
  assert.equal(table.schema.fields[1].nullable, true);
  assert.equal(table.schema.fields[1].metadata['delta.columnMapping.id'], 2);
  assert.equal(table.metadata.configuration['delta.columnMapping.maxColumnId'], '2');
  assert.deepEqual((await table.read()).sort((a, b) => a.id - b.id), [
    { id: 0, gift: null }, { id: 1, gift: 'blue' }, { id: 2, gift: 'red' },
  ]);
  const actions = (await readFile(join(path, '_delta_log', '00000000000000000001.json'), 'utf8')).trim().split('\n').map(JSON.parse);
  assert.ok(actions.some(({ metaData }) => metaData));
  assert.ok(actions.some(({ add }) => add));
  await assert.rejects(table.append([{ id: 3n }], { sourceSchema: struct(field('id', 'long')) }), /Incompatible source schema/);
  assert.equal((await table.latest()).version, 2n);
});

test('evolves nested fields during merge while preserving target values and CDC preimages', async (t) => {
  const path = await directory(t);
  const schema = struct(id, field('entry', struct(field('name', 'string'), field('rank', 'integer'))));
  const original = await createTable(path, schema, { changeDataFeed: true, columnMapping: 'name', rows: [
    { id: 1, entry: { name: 'old', rank: 12 } }, { id: 2, entry: null },
  ] });
  const sourceSchema = struct(id, field('ENTRY', struct(field('Name', 'string'), field('points', 'decimal(12,2)'))));
  const table = await original.merge([
    { id: 1, ENTRY: { Name: 'new', points: '5.25' } },
    { id: 3, ENTRY: { Name: 'third', points: '1.25' } },
  ], { keys: ['id'], sourceSchema });
  assert.equal(table.version, 1n);
  assert.deepEqual((await table.read()).sort((a, b) => a.id - b.id), [
    { id: 1, entry: { name: 'new', rank: 12, points: '5.25' } },
    { id: 2, entry: null },
    { id: 3, entry: { name: 'third', rank: null, points: '1.25' } },
  ]);
  const changes = [];
  for await (const row of table.changes(1)) {changes.push([row.id, row._change_type, row.entry]);}
  assert.deepEqual(changes, [
    [1, 'update_preimage', { name: 'old', rank: 12, points: null }],
    [1, 'update_postimage', { name: 'new', rank: 12, points: '5.25' }],
    [3, 'insert', { name: 'third', rank: null, points: '1.25' }],
  ]);
});

test('renames mapped partition and nested columns without rewriting data or reusing dropped IDs', async (t) => {
  const path = await directory(t);
  const schema = struct(id, field('region', 'string'), field('payload', struct(field('old', 'integer'), field('spare', 'string'))));
  const original = await createTable(path, schema, { columnMapping: 'id', partitionBy: ['region'], rows: [
    { id: 1, region: 'west', payload: { old: 3, spare: 'x' } },
  ] });
  const originalFields = original.schema.fields;
  let table = await original.renameColumn('region', 'area');
  table = await table.renameColumn(['payload', 'old'], 'new');
  table = await table.dropColumn(['payload', 'spare']);
  assert.deepEqual(table.files(), original.files());
  assert.deepEqual(table.metadata.partitionColumns, ['area']);
  assert.deepEqual(table.schema.fields[1].metadata, originalFields[1].metadata);
  assert.deepEqual(table.schema.fields[2].type.fields[0].metadata, originalFields[2].type.fields[0].metadata);
  assert.deepEqual(await table.read({ where: { op: 'eq', column: 'area', value: 'west' } }), [
    { id: 1, area: 'west', payload: { new: 3 } },
  ]);
  assert.deepEqual(await (await table.atVersion(0)).read(), await original.read());
  await assert.rejects(table.dropColumn('area'), /partition column/);
  table = await table.addColumns([field('spare', 'string')]);
  assert.equal(table.schema.fields[3].metadata['delta.columnMapping.id'], 6);
});

test('records chained and nested widening and reads pre-change Parquet values', async (t) => {
  const path = await directory(t);
  const schema = struct(id, field('numbers', { type: 'array', elementType: 'short', containsNull: false }), field('day', 'date'));
  const original = await createTable(path, schema, { rows: [{ id: 3, numbers: [-100], day: '2000-01-01' }] });
  await assert.rejects(original.widenColumn('id', 'long'), /Cannot widen/);
  let table = await original.setProperties({ 'delta.enableTypeWidening': 'true' });
  table = await table.widenColumn(['numbers', 'element'], 'integer');
  table = await table.widenColumn(['numbers', 'element'], 'long');
  table = await table.widenColumn('day', 'timestamp_ntz');
  assert.deepEqual(table.schema.fields[1].metadata['delta.typeChanges'], [
    { fromType: 'short', toType: 'integer', fieldPath: 'element' },
    { fromType: 'integer', toType: 'long', fieldPath: 'element' },
  ]);
  assert.ok(table.protocol.readerFeatures.includes('timestampNtz'));
  assert.deepEqual(await table.read(), [{ id: 3, numbers: [-100n], day: 946684800000000n }]);
  assert.deepEqual(await original.read(), [{ id: 3, numbers: [-100], day: '2000-01-01' }]);
  table = await table.append([{ id: 4, numbers: [9223372036854775807n], day: '2000-01-02 00:00:00' }]);
  assert.deepEqual((await table.read())[1].numbers, [9223372036854775807n]);
  await assert.rejects(table.widenColumn(['numbers', 'element'], 'integer'), /Cannot widen/);
});
