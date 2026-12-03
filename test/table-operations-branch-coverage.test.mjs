import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, VARIANT_NULL } from '../dist/index.js';

const field = (name, type = 'integer', nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const schema = (...fields) => ({ type: 'struct', fields });

async function directory(t) {
  const root = await mkdtemp(join(tmpdir(), 'delta-table-operations-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test('covers merge validation, single-key pruning, source evolution, and empty policies', async (t) => {
  const layout = schema(field('id', 'integer', false), field('value', 'string'));
  const table = await createTable(await directory(t), layout, {
    rows: [{ id: 1, value: 'one' }, { id: 2, value: 'two' }], maxRowsPerFile: 1,
  });

  await assert.rejects(table.merge([{ value: 'missing' }], { keys: ['id'], sourceSchema: schema(field('value', 'string')) }), /Missing Delta merge key/);
  await assert.rejects(table.merge([], { keys: ['missing'] }), /Unknown Delta column/);
  await assert.rejects(table.merge([], { keys: ['value'], whenNotMatched: 'skip' }), /Invalid Delta merge policy/);
  await assert.rejects(table.merge([], { keys: ['id'], whenMatched: 'skip' }), /Invalid Delta merge policy/);

  const updated = await table.merge([{ id: 2, value: 'updated' }, { id: 3, value: 'three' }], {
    keys: ['id'], whenMatched: 'update', whenNotMatched: 'insert',
  });
  assert.deepEqual((await updated.read()).map(({ id, value }) => [id, value]).toSorted(([a], [b]) => a - b), [
    [1, 'one'], [2, 'updated'], [3, 'three'],
  ]);
  assert.strictEqual(await updated.merge([{ id: 1, value: 'ignored' }], {
    keys: ['id'], whenMatched: 'keep', whenNotMatched: 'ignore',
  }), updated);

  const evolved = await updated.merge([{ id: 4, extra: 'new' }], {
    keys: ['id'], sourceSchema: schema(field('id', 'integer', false), field('extra', 'string')),
  });
  assert.equal(evolved.schema.fields.at(-1).name, 'extra');
  assert.deepEqual((await evolved.read()).find(({ id }) => id === 4), { id: 4, value: null, extra: 'new' });

  await assert.rejects(createTable(await directory(t), schema(field('key', { type: 'struct', fields: [field('part')] })))
    .then((value) => value.merge([], { keys: ['key'] })), /scalar, comparable/);
  await assert.rejects(createTable(await directory(t), schema(field('key', 'binary')))
    .then((value) => value.merge([], { keys: ['key'] })), /scalar, comparable/);
});

test('covers variant tables, defaults, nested mapped columns, and restore metadata', async (t) => {
  const variant = await createTable(await directory(t), schema(field('id', 'integer', false), field('payload', 'variant')), {
    rows: [{ id: 1, payload: { ok: true } }, { id: 2, payload: VARIANT_NULL }],
  });
  assert.ok(variant.protocol.readerFeatures.includes('variantType'));
  assert.deepEqual(await variant.read(), [{ id: 1, payload: { ok: true } }, { id: 2, payload: VARIANT_NULL }]);

  const nested = schema(
    field('region', 'string'),
    field('record', schema(field('label', 'string'), field('count', 'integer'))),
  );
  let mapped = await createTable(await directory(t), nested, {
    rows: [{ region: 'west', record: { label: 'a', count: 1 } }],
    partitionBy: ['region'], columnMapping: 'id',
  });
  mapped = await mapped.renameColumn(['record', 'label'], 'title');
  assert.deepEqual(await mapped.read(), [{ region: 'west', record: { title: 'a', count: 1 } }]);
  const dropped = await mapped.dropColumn(['record', 'count']);
  assert.deepEqual(await dropped.read(), [{ region: 'west', record: { title: 'a' } }]);
  assert.strictEqual(await dropped.renameColumn('region', 'region'), dropped);
  assert.equal((await dropped.renameColumn('region', 'area')).metadata.partitionColumns[0], 'area');

  let defaults = await createTable(await directory(t), schema(field('id', 'integer', false)));
  assert.strictEqual(await defaults.setColumnDefault('id', null), defaults);
  defaults = await defaults.setColumnDefault('id', '41');
  assert.ok(defaults.protocol.writerFeatures.includes('allowColumnDefaults'));
  assert.strictEqual(await defaults.setColumnDefault('id', '41'), defaults);
  defaults = await defaults.setColumnDefault('id', null);
  assert.equal(defaults.schema.fields[0].metadata.CURRENT_DEFAULT, undefined);

  const tracked = await createTable(await directory(t), schema(field('id', 'integer', false)), {
    rows: [{ id: 1 }], rowTracking: true,
  });
  const restored = await (await tracked.append([{ id: 2 }])).restore(0);
  assert.deepEqual(await restored.read({ includeRowTracking: true }), [
    { id: 1, _metadata: { row_id: 0n, row_commit_version: 0n } },
  ]);
});

test('covers table property, schema replacement, and row filter edge cases', async (t) => {
  const layout = schema(field('id', 'integer', false), field('value', 'string'));
  let table = await createTable(await directory(t), layout, { rows: [{ id: 1, value: 'a' }] });
  assert.strictEqual(await table.setProperties({}), table);
  table = await table.setProperties({ custom: 'x' });
  assert.strictEqual(await table.setProperties({ custom: 'x' }), table);
  await assert.rejects(table.setProperties({ 'delta.enableChangeDataFeed': 'invalid' }), /must be true or false/);

  table = await table.setProperties({ 'delta.enableTypeWidening': 'true' });
  table = await table.widenColumn('id', 'long');
  assert.equal(table.schema.fields[0].type, 'long');
  assert.strictEqual(await table.widenColumn('id', 'long'), table);
  await assert.rejects(table.overwrite([{ id: 2, extra: 'x' }], {
    schema: schema(field('id', 'integer', false)), partitionBy: ['id'],
  }).then((next) => next.read()), /Unknown Delta column/);

  const partitioned = await createTable(await directory(t), schema(field('id', 'integer'), field('region', 'string')),
    { rows: [{ id: 1, region: 'west' }, { id: 2, region: 'east' }], partitionBy: ['region'] });
  assert.deepEqual(await partitioned.read({ where: { op: 'eq', column: 'region', value: 'west' } }), [{ id: 1, region: 'west' }]);
  assert.deepEqual(await partitioned.read({ columns: ['id'], where: { op: 'is-null', column: 'region' } }), []);
  assert.deepEqual(await partitioned.read({ where: { op: 'not', predicate: { op: 'eq', column: 'id', value: 99 } } }), [
    { id: 1, region: 'west' }, { id: 2, region: 'east' },
  ]);
});

test('promotes optional schema, property, and constraint features on existing tables', async (t) => {
  const layout = schema(field('id', 'integer', false), field('label', 'string'));
  let table = await createTable(await directory(t), layout, { partitionBy: ['label'], materializePartitionColumns: true });
  assert.equal(table.metadata.configuration['delta.feature.materializePartitionColumns'], 'supported');
  table = await table.addColumns([field('payload', 'variant')]);
  assert.ok(table.protocol.readerFeatures.includes('variantType'));
  table = await table.setProperties({ 'delta.enableVariantShredding': 'true' });
  assert.ok(table.protocol.readerFeatures.includes('variantShredding'));

  let defaults = await createTable(await directory(t), layout);
  defaults = await defaults.setColumnDefault('id', '41');
  defaults = await defaults.setColumnDefault('label', "'ready'");
  assert.ok(defaults.protocol.writerFeatures.includes('allowColumnDefaults'));

  let constrained = await createTable(await directory(t), layout, { rows: [{ id: 1, label: 'x' }] });
  constrained = await constrained.addConstraint('positive', 'id > 0');
  assert.equal(constrained.protocol.minWriterVersion, 3);
  constrained = await constrained.addConstraint('bounded', 'id < 100');
  assert.equal(constrained.protocol.minWriterVersion, 3);

  let tracked = await createTable(await directory(t), layout, { rows: [{ id: 1, label: 'x' }], rowTracking: true });
  tracked = await tracked.addConstraint('positive', 'id > 0');
  assert.ok(tracked.protocol.writerFeatures.includes('checkConstraints'));
  tracked = await tracked.addConstraint('bounded', 'id < 100');
  assert.ok(tracked.protocol.writerFeatures.includes('checkConstraints'));
});
