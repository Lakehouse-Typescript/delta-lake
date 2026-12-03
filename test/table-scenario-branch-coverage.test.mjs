import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable } from '../dist/index.js';

const field = (name, type = 'integer', nullable = true) => ({ name, type, nullable, metadata: {} });
const schema = (...fields) => ({ type: 'struct', fields });

async function directory(t) {
  const root = await mkdtemp(join(tmpdir(), 'delta-table-scenarios-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test('walks nested invariant types when a reader feature requires a feature protocol', async (t) => {
  const layout = schema(
    field('items', { type: 'array', containsNull: true, elementType: { type: 'struct', fields: [field('value', 'integer', false)] } }),
    field('lookup', { type: 'map', keyType: 'string', valueContainsNull: true, valueType: { type: 'struct', fields: [field('amount', 'long', false)] } }),
    field('local', 'timestamp_ntz'),
  );
  const table = await createTable(await directory(t), layout, {
    rows: [{ items: [{ value: 1 }], lookup: new Map([['one', { amount: 2n }]]), local: 0n }],
  });
  assert.ok(table.protocol.writerFeatures.includes('invariants'));
  assert.deepEqual(await table.read(), [{ items: [{ value: 1 }], lookup: new Map([['one', { amount: 2n }]]), local: 0n }]);
  await assert.rejects(createTable(await directory(t), layout, { rows: [], columnar: { rowCount: 0, columns: {} } }), /either rows or column vectors/);
  await assert.rejects(createTable(await directory(t), schema(field('id', 'integer', false)), { columnMapping: 'invalid' }), /Unknown Delta column mapping mode/);
});

test('covers source schema append, empty selected overwrites, and change-feed rewrites', async (t) => {
  const initial = schema(field('id', 'integer', false), field('region', 'string'));
  const source = schema(field('id', 'integer', false), field('extra', 'string'));
  const table = await createTable(await directory(t), initial, {
    rows: [{ id: 1, region: 'west' }, { id: 2, region: 'east' }],
    partitionBy: ['region'], changeDataFeed: true,
  });
  const evolved = await table.append([{ id: 3, extra: 'new' }], { sourceSchema: source });
  assert.deepEqual(evolved.schema.fields.map(({ name }) => name), ['id', 'region', 'extra']);
  assert.deepEqual((await evolved.read()).find(({ id }) => id === 3), { id: 3, region: null, extra: 'new' });
  assert.strictEqual(await evolved.append([], { sourceSchema: evolved.schema }), evolved);
  assert.strictEqual(await evolved.overwrite([], { where: () => false }), evolved);

  const replacement = await evolved.overwrite([{ id: 4, region: 'west', extra: 'replace' }], { dynamicPartitions: true });
  const feed = await Array.fromAsync(replacement.changes(replacement.version));
  assert.deepEqual(feed.map(({ id, _change_type }) => [id, _change_type]), [[4, 'insert'], [1, 'delete']]);
  const cleared = await replacement.overwrite([]);
  assert.deepEqual((await Array.fromAsync(cleared.changes(cleared.version))).map(({ _change_type }) => _change_type), ['delete', 'delete', 'delete']);
  await assert.rejects(cleared.overwrite([], { schema: schema(field('id', 'integer', false)) }), /change-enabled table/);
});

test('merges composite floating keys with stable non-finite key encoding', async (t) => {
  const layout = schema(field('score', 'double'), field('group', 'string'), field('value', 'string'));
  const table = await createTable(await directory(t), layout, {
    rows: [{ score: Number.NaN, group: 'a', value: 'old' }],
  });
  const merged = await table.merge([{ score: Number.NaN, group: 'a', value: 'new' }], { keys: ['score', 'group'] });
  assert.deepEqual(await merged.read(), [{ score: Number.NaN, group: 'a', value: 'new' }]);
});
