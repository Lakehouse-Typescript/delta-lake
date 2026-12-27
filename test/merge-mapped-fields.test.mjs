import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, openTable, s } from '../dist/index.js';
import { canRebaseSchema } from '../dist/schema-compatibility.js';
import { tempDirectory } from './temp-directory.mjs';

test('schema evolution preserves mapped nested fields omitted from a merge source', async (t) => {
  const schema = s.struct({
    id: s.integer(),
    info: s.struct({ ['__proto__']: s.string().nullable(), name: s.string() }),
  });
  const sourceSchema = s.struct({
    id: s.integer(),
    info: s.struct({ name: s.string(), extra: s.integer() }),
  });
  const initial = { ['__proto__']: 'retained', name: 'old' };
  const patch = { name: 'new', extra: 7 };
  const expected = { ...initial, ...patch };
  for (const [columnMapping, deletionVectors, options] of [
    ['id', true, { keys: ['id'] }],
    ['name', false, { on: 'source.id = target.id', evolveSchema: true, whenMatched: [{ action: 'update' }] }],
  ]) {
    const path = await tempDirectory(t, 'delta-merge-mapped-');
    const table = await createTable(path, schema, {
      columnMapping, changeDataFeed: true, deletionVectors,
      rows: [{ id: 1, info: initial }],
    });
    await table.merge([{ id: 1, info: patch }], { ...options, sourceSchema });
    const merged = await openTable(path);
    assert.deepEqual(await merged.read(), [{ id: 1, info: expected }]);
    assert.deepEqual(await Array.fromAsync(merged.changes(1), row => [row._change_type, row.info]), [
      ['update_preimage', { ...initial, extra: null }],
      ['update_postimage', expected],
    ]);
  }
});

test('MERGE assigns required nested values to nullable targets during schema evolution', async (t) => {
  const path = await tempDirectory(t, 'delta-merge-nested-');
  const target = s.struct({
    id: s.integer(), details: s.struct({ name: s.string() }),
    tags: s.array(s.string().nullable()), counts: s.map(s.string(), s.integer().nullable()),
  });
  const sourceSchema = s.struct({
    id: s.integer(), details: s.struct({ name: s.string(), rank: s.integer() }),
    tags: s.array(s.string()), counts: s.map(s.string(), s.integer()),
  });
  const before = { id: 1, details: { name: 'old' }, tags: [null], counts: new Map([['a', null]]) };
  const row = { id: 1, details: { name: 'new', rank: 2 }, tags: ['blue'], counts: new Map([['a', 3]]) };
  const table = await createTable(path, target, { rows: [before], columnMapping: 'name', changeDataFeed: true });
  const set = { details: 'source.details', tags: 'source.tags', counts: 'source.counts' };
  const inserted = { ...row, id: 2 };
  const merged = await table.merge([row, inserted], {
    on: 'source.id = target.id', sourceSchema, evolveSchema: true,
    whenMatched: [{ action: 'update', set }],
    whenNotMatched: [{ action: 'insert', values: { id: 'source.id', ...set } }],
  });
  assert.deepEqual((await merged.read()).toSorted((a, b) => a.id - b.id), [row, inserted]);
  const changes = await Array.fromAsync(merged.changes(1), ({ _change_type, id, details, tags, counts }) =>
    [_change_type, { id, details, tags, counts }]);
  assert.deepEqual(changes, [
    ['update_preimage', { ...before, details: { name: 'old', rank: null } }],
    ['update_postimage', row],
    ['insert', inserted],
  ]);
  assert.equal(canRebaseSchema(merged.schema, sourceSchema), false);
  await assert.rejects(openTable(path, { schema: sourceSchema }), /different nullability/);
});

test('MERGE rejects nullable nested fields, elements and map values for required targets', async (t) => {
  const target = s.struct({
    id: s.integer(), details: s.struct({ rank: s.integer() }),
    tags: s.array(s.string()), counts: s.map(s.string(), s.integer()),
  });
  const sourceSchema = s.struct({
    id: s.integer(), details: s.struct({ rank: s.integer().nullable() }),
    tags: s.array(s.string().nullable()), counts: s.map(s.string(), s.integer().nullable()),
  });
  const table = await createTable(await tempDirectory(t, 'delta-merge-narrow-'), target);
  for (const name of ['details', 'tags', 'counts']) {
    await assert.rejects(table.merge([], {
      on: 'source.id = target.id', sourceSchema,
      whenMatched: [{ action: 'update', set: { [name]: `source.${name}` } }],
    }), { deltaCode: 'INVALID_ARGUMENT', message: /Incompatible Delta merge assignment/ });
  }
  assert.equal((await table.latest()).version, table.version);
});
