import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, DEFAULT } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type = 'integer', nullable = false) => ({ name, type, nullable, metadata: {} });
const struct = (...fields) => ({ type: 'struct', fields });
const ordered = (rows) => rows.toSorted((a, b) => (a.id ?? -1) - (b.id ?? -1));

test('evaluates ordered merge clauses and records change data', async (t) => {
  const target = struct(field('id'), field('value'), field('state', 'string'));
  const source = struct(field('id'), field('value'), field('op', 'string'));
  let table = await createTable(await tempDirectory(t, 'delta-merge-clauses-'), target, {
    changeDataFeed: true, maxRowsPerFile: 1,
    rows: [1, 2, 3, 4, 5].map((id) => ({ id, value: id * 10, state: 'active' })),
  });
  table = await table.merge([
    { id: 1, value: 0, op: 'delete' }, { id: 2, value: 3, op: 'increment' },
    { id: 3, value: 99, op: 'ignore' }, { id: 6, value: 7, op: 'add' }, { id: 7, value: 0, op: 'ignore' },
  ], {
    on: 'source.id = target.id', sourceSchema: source,
    whenMatched: [
      { action: 'delete', condition: "source.op = 'delete'" },
      { action: 'update', condition: "source.op = 'increment'", set: { value: 'target.value + source.value' } },
    ],
    whenNotMatched: [{ action: 'insert', condition: "source.op = 'add'", values: {
      id: 'source.id', value: 'source.value', state: "'new'",
    } }],
    whenNotMatchedBySource: [
      { action: 'delete', condition: 'target.id = 4' },
      { action: 'update', set: { state: "'stale'" } },
    ],
  });
  assert.deepEqual(ordered(await table.read()), [
    { id: 2, value: 23, state: 'active' }, { id: 3, value: 30, state: 'active' },
    { id: 5, value: 50, state: 'stale' }, { id: 6, value: 7, state: 'new' },
  ]);
  const changes = await Array.fromAsync(table.changes(1, 1));
  assert.deepEqual(changes.map(({ id, _change_type }) => [id, _change_type]).sort(), [
    [1, 'delete'], [2, 'update_postimage'], [2, 'update_preimage'], [4, 'delete'],
    [5, 'update_postimage'], [5, 'update_preimage'], [6, 'insert'],
  ].sort());
});

test('supports null-safe and non-equality joins and source-only inserts', async (t) => {
  const schema = struct(field('id', 'integer', true), field('value'));
  let table = await createTable(await tempDirectory(t, 'delta-merge-null-'), schema, {
    rows: [{ id: null, value: 1 }, { id: 2, value: 2 }, { id: 4, value: 4 }],
  });
  table = await table.merge([{ id: null, value: 8 }, { id: 3, value: 9 }], {
    on: 'source.id <=> target.id', whenMatched: [{ action: 'update' }],
    whenNotMatched: [{ action: 'insert' }],
  });
  table = await table.merge([{ id: 3, value: 5 }], {
    on: 'source.id > target.id', whenMatched: [{ action: 'update', set: { value: 'target.value + source.value' } }],
  });
  assert.deepEqual(ordered(await table.read()), [
    { id: null, value: 8 }, { id: 2, value: 7 }, { id: 3, value: 9 }, { id: 4, value: 4 },
  ]);
});

test('rejects ambiguous updates without publishing and permits repeated deletes', async (t) => {
  const schema = struct(field('id'), field('value'));
  let table = await createTable(await tempDirectory(t, 'delta-merge-ambiguity-'), schema, { rows: [{ id: 1, value: 2 }] });
  const source = [{ id: 1, value: 3 }, { id: 1, value: 4 }];
  await assert.rejects(table.merge(source, {
    on: 'source.id = target.id', whenMatched: [{ action: 'update' }],
  }), { deltaCode: 'INVALID_OPERATION', message: /multiple source rows/ });
  assert.equal((await table.latest()).version, 0n);
  assert.deepEqual(await (await table.latest()).read(), [{ id: 1, value: 2 }]);
  table = await table.merge(source, { on: 'source.id = target.id', whenMatched: [{ action: 'delete' }] });
  assert.deepEqual(await table.read(), []);
  table = await table.merge(source, { on: 'source.id = target.id', whenNotMatched: [{ action: 'insert' }] });
  assert.deepEqual(ordered(await table.read()), source);
});

test('validates clauses before writing and restricts aliases by clause type', async (t) => {
  const schema = struct(field('id'));
  const table = await createTable(await tempDirectory(t, 'delta-merge-validation-'), schema, { rows: [{ id: 1 }] });
  for (const options of [
    { on: 'source.id' },
    { on: 'source.id = target.id', whenMatched: [{ action: 'delete' }, { action: 'delete', condition: 'true' }] },
    { on: 'source.id = target.id', whenNotMatched: [{ action: 'insert', condition: 'target.id = 1' }] },
    { on: 'source.id = target.id', whenNotMatchedBySource: [{ action: 'update', set: { id: 'source.id' } }] },
    { on: 'source.id = target.id', whenMatched: [{ action: 'update', set: { missing: '1' } }] },
    { on: 'source.id = target.id', evolveSchema: true },
    { on: 'source.id = target.id', keys: ['id'] },
  ]) {
    await assert.rejects(table.merge([{ id: 1 }], options), { deltaCode: 'INVALID_ARGUMENT' });
  }
  assert.equal((await table.latest()).version, 0n);
});

test('preserves generated identities and change data during schema evolution', async (t) => {
  const identity = { ...field('id', 'long'), metadata: {
    'delta.identity.start': 1, 'delta.identity.step': 1, 'delta.identity.allowExplicitInsert': false,
  } };
  const target = struct(identity, field('value'));
  const source = struct(field('id', 'long'), field('value'), field('extra', 'string', true));
  let table = await createTable(await tempDirectory(t, 'delta-merge-identity-'), target, {
    changeDataFeed: true, rows: [{ value: 1 }],
  });
  table = await table.merge([{ id: 1n, value: 2, extra: 'new' }], {
    on: 'source.id = target.id', sourceSchema: source, evolveSchema: true,
    whenMatched: [{ action: 'update', set: { value: 'source.value', extra: 'source.extra' } }],
  });
  assert.deepEqual(await table.read(), [{ id: 1n, value: 2, extra: 'new' }]);
  assert.deepEqual((await Array.fromAsync(table.changes(1, 1))).map(({ id, value, extra, _change_type }) =>
    ({ id, value, extra, _change_type })).sort((a, b) => a.value - b.value), [
    { id: 1n, value: 1, extra: null, _change_type: 'update_preimage' },
    { id: 1n, value: 2, extra: 'new', _change_type: 'update_postimage' },
  ]);
});

test('keeps indexed composite joins consistent with expression evaluation', async (t) => {
  const schema = struct(field('id', 'integer', true), field('group', 'string'), field('value'));
  const rows = [{ id: null, group: 'a', value: 1 }, { id: 2, group: 'b', value: 2 }];
  const source = [{ id: null, group: 'a', value: 5 }, { id: 2, group: 'c', value: 6 }];
  const results = [];
  for (const on of ['target.id <=> source.id AND source.group = target.group',
    '(target.id <=> source.id) AND (source.group = target.group)']) {
    let table = await createTable(await tempDirectory(t, 'delta-merge-composite-'), schema, { rows });
    table = await table.merge(source, { on, whenMatched: [{ action: 'update' }], whenNotMatched: [{ action: 'insert' }] });
    results.push((await table.read()).toSorted((a, b) => a.group.localeCompare(b.group)));
  }
  assert.deepEqual(results[0], results[1]);
  const empty = await createTable(await tempDirectory(t, 'delta-merge-default-'), struct(field('id')));
  const inserted = await empty.merge([{ id: DEFAULT }], {
    on: 'source.id = target.id', whenNotMatched: [{ action: 'insert', values: { id: '1' } }],
  });
  assert.deepEqual(await inserted.read(), [{ id: 1 }]);
});

test('copies complex fields and evolves the schema only when requested', async (t) => {
  const target = struct(field('id'), field('details', struct(field('label', 'string'))), field('bytes', 'binary'));
  const source = struct(...target.fields, field('extra', 'string', true));
  let table = await createTable(await tempDirectory(t, 'delta-merge-evolution-'), target, {
    rows: [{ id: 1, details: { label: 'old' }, bytes: new Uint8Array([1]) }],
  });
  const rows = [{ id: 1, details: { label: 'new' }, bytes: new Uint8Array([2]), extra: 'added' }];
  await assert.rejects(table.merge([{ ...rows[0], details: { label: 2 } }], {
    on: 'source.id = target.id', sourceSchema: struct(field('id'), field('details', struct(field('label', 'integer'))),
      field('bytes', 'binary'), field('extra', 'string', true)),
    whenMatched: [{ action: 'update', set: { details: 'source.details' } }],
  }), { deltaCode: 'INVALID_ARGUMENT', message: /Incompatible Delta merge assignment/ });
  table = await table.merge(rows, {
    on: 'source.id = target.id', sourceSchema: source,
    whenMatched: [{ action: 'update', set: { details: 'source.details', bytes: 'source.bytes' } }],
  });
  assert.equal(table.schema.fields.length, 3);
  table = await table.merge(rows, {
    on: 'source.id = target.id', sourceSchema: source, evolveSchema: true,
    whenMatched: [{ action: 'update' }],
  });
  assert.deepEqual(await table.read(), rows);
});
