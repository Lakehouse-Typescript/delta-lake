import assert from 'node:assert/strict';
import { readFile, readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, DEFAULT, openTable, UnsupportedDeltaFeatureError } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type, nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const struct = (...fields) => ({ type: 'struct', fields });

const directory = (t) => tempDirectory(t, 'delta-expressions-');

test('applies generated values and defaults before checking rows and publishing CDC', async (t) => {
  const path = await directory(t);
  const schema = struct(
    field('id', 'long', false), field('base', 'integer', false, { CURRENT_DEFAULT: 'CAST(5 AS INT)' }),
    field('total', 'integer', false, { 'delta.generationExpression': 'base * 2 + 1' }),
    field('hint', 'string', true, { CURRENT_DEFAULT: "'new'" }),
  );
  const id = 9007199254740993n;
  let table = await createTable(path, schema, {
    changeDataFeed: true, rows: [{ id }],
    constraints: { source: 'id >= 9007199254740993L AND (hint IS NULL OR length(hint) <= 3)' },
  });
  assert.ok(table.protocol.writerFeatures.includes('allowColumnDefaults'));
  assert.ok(table.protocol.writerFeatures.includes('generatedColumns'));
  assert.ok(table.protocol.writerFeatures.includes('checkConstraints'));
  assert.deepEqual(await table.read(), [{ id, base: 5, hint: 'new', total: 11 }]);
  await assert.rejects(table.append([{ id: id - 1n }]), /CHECK constraint failed/);
  await assert.rejects(table.append([{ id: id + 1n, total: 12 }]), /generated column does not match/);
  assert.equal((await table.latest()).version, 0n);
  table = await table.append([{ id: id + 1n, base: DEFAULT, hint: null }]);
  table = await table.update({ where: { op: 'eq', column: 'id', value: id }, values: { base: 7 } });
  table = await table.merge([{ id: id + 1n, base: 4 }, { id: id + 2n }], { keys: ['id'] });
  assert.deepEqual((await table.read()).sort((a, b) => a.id < b.id ? -1 : 1), [
    { id, base: 7, hint: 'new', total: 15 },
    { id: id + 1n, base: 4, hint: null, total: 9 },
    { id: id + 2n, base: 5, hint: 'new', total: 11 },
  ]);
  const changes = [];
  for await (const row of table.changes(2, 3)) {changes.push([row._change_type, row.id, row.total]);}
  assert.deepEqual(changes, [
    ['update_preimage', id, 11], ['update_postimage', id, 15],
    ['update_preimage', id + 1n, 11], ['update_postimage', id + 1n, 9], ['insert', id + 2n, 11],
  ]);
});

test('validates existing rows before adding CHECK and enforces it on columnar and large appends', async (t) => {
  const path = await directory(t);
  const old = await createTable(path, struct(field('id', 'integer', false), field('tag', 'string')), { rows: [{ id: 1 }] });
  await assert.rejects(old.addConstraint('bad', 'tag IN (\'one\', \'two\')'), /CHECK constraint failed/);
  assert.equal((await old.latest()).version, 0n);
  let table = await old.addConstraint('positive', 'id BETWEEN 1 AND 1000');
  assert.equal(table.protocol.minWriterVersion, 3);
  const incoming = Array.from({ length: 1001 }, (_, i) => ({ id: i + 1 }));
  const priorFiles = await readdir(path);
  await assert.rejects(table.append(incoming, { maxRowsPerFile: 32 }), /CHECK constraint failed/);
  await assert.rejects(table.append({ rowCount: 2, columns: { id: new Int32Array([2, -1]) } }), /CHECK constraint failed/);
  assert.deepEqual(await readdir(path), priorFiles);
  table = await table.setColumnDefault('tag', "'one'");
  table = await table.append({ rowCount: 2, columns: { id: new Int32Array([2, 3]) } });
  assert.deepEqual((await table.read()).sort((a, b) => a.id - b.id), [{ id: 1, tag: null }, { id: 2, tag: 'one' }, { id: 3, tag: 'one' }]);
  table = await table.dropConstraint('positive');
  table = await table.setColumnDefault('tag', null);
  table = await table.append([{ id: -1 }]);
  assert.deepEqual((await table.read()).find((row) => row.id === -1), { id: -1, tag: null });
});

test('reads external unsupported expressions and fails closed before appending', async (t) => {
  const path = await directory(t);
  await createTable(path, struct(field('id', 'integer', false)), { rows: [{ id: 1 }] });
  const commit = join(path, '_delta_log', '00000000000000000000.json');
  const actions = (await readFile(commit, 'utf8')).trim().split('\n').map(JSON.parse);
  actions.find(({ protocol }) => protocol).protocol.minWriterVersion = 3;
  actions.find(({ metaData }) => metaData).metaData.configuration['delta.constraints.other'] = 'my_unavailable_udf(id)';
  await writeFile(commit, actions.map(JSON.stringify).join('\n') + '\n');
  const table = await openTable(path);
  assert.deepEqual(await table.read(), [{ id: 1 }]);
  const priorFiles = await readdir(path);
  await assert.rejects(table.append([{ id: 2 }]), UnsupportedDeltaFeatureError);
  assert.deepEqual(await readdir(path), priorFiles);
  const dropped = await table.dropConstraint('other');
  assert.equal((await dropped.append([{ id: 2 }])).version, 2n);
});

test('CHECK and invariant timestamp casts use the write time zone', async t => {
  const expression = 'CAST(ts AS DATE) = d';
  const timeZone = 'America/Los_Angeles';
  const ts = '2024-01-02T01:00:00Z';
  for (const invariant of [false, true]) {
    const metadata = invariant ? { 'delta.invariants': JSON.stringify({ expression: { expression } }) } : {};
    const schema = struct(field('ts', 'timestamp'), field('d', 'date', true, metadata));
    const table = await createTable(await directory(t), schema, {
      timeZone, rows: [{ ts, d: '2024-01-01' }], ...(!invariant && { constraints: { day: expression } }),
    });
    await assert.rejects(table.append([{ ts, d: '2024-01-02' }], { timeZone }), /CHECK constraint failed/);
    assert.equal((await table.latest()).version, 0n);
  }
});
