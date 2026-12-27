import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { test } from 'node:test';
import { runInNewContext } from 'node:vm';
import { openTable as openBrowserTable } from '../dist/browser.js';
import { createTable, FileStorage, openTable, s } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const invalid = { deltaCode: 'INVALID_ARGUMENT' };
const schema = s.struct({ id: s.integer(), region: s.string() });
const rows = [{ id: 1, region: 'east' }, { id: 2, region: 'west' }];

test('rejects nested asynchronous inputs before a write can lose data or leak rejections', async t => {
  const path = await tempDirectory(t, 'delta-nested-promises-');
  const layout = s.struct({
    id: s.integer(), counts: s.map(s.string(), s.integer()).nullable(), payload: s.variant().nullable(),
  });
  const failed = () => Promise.reject(new Error('input failed'));
  const values = Array.from({ length: 255 }, (_, id) => ({ id }));
  await assert.rejects(createTable(path, layout, { rows: [...values, { id: failed() }] }), invalid);
  const table = await createTable(path, layout, { rows: [{ id: 1 }] });
  const foreign = runInNewContext('Promise.resolve({ item: 1 })');
  await assert.rejects(table.append([{ id: 2, counts: foreign }]), invalid);
  await assert.rejects(table.append([failed(), failed()]), invalid);
  await assert.rejects(table.append([{ id: 2, counts: new Map([['key', failed()]]), payload: [failed()] }]), invalid);
  await assert.rejects(table.overwrite({ rowCount: 1, columns: { id: [failed()], payload: [{ nested: failed() }] } }), invalid);
  await assert.rejects(table.update({ where: 'id = 1', values: { id: failed() }, retries: 1 }), invalid);
  await assert.rejects(table.update({ where: 'id = 1', values: () => ({ payload: { x: failed(), y: failed() } }) }), invalid);
  await assert.rejects(table.appendBatches([{ rowCount: 1, columns: { id: { length: 1, get: failed } } }]), invalid);
  const current = await openTable(path);
  assert.equal(current.version, 0n);
  assert.deepEqual(await current.read(), [{ id: 1, counts: null, payload: null }]);
});

test('rejects unresolved rows and observes rejected promises before retry or storage work', async t => {
  const path = await tempDirectory(t, 'delta-row-promises-');
  const layout = s.struct({ id: s.integer().nullable() });
  const table = await createTable(path, layout, { rows: [{ id: 1 }] });
  const pending = Promise.resolve({ id: 2 });
  const failed = () => Promise.reject(new Error('upstream failure'));
  await assert.rejects(table.append([pending]), invalid);
  await assert.rejects(table.overwrite([pending]), invalid);
  await assert.rejects(table.overwrite(Array(256).fill(pending)), invalid);
  await assert.rejects(table.merge([pending], { keys: ['id'] }), invalid);
  await assert.rejects(table.merge([pending], {
    on: 'source.id = target.id', whenNotMatchedBySource: [{ action: 'delete' }],
  }), invalid);
  await assert.rejects(table.update({ where: 'id = 1', values: failed(), retries: 1 }), invalid);
  await assert.rejects(table.update({ where: 'id = 1', values: () => ({ id: failed() }) }), invalid);
  await assert.rejects(table.read({ where: failed() }), invalid);
  await assert.rejects(table.delete({ where: failed(), retries: 1 }), invalid);
  await assert.rejects(table.overwrite([], { where: failed(), retries: 1 }), invalid);
  const current = await openTable(path);
  assert.equal(current.version, 0n);
  assert.deepEqual(await current.read(), [{ id: 1 }]);
});

test('requires synchronous boolean filters on every read and rewrite path', async t => {
  const path = await tempDirectory(t, 'delta-filter-contract-');
  const table = await createTable(path, schema, { rows, changeDataFeed: true, deletionVectors: true });
  const browser = await openBrowserTable(new FileStorage(path));
  for (const where of [async () => false, () => Promise.reject(new Error('async failure')), () => 1, () => undefined]) {
    await assert.rejects(table.read({ where }), invalid);
    await assert.rejects(browser.read({ where }), invalid);
    await assert.rejects(table.readColumnar({ where }), invalid);
    await assert.rejects(table.delete({ where }), invalid);
    await assert.rejects(table.update({ where, values: { region: 'new' } }), invalid);
    await assert.rejects(table.overwrite([], { where }), invalid);
    await assert.rejects(table.overwrite(rows, { where }), invalid);
  }
  for (const where of [false, 0, null, { op: 'not' }, { op: 'and', predicates: [null] },
    { op: 'or' }, { op: 'in', column: 'id' }, { op: 'in', column: 'id', values: Array(1) }]) {
    await assert.rejects(table.read({ where }), invalid);
  }
  assert.equal((await openTable(path)).version, 0n);
});

test('discards staged rewrites if a later callback returns an invalid patch', async t => {
  const path = await tempDirectory(t, 'delta-update-contract-');
  const table = await createTable(path, schema, { rows, changeDataFeed: true, maxRowsPerFile: 1 });
  const files = async () => (await readdir(path, { recursive: true })).filter(name => name.endsWith('.parquet')).sort();
  const before = await files();
  for (const bad of [null, undefined, false, [], new Map(), Promise.resolve({ id: 7 })]) {
    let count = 0;
    const values = () => ++count === 1 ? { id: 9 } : bad;
    await assert.rejects(table.update({ where: () => true, values, maxRowsPerFile: 1 }), invalid);
    assert.equal(count, 2);
  }
  await assert.rejects(table.update({ where: 'id = 1', values: async () => {throw new Error('failed');} }), invalid);
  await assert.rejects(table.update({ where: 'id = 1', values: Promise.resolve({ id: 9 }) }), invalid);
  await assert.rejects(table.update(), invalid);
  await assert.rejects(table.delete(), invalid);
  assert.deepEqual(await files(), before);
  assert.equal((await openTable(path)).version, 0n);
});

test('callback edits stay separate from results, retained rows and change images', async t => {
  const path = await tempDirectory(t, 'delta-callback-rows-');
  const layout = s.struct({
    id: s.integer(), tags: s.array(s.string()), details: s.struct({ region: s.string() }),
    counts: s.map(s.string(), s.integer()), data: s.binary(), payload: s.variant(),
  });
  const original = rows.map(({ id, region }) => ({
    id, tags: [region], details: { region }, counts: new Map([['a', id]]), data: Uint8Array.of(id), payload: { region },
  }));
  const table = await createTable(path, layout, { rows: original, changeDataFeed: true });
  function edit(row) {
    row.id = 100;
    row.tags.push('other');
    row.details.region = 'other';
    row.counts.clear();
    row.data.fill(0);
    row.payload.region = 'other';
  }
  const where = row => {const match = row.id === 2; edit(row); return match;};
  assert.deepEqual(await table.read({ where }), [original[1]]);
  const updated = await table.update({ where, values(row) {
    assert.deepEqual(row, original[1]);
    edit(row);
    return { id: 3 };
  } });
  const after = { ...original[1], id: 3 };
  assert.deepEqual(await updated.read(), [original[0], after]);
  const changes = await Array.fromAsync(updated.changes(1));
  const images = changes.map(({ _change_type, _commit_timestamp, _commit_version, ...row }) => [_change_type, row]);
  assert.deepEqual(images, [['update_preimage', original[1]], ['update_postimage', after]]);
  const deleted = await updated.delete({ where: row => {const match = row.id === 3; edit(row); return match;} });
  assert.deepEqual(await deleted.read(), [original[0]]);
});

test('invalid overwrite modes preserve every partition for rows and columns', async t => {
  const path = await tempDirectory(t, 'delta-overwrite-modes-');
  const table = await createTable(path, schema, { rows, partitionBy: ['region'] });
  const columns = { rowCount: 1, columns: { id: [3], region: ['east'] } };
  for (const input of [[], [rows[0]], columns]) {
    for (const options of [{ dynamicPartitions: 'true' }, { dynamicPartitions: 1 }, { dynamicPartitions: null },
      { schema: null }, { schema: false }, { where: null }, { where: false }]) {
      await assert.rejects(table.overwrite(input, options), invalid);
    }
  }
  assert.equal((await openTable(path)).version, 0n);
  const current = await table.overwrite(columns, { dynamicPartitions: true });
  assert.deepEqual((await current.read()).sort((a, b) => a.id - b.id), [rows[1], { id: 3, region: 'east' }]);
});
