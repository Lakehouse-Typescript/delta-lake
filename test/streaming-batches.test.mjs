import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { test } from 'node:test';
import { createTable, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type = 'integer', nullable = false) => ({ name, type, nullable, metadata: {} });
const schema = { type: 'struct', fields: [field('id'), field('label', 'string', true)] };
const batch = (...ids) => ({ rowCount: ids.length, columns: { id: Int32Array.from(ids), label: ids.map((id) => `row-${id}`) } });
const sorted = (rows) => rows.toSorted((a, b) => a.id - b.id);

test('streams bounded columnar batches into one commit with change data and metrics', async (t) => {
  const path = await tempDirectory(t, 'delta-stream-');
  let table = await createTable(path, schema, { changeDataFeed: true, rowTracking: true });
  async function* input() {yield batch(1, 2); yield batch(); yield batch(3);}
  table = await table.appendBatches(input(), { maxRowsPerFile: 1, transaction: { appId: 'stream', version: 1 } });
  assert.equal(table.version, 1n);
  assert.deepEqual(await table.operationMetrics(), {
    addedFiles: 3, removedFiles: 0, outputRows: 3, outputBytes: (await table.operationMetrics()).outputBytes, insertedRows: 3,
  });
  assert.deepEqual((await Array.fromAsync(table.changes(1, 1))).map(({ id, _change_type }) => [id, _change_type]).sort(), [
    [1, 'insert'], [2, 'insert'], [3, 'insert'],
  ]);
  const batches = await Array.fromAsync(table.scanColumnar({ columns: ['id'], where: 'id >= 2', batchSize: 1 }));
  assert.equal(batches.length, 2);
  assert.deepEqual(batches.flatMap(({ columns }) => Array.from(columns.id)).sort(), [2, 3]);
  assert.ok(batches.every(({ rowCount }) => rowCount === 1));
  const tracked = await Array.fromAsync(table.scanColumnar({ columns: ['id'], includeRowTracking: true, limit: 1 }));
  assert.equal(tracked[0].columns._metadata[0].row_commit_version, 1n);
  const reopened = await openTable(path);
  assert.deepEqual(await reopened.operationMetrics(), await table.operationMetrics());
  let consumed = false;
  async function* duplicate() {consumed = true; yield batch(99);}
  const skipped = await reopened.appendBatches(duplicate(), { transaction: { appId: 'stream', version: 1 } });
  assert.equal(skipped.version, 1n);
  assert.equal(consumed, false);
});

test('cleans staged files when a stream fails or is aborted', async (t) => {
  const path = await tempDirectory(t, 'delta-stream-failure-');
  const table = await createTable(path, schema, { rows: [{ id: 0, label: 'initial' }] });
  const files = async () => (await readdir(path)).filter((name) => name.startsWith('part-')).sort();
  const before = await files();
  let closed = false;
  async function* broken() {
    try {yield batch(1); throw new Error('stream failed');} finally {closed = true;}
  }
  await assert.rejects(table.appendBatches(broken()), /stream failed/);
  assert.equal(closed, true);
  assert.deepEqual(await files(), before);
  const controller = new AbortController();
  async function* aborted() {yield batch(2); controller.abort(new Error('cancelled')); yield batch(3);}
  await assert.rejects(table.appendBatches(aborted(), { signal: controller.signal }), /cancelled/);
  assert.deepEqual(await files(), before);
  assert.equal((await table.latest()).version, 0n);
  await assert.rejects(Array.fromAsync(table.scanColumnar({ batchSize: 0 })), { deltaCode: 'INVALID_ARGUMENT' });
  assert.strictEqual(await table.appendBatches([batch()]), table);
});

test('reports a conflict without replaying a one-shot stream', async (t) => {
  const table = await createTable(await tempDirectory(t, 'delta-stream-conflict-'), schema);
  let starts = 0;
  async function* input() {
    starts++;
    yield batch(1);
    await table.append([{ id: 2, label: 'other' }]);
    yield batch(3);
  }
  await assert.rejects(table.appendBatches(input()), { deltaCode: 'COMMIT_CONFLICT' });
  assert.equal(starts, 1);
  assert.deepEqual(await (await table.latest()).read(), [{ id: 2, label: 'other' }]);
});

test('records logical mutations separately from rewritten output', async (t) => {
  const path = await tempDirectory(t, 'delta-metrics-');
  let table = await createTable(path, schema, { rows: [1, 2, 3, 4].map((id) => ({ id, label: 'old' })), maxRowsPerFile: 1 });
  table = await table.update({ where: 'id = 2', values: { label: 'new' } });
  const update = await table.operationMetrics();
  assert.equal(update.updatedRows, 1);
  assert.equal(update.outputRows, 1);
  assert.equal(update.addedFiles, 1);
  assert.equal(update.removedFiles, 1);
  table = await table.delete({ where: 'id = 3' });
  assert.equal((await table.operationMetrics()).deletedRows, 1);
  assert.equal((await table.operationMetrics()).outputRows, 0);
  table = await table.merge([{ id: 1, label: 'changed' }, { id: 5, label: 'added' }], {
    on: 'source.id = target.id', whenMatched: [{ action: 'update' }], whenNotMatched: [{ action: 'insert' }],
  });
  const merge = await table.operationMetrics();
  assert.equal(merge.sourceRows, 2);
  assert.equal(merge.insertedRows, 1);
  assert.equal(merge.updatedRows, 1);
  assert.equal(merge.deletedRows, 0);
  assert.deepEqual(await (await openTable(path)).operationMetrics(1), update);
  await assert.rejects(table.operationMetrics(99), { deltaCode: 'VERSION_ERROR' });
  assert.deepEqual(sorted(await table.read()).map(({ id }) => id), [1, 2, 4, 5]);
});
