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

test('streams selected columns across file and batch boundaries with deletion vectors', async (t) => {
  const path = await tempDirectory(t, 'delta-stream-ranges-');
  const layout = { type: 'struct', fields: [...schema.fields, field('offset', 'long'), field('group', 'string')] };
  const rows = Array.from({ length: 9217 }, (_, id) => ({
    id, label: id % 7 ? 'keep' : null, offset: 9007199254740993n + BigInt(id), group: id < 5000 ? 'a' : 'b',
  }));
  let table = await createTable(path, layout, {
    rows, partitionBy: ['group'], deletionVectors: true, columnMapping: 'name',
  });
  table = await table.delete({ where: 'id % 17 = 0' });
  assert.ok(table.files().some(({ deletionVector }) => deletionVector));
  const options = { columns: ['offset', 'group', 'id'], where: 'label IS NOT NULL AND id >= 3', limit: 7103 };
  const expected = await table.read(options);
  const progress = [];
  const batches = await Array.fromAsync(table.scanColumnar({
    ...options, batchSize: 1501, onProgress: event => progress.push(event),
  }));
  assert.deepEqual(batches.map(b => b.rowCount), [1501, 1501, 1501, 1501, 1099]);
  assert.equal(progress.at(-1).rowsProcessed, options.limit);
  assert.equal(progress.at(-1).filesTotal, table.files().length);
  const actual = batches.flatMap(({ columns }) => {
    assert.deepEqual(Object.keys(columns), options.columns);
    assert.ok(columns.id instanceof Int32Array);
    assert.ok(columns.offset instanceof BigInt64Array);
    return Array.from(columns.id, (id, i) => ({ id, offset: columns.offset[i], group: columns.group[i] }));
  });
  assert.deepEqual(actual, expected);
  assert.deepEqual((await table.readColumnar(options)).columns.id, Int32Array.from(expected, row => row.id));
  const counts = await Array.fromAsync(table.scanColumnar({ columns: [], batchSize: 5000 }));
  assert.deepEqual(counts, [{ columns: {}, rowCount: 5000 }, { columns: {}, rowCount: 9217 - Math.ceil(9217 / 17) - 5000 }]);
});

test('streams mapped, newly added and callback-filtered columns and stops between batches', async (t) => {
  const path = await tempDirectory(t, 'delta-stream-evolution-');
  let table = await createTable(path, schema, {
    rows: [{ id: 1, label: null }, { id: 2, label: 'old' }], columnMapping: 'name',
  });
  table = await table.addColumns([field('extra', 'string', true)]);
  table = await table.append([{ id: 3, label: 'new', extra: 'added' }]);
  const batches = await Array.fromAsync(table.scanColumnar({ batchSize: 2, columns: ['extra'] }));
  assert.deepEqual(batches.map(b => b.columns.extra), [[null, null], ['added']]);
  const filtered = await Array.fromAsync(table.scanColumnar({ columns: ['extra'], where: row => row.id >= 2 }));
  assert.deepEqual(filtered, [{ columns: { extra: [null, 'added'] }, rowCount: 2 }]);
  assert.deepEqual(await Array.fromAsync(table.scanColumnar({ limit: 0 })), []);
  const controller = new AbortController();
  const scan = table.scanColumnar({ batchSize: 1, signal: controller.signal });
  const first = await scan.next();
  assert.deepEqual(first.value.columns.id, Int32Array.of(1));
  controller.abort(new Error('stop reading'));
  await assert.rejects(scan.next(), /stop reading/);
});
