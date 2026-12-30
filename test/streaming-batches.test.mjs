import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { test } from 'node:test';
import { createTable, DeltaCommitOutcomeUnknownError, FileStorage, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type = 'integer', nullable = false) => ({ name, type, nullable, metadata: {} });
const schema = { type: 'struct', fields: [field('id'), field('label', 'string', true)] };
const batch = (...ids) => ({ rowCount: ids.length, columns: { id: Int32Array.from(ids), label: ids.map((id) => `row-${id}`) } });
const sorted = (rows) => rows.toSorted((a, b) => a.id - b.id);

test('a source schema cannot bypass stream consumption and advance a transaction', async t => {
  const path = await tempDirectory(t, 'delta-stream-schema-');
  const table = await createTable(path, schema, { changeDataFeed: true });
  const transaction = { appId: 'orders-0', version: 42n };
  const options = { sourceSchema: schema, transaction };
  let starts = 0;
  function* input() {starts++; yield batch(1, 2);}
  async function* arrow() {starts++; yield* table.scanArrow();}

  await assert.rejects(table.appendBatches(input(), options), { deltaCode: 'INVALID_ARGUMENT' });
  await assert.rejects(table.appendArrowBatches(arrow(), options), { deltaCode: 'INVALID_ARGUMENT' });
  assert.equal(starts, 0);
  const reopened = await openTable(path);
  assert.equal(reopened.version, 0n);
  assert.equal(reopened.transactionVersion(transaction.appId), undefined);

  const written = await reopened.appendBatches(input(), { transaction });
  const replay = await reopened.appendBatches(input(), { transaction });
  assert.equal(starts, 1);
  assert.equal(replay.version, 1n);
  assert.equal(written.transactionVersion(transaction.appId), 42n);
  assert.deepEqual((await replay.read()).map(row => row.id), [1, 2]);
});

test('streaming overwrites reject incompatible write modes before replacing any partition', async t => {
  const path = await tempDirectory(t, 'delta-stream-modes-');
  const rows = [{ id: 1, label: 'keep' }, { id: 2, label: 'row-2' }];
  const table = await createTable(path, schema, { rows, partitionBy: ['label'], changeDataFeed: true });
  let starts = 0;
  function* input() {starts++; yield batch(2);}
  for (const options of [
    { where: "label = 'row-2'" }, { dynamicPartitions: true }, { schema }, { partitionBy: ['id'] },
    { sourceSchema: schema }, { transaction: { appId: 'orders', version: 1 } }, { retries: 1 },
  ]) {
    await assert.rejects(table.overwriteBatches(input(), options), { deltaCode: 'INVALID_ARGUMENT' });
  }
  assert.equal(starts, 0);
  const reopened = await openTable(path);
  assert.equal(reopened.version, 0n);
  assert.deepEqual(sorted(await reopened.read()), rows);
});

test('missing input cannot clear a table or record a transaction, but an explicit empty stream can', async t => {
  const path = await tempDirectory(t, 'delta-stream-missing-');
  const transaction = { appId: 'orders', version: 1 };
  const invalid = { deltaCode: 'INVALID_ARGUMENT' };
  await assert.rejects(createTable(path, schema, { batches: null, transaction }), invalid);
  const rows = [{ id: 1, label: 'keep' }];
  const table = await createTable(path, schema, { rows, changeDataFeed: true });
  await assert.rejects(table.append(undefined, { transaction }), invalid);
  for (const missing of [undefined, null, false, 0, '', {}]) {
    await assert.rejects(table.appendBatches(missing, { transaction }), invalid);
    await assert.rejects(table.appendArrowBatches(missing, { transaction }), invalid);
    await assert.rejects(table.overwriteBatches(missing), invalid);
  }
  const reopened = await openTable(path);
  assert.equal(reopened.version, 0n);
  assert.equal(reopened.transactionVersion(transaction.appId), undefined);
  assert.deepEqual(await reopened.read(), rows);

  const marked = await reopened.appendBatches([], { transaction });
  assert.equal(marked.transactionVersion(transaction.appId), 1n);
  const emptied = await marked.overwriteBatches([]);
  assert.deepEqual(await emptied.read(), []);
  assert.deepEqual((await Array.fromAsync(emptied.changes(2, 2))).map(r => r._change_type), ['delete']);
});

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
  await assert.rejects(table.appendBatches(input(), { retries: 0 }), { deltaCode: 'COMMIT_CONFLICT' });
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

test('coalesces borrowed vectors across batches, limits partitions and splits oversized inputs', async t => {
  const path = await tempDirectory(t, 'delta-coalesce-');
  const table = await createTable(path, schema, { partitionBy: ['label'] });
  const vector = new Int32Array(4);
  function* inputs() {
    for (let i = 0; i < 3; i++) {
      vector.set([4*i, 4*i+1, 4*i+2, 4*i+3]);
      yield { rowCount: 4, columns: { label: ['a', 'b', 'a', 'b'], id: { length: 4, get: index => vector[index] } } };
    }
    vector.fill(-1);
  }
  const written = await table.appendBatches(inputs(), { maxRowsPerFile: 5 });
  assert.equal(written.files().length, 4);
  assert.deepEqual(sorted(await written.read()).map(r => r.id), Array.from({ length: 12 }, (_, i) => i));
  const replaced = await written.overwriteBatches(inputs(), { maxActivePartitions: 1 });
  assert.equal(replaced.files().length, 12);
  assert.equal((await replaced.overwriteBatches([])).files().length, 0);
  for (const option of ['maxActivePartitions', 'targetFileSizeBytes', 'maxBufferedBytes']) {
    await assert.rejects((await table.latest()).appendBatches([batch(0)], { [option]: 0 }), { deltaCode: 'INVALID_ARGUMENT' });
  }
});

test('reuses fully staged files after conflict and reassigns row IDs with change data intact', async t => {
  const table = await createTable(await tempDirectory(t, 'delta-staged-'), schema, { changeDataFeed: true, rowTracking: true });
  const retries = [];
  let starts = 0;
  async function* input() {
    starts++;
    yield batch(1);
    await table.append([{ id: 2, label: 'other' }]);
    yield batch(3);
  }
  const latest = await table.appendBatches(input(), { onRetry: event => retries.push(event) });
  assert.equal(starts, 1);
  assert.equal(retries[0].reusedFiles, 2);
  assert.deepEqual(sorted(await latest.read()).map(r => r.id), [1, 2, 3]);
  assert.deepEqual(sorted(await Array.fromAsync(latest.changes(2, 2))).map(r => r.id), [1, 3]);
  const next = await latest.overwriteBatches([batch(4)]);
  const changes = await Array.fromAsync(next.changes(3, 3));
  assert.deepEqual(sorted(changes).map(r => r._change_type), ['delete', 'delete', 'delete', 'insert']);
});

test('creates a single streaming commit and cleans up staged files on source failure', async t => {
  const path = await tempDirectory(t, 'delta-create-stream-');
  async function* broken() {yield batch(1, 2, 3); throw new Error('broken input');}
  await assert.rejects(createTable(path, schema, { batches: broken(), maxRowsPerFile: 1 }), /broken input/);
  assert.deepEqual((await readdir(path)).filter(f => f.endsWith('.parquet')), []);
  const transaction = { appId: 'source', version: 3n };
  const table = await createTable(path, schema, { batches: [batch(1), batch(2)], transaction });
  assert.equal(table.version, 0n);
  assert.equal(table.files().length, 1);
  assert.equal((await table.appendBatches(broken(), { transaction })).version, 0n);
  const split = await table.appendBatches([batch(3, 4, 5)], { maxBufferedBytes: 1 });
  assert.equal(split.files().length, 4);
});

test('preserves generated values, omitted defaults and borrowed nested binary values', async t => {
  const path = await tempDirectory(t, 'delta-stream-defaults-');
  const layout = { type: 'struct', fields: [
    field('id'), { ...field('total'), metadata: { 'delta.generationExpression': 'id * 2' } },
    { ...field('label', 'string', true), metadata: { CURRENT_DEFAULT: "'default'" } },
    field('values', { type: 'array', elementType: 'binary', containsNull: false }),
  ] };
  const table = await createTable(path, layout, { changeDataFeed: true });
  const bytes = new Uint8Array(1);
  function* input() {
    for (let i = 0; i < 4; i++) {
      bytes[0] = i;
      yield {rowCount: 1, columns: {id: [i], values: [[bytes]], ...(i === 3 && {label: [null]})}};
    }
    bytes.fill(99);
  }
  const latest = await table.appendBatches(input());
  assert.deepEqual(sorted(await latest.read()), Array.from({length: 4}, (_, id) => ({
    id, total: id * 2, label: id === 3 ? null : 'default', values: [Uint8Array.of(id)],
  })));
  assert.equal((await Array.fromAsync(latest.changes(1, 1))).length, 4);
});

test('releases retained files on incompatible refresh, transaction replay and retry cancellation', async t => {
  for (const cause of ['definition', 'transaction', 'cancel']) {
    const path = await tempDirectory(t, 'delta-stream-refresh-');
    const table = await createTable(path, schema);
    const controller = new AbortController();
    const transaction = { appId: 'writer', version: 1n };
    let reads = 0;
    async function* input() {
      reads++;
      yield batch(1);
      if (cause === 'definition') {await table.addColumns([field('extra', 'string', true)]);}
      else {await table.append([{id: 2, label: 'other'}], cause === 'transaction' ? {transaction} : {});}
    }
    const pending = table.appendBatches(input(), {
      transaction, signal: controller.signal,
      onRetry: () => {if (cause === 'cancel') {controller.abort(new Error('cancel retry'));}},
    });
    if (cause === 'transaction') {assert.equal((await pending).version, 1n);}
    else {await assert.rejects(pending, cause === 'cancel' ? /cancel retry/ : {deltaCode: 'COMMIT_CONFLICT'});}
    assert.equal(reads, 1);
    const latest = await openTable(path);
    assert.deepEqual((await readdir(path)).filter(name => name.startsWith('part-')).sort(), latest.files().map(file => file.path).sort());
    assert.equal(latest.version, 1n);
  }
});

test('recognizes a transaction won by a writer that also adds a nullable column', async t => {
  const path = await tempDirectory(t, 'delta-stream-evolved-');
  const table = await createTable(path, schema);
  const transaction = { appId: 'loader', version: 9n };
  const sourceSchema = { type: 'struct', fields: [...schema.fields, field('extra', 'string', true)] };
  let starts = 0;
  async function* input() {
    starts++;
    yield batch(1);
    await table.append([{ id: 1, label: 'row-1', extra: 'winner' }], { transaction, sourceSchema });
  }
  const retries = [];
  const result = await table.appendBatches(input(), { transaction, onRetry: event => retries.push(event) });
  assert.equal(starts, 1);
  assert.equal(result.version, 1n);
  assert.deepEqual(retries.map(({ transactionSkipped, reusedFiles }) => [transactionSkipped, reusedFiles]), [[true, 0]]);
  assert.deepEqual(await result.read(), [{ id: 1, label: 'row-1', extra: 'winner' }]);
  assert.deepEqual((await readdir(path)).filter(name => name.startsWith('part-')), result.files().map(file => file.path));
});

test('keeps rebased files when the winning commit response is lost', async t => {
  const path = await tempDirectory(t, 'delta-stream-unknown-');
  class UncertainStorage extends FileStorage {
    async create(key, bytes) {
      const result = await super.create(key, bytes);
      if (key === '_delta_log/00000000000000000002.json') {throw new Error('response lost');}
      return result;
    }
  }
  const table = await createTable(new UncertainStorage(path), schema);
  let reads = 0;
  async function* input() {
    reads++;
    yield batch(1);
    await table.append([{id: 2, label: 'other'}]);
  }
  const transaction = {appId: 'load', version: 1n};
  await assert.rejects(table.appendBatches(input(), {transaction}), DeltaCommitOutcomeUnknownError);
  const latest = await table.appendBatches(input(), {transaction});
  assert.equal(reads, 1);
  assert.equal(latest.version, 2n);
  assert.deepEqual(sorted(await latest.read()).map(r => r.id), [1, 2]);
});

test('clustered runs keep partition values and omission masks across budget flushes', async t => {
  const root = await tempDirectory(t, 'delta-stream-runs-');
  const labels = ['A\0B', 'A\0B', 'A\0B', null, null, 'é', 'e\u0301', 'é', '7', '7', '7'];
  const segments = [
    { rowCount: 4, columns: { id: [0, 1, 2, 3], label: labels.slice(0, 4) } },
    { rowCount: 1, columns: { id: [4] } },
    { rowCount: 6, columns: { id: [5, 6, 7, 8, 9, 10], label: labels.slice(5) } },
  ];
  const table = await createTable(root, schema, { partitionBy: ['label'] });
  for (const capacity of [1, 2, 16]) {
    const next = await (await table.latest()).overwriteBatches(segments, {
      maxActivePartitions: capacity, maxRowsPerFile: 2, maxBufferedBytes: 171,
    });
    assert.deepEqual(sorted(await next.read()), labels.map((label, id) => ({ id, label })));
  }
});

test('interleaved partitions keep exact names across cache limits and schema reordering', async t => {
  const root = await tempDirectory(t, 'delta-many-labels-');
  const table = await createTable(root, schema, { partitionBy: ['label'] });
  const names = ['toString', '__proto__', 'x'.repeat(129), null, 'e\u0301', 'é',
    ...Array.from({ length: 66 }, (_, i) => 'warehouse ' + i)];
  const label = [...names, ...names.toReversed(), ...names];
  const id = label.map((_, i) => i);
  const columns = { label: ['__proto__', 'toString', null], id: [label.length, label.length + 1, label.length + 2] };
  await table.appendBatches([{ columns: { id, label }, rowCount: id.length }, { columns, rowCount: 3 }],
    { maxActivePartitions: 23, maxRowsPerFile: 2 });
  const reopened = await openTable(root);
  assert.deepEqual(sorted(await reopened.read()), [...label, ...columns.label].map((label, id) => ({ id, label })));
});
