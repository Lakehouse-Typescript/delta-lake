import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, openTable, s, VARIANT_NULL, variantScalarValue } from '../dist/index.js';
import { captureRows } from '../dist/write-input.js';
import { getRowTrackingValues, preserveRowTracking } from '../dist/writer-row-tracking.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = s.struct({ id: s.integer(), label: s.string() });
const rows = [{ id: 1, label: 'east' }, { id: 2, label: 'west' }];
const ordered = async table => (await table.read()).sort((a, b) => a.id - b.id);

test('a pending overwrite keeps its original filter, replacement and change images', async t => {
  const path = await tempDirectory(t, 'delta-overwrite-input-');
  const table = await createTable(path, schema, { rows, changeDataFeed: true });
  const options = { where: 'id = 1', retries: 1 };
  const replacement = { id: 1, label: 'north' };
  const pending = table.overwrite([replacement], options);
  delete options.where;
  replacement.id = 3;
  const result = await pending;
  assert.deepEqual(await ordered(await openTable(path)), [{ id: 1, label: 'north' }, rows[1]]);
  const changes = await Array.fromAsync(result.changes(1));
  assert.deepEqual(changes.map(row => [row.id, row.label, row._change_type]).sort(),
    [[1, 'east', 'delete'], [1, 'north', 'insert']]);
});

test('a selective overwrite reads its mode once, before the first refresh', async t => {
  const table = await createTable(await tempDirectory(t, 'delta-overwrite-mode-'), schema, { rows });
  class Selection {
    #where = 'id = 1';
    reads = 0;
    retries = 1;
    get where() { this.reads++; return this.#where; }
    reset() { this.#where = undefined; }
  }
  const selection = new Selection();
  const pending = table.overwrite([], selection);
  selection.reset();
  assert.deepEqual(await (await pending).read(), [rows[1]]);
  assert.equal(selection.reads, 1);
});

test('capturing rows retains private row tracking values and column descriptors', () => {
  const row = Object.create(null);
  const tracking = { rowId: 42n, rowCommitVersion: 3n };
  preserveRowTracking(row, tracking);
  Object.defineProperty(row, 'id', { value: 1 });
  const [copy] = captureRows([row]);
  tracking.rowId = 43n;
  assert.deepEqual(getRowTrackingValues(copy), { rowId: 42n, rowCommitVersion: 3n });
  assert.equal(copy.id, 1);
  assert.deepEqual(Object.keys(copy), []);
});

test('queued updates and deletes keep separate copies of a reused predicate', async t => {
  const table = await createTable(await tempDirectory(t, 'delta-queued-input-'), schema, { rows });
  const where = { op: 'and', predicates: [{ op: 'in', column: 'id', values: [1] }] };
  const values = { label: 'north' };
  const options = { where, retries: 1 };
  const update = table.update({ ...options, values });
  where.predicates[0].values[0] = 2;
  const remove = table.delete(options);
  where.predicates.length = 0;
  options.where = 'id = 1';
  values.label = 'south';
  const [updated, deleted] = await Promise.all([update, remove]);
  assert.deepEqual(await ordered(updated), [{ id: 1, label: 'north' }, rows[1]]);
  assert.deepEqual(await deleted.read(), [{ id: 1, label: 'north' }]);
});

test('key and SQL merges retain their source rows, keys and assignments during refresh', async t => {
  const table = await createTable(await tempDirectory(t, 'delta-merge-input-'), schema, { rows });
  const source = [{ id: 1, label: 'north' }];
  const keys = ['id'];
  const first = table.merge(source, { keys, retries: 1 });
  keys[0] = 'label';
  source[0].label = 'south';
  const keyed = await first;
  assert.deepEqual(await ordered(keyed), [{ id: 1, label: 'north' }, rows[1]]);
  const whenMatched = [{ action: 'update', set: { label: 'source.label' } }];
  const second = keyed.merge(source, { on: 'source.id = target.id', whenMatched, retries: 1 });
  whenMatched[0].set.label = 'target.label';
  source[0].id = 2;
  assert.deepEqual(await ordered(await second), [{ id: 1, label: 'south' }, rows[1]]);
});

test('creation, append and direct updates own nested records, dates, maps and visible bytes', async t => {
  const layout = s.struct({
    id: s.integer(), details: s.struct({ tags: s.array(s.string()) }),
    data: s.map(s.string(), s.binary()), instant: s.timestamp(), payload: s.variant(),
  });
  const amount = variantScalarValue({ type: 'decimal', unscaled: 1234n, scale: 2 });
  const make = id => ({
    id, details: { tags: ['one'] }, data: new Map([['item', Buffer.from([0, 1, 2]).subarray(1)]]),
    instant: new Date(1000), payload: { amount, values: [id] },
  });
  const expected = id => ({
    ...make(id), data: new Map([['item', Uint8Array.of(1, 2)]]), instant: 1_000_000n,
  });
  function reuse(row) {
    row.id = 99;
    row.details.tags[0] = 'changed';
    row.data.get('item').fill(0);
    row.data.clear();
    row.instant.setTime(2000);
    row.payload.values[0] = 0;
  }
  const row = make(1);
  const path = await tempDirectory(t, 'delta-nested-input-');
  const creating = createTable(path, layout, { rows: [row] });
  reuse(row);
  const table = await creating;
  assert.deepEqual(await table.read(), [expected(1)]);
  const next = make(2);
  const append = table.append([next]);
  reuse(next);
  const appended = await append;
  assert.deepEqual(await ordered(appended), [expected(1), expected(2)]);
  const patch = make(3);
  const update = appended.update({ where: 'id = 2', values: patch });
  reuse(patch);
  await update;
  assert.deepEqual(await ordered(await openTable(path)), [expected(1), expected(3)]);
});

test('columnar writes own nested Variant values and preserve the two null representations', async t => {
  const layout = s.struct({ id: s.integer(), payload: s.variant().nullable() });
  const table = await createTable(await tempDirectory(t, 'delta-variant-input-'), layout);
  const payload = [{ nested: [1] }, VARIANT_NULL, null];
  const pending = table.append({ rowCount: 3, columns: { id: Int32Array.of(1, 2, 3), payload } });
  payload[0].nested[0] = 9;
  const appended = await pending;
  assert.deepEqual(await ordered(appended), [
    { id: 1, payload: { nested: [1] } }, { id: 2, payload: VARIANT_NULL }, { id: 3, payload: null },
  ]);
});

test('an update callback can reuse binary storage across rows', async t => {
  const layout = s.struct({ id: s.integer(), data: s.binary() });
  const table = await createTable(await tempDirectory(t, 'delta-patch-input-'), layout, {
    rows: [1, 2].map(id => ({ id, data: Uint8Array.of(0) })), changeDataFeed: true,
  });
  const patch = { data: Uint8Array.of(0) };
  const updated = await table.update({ where: 'id > 0', values({ id }) {
    patch.data[0] = id;
    return patch;
  } });
  assert.deepEqual(await ordered(updated), [1, 2].map(id => ({ id, data: Uint8Array.of(id) })));
  const changes = await Array.fromAsync(updated.changes(1));
  assert.deepEqual(changes.map(row => row.data[0]), [0, 1, 0, 2]);
});

test('creation retains its schema and partition columns as a batch producer advances', async t => {
  const layout = s.struct({ id: s.integer(), label: s.string() });
  const partitionBy = ['label'];
  let started = false;
  async function* batches() {
    started = true;
    yield { rowCount: 2, columns: { id: [1, 2], label: ['east', 'west'] } };
  }
  const pending = createTable(await tempDirectory(t, 'delta-create-input-'), layout, {
    partitionBy, batches: batches(),
  });
  assert.equal(started, false);
  partitionBy.length = 0;
  layout.fields[0].name = 'reused';
  const table = await pending;
  assert.deepEqual(table.metadata.partitionColumns, ['label']);
  assert.deepEqual(await ordered(table), rows);
});

test('pending writes keep live cancellation and defer row getters until normalization', async t => {
  const table = await createTable(await tempDirectory(t, 'delta-lazy-input-'), schema, { rows });
  const controller = new AbortController();
  const options = { where: 'id = 2', retries: 1, signal: controller.signal };
  const pending = table.delete(options);
  delete options.signal;
  const reason = new Error('cancel pending delete');
  controller.abort(reason);
  await assert.rejects(pending, error => error === reason);
  let reads = 0;
  const source = { get id() { reads++; return 3; }, label: 'new' };
  const append = table.append([source]);
  assert.equal(reads, 0);
  await append;
  assert.equal(reads, 1);
});
