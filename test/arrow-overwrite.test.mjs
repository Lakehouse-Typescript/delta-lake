import assert from 'node:assert/strict';
import { test } from 'node:test';
import { recordBatchFromArrays, vectorFromArray } from 'arrow-typescript';
import { createTable, openTable, s } from 'delta-typescript';
import { tempDirectory } from './temp-directory.mjs';

const layout = s.struct({ warehouse: s.string(), sku: s.long(), note: s.string().nullable() });
const previous = [{ warehouse: 'east', sku: 5n, note: 'original' }];
const options = { partitionBy: ['warehouse'], changeDataFeed: true, rows: previous };
const stock = (names, skus) => recordBatchFromArrays({
  sku: vectorFromArray(skus, 'int64'),
  warehouse: vectorFromArray(names, 'utf8'),
});
const bySku = (a, b) => Number(a.sku - b.sku);

test('Arrow replacement commits slices from a single pass with matching change images', async t => {
  const path = await tempDirectory(t, 'delta-stock-');
  const table = await createTable(path, layout, options);
  const batch = stock(['skip', '東口', 'west/7', 'A\0B'], [0n, -(1n << 63n), 9007199254740993n, (1n << 63n) - 1n]);
  let starts = 0;
  async function* source() {
    starts++;
    yield batch.slice(1, 3);
    yield batch.slice(3, 4);
  }
  const result = await table.overwriteArrowBatches(source(), { maxRowsPerFile: 1, maxActivePartitions: 1 });
  const expected = [
    { warehouse: '東口', sku: -(1n << 63n), note: null },
    { warehouse: 'west/7', sku: 9007199254740993n, note: null },
    { warehouse: 'A\0B', sku: (1n << 63n) - 1n, note: null },
  ];
  assert.equal(starts, 1);
  assert.equal(result.version, 1n);
  assert.deepEqual(await table.read(), previous);
  assert.deepEqual((await (await openTable(path)).read()).sort(bySku), expected);
  const feed = await Array.fromAsync(result.changes(1, 1));
  assert.equal(feed.length, expected.length + previous.length);
  for (const [kind, rows] of [['insert', expected], ['delete', previous]]) {
    const images = feed.filter(r => r._change_type === kind);
    assert.deepEqual(images.map(({ warehouse, sku, note }) => ({ warehouse, sku, note })).sort(bySku), rows);
  }
  const cleared = await result.overwriteArrowBatches([]);
  assert.deepEqual(await cleared.read(), []);
  assert.deepEqual((await Array.fromAsync(cleared.changes(2, 2))).map(r => r._change_type), ['delete', 'delete', 'delete']);
});

test('a late invalid batch closes the producer and keeps the published snapshot', async t => {
  const path = await tempDirectory(t, 'delta-stock-interrupted-');
  const table = await createTable(path, layout, options);
  let closed = false;
  function* input() {
    try {
      yield stock(['west'], [1n]);
      yield recordBatchFromArrays({ sku: vectorFromArray([2], 'int32') });
    } finally { closed = true; }
  }
  await assert.rejects(table.overwriteArrowBatches(input(), { maxRowsPerFile: 1 }), { deltaCode: 'INVALID_ARGUMENT' });
  assert.equal(closed, true);
  const latest = await openTable(path);
  assert.equal(latest.version, 0n);
  assert.deepEqual(await latest.read(), previous);
});

test('replacement checks its input, options and cancellation before opening a producer', async t => {
  const path = await tempDirectory(t, 'delta-stock-guard-');
  const table = await createTable(path, layout, options);
  const invalid = { deltaCode: 'INVALID_ARGUMENT' };
  let starts = 0;
  function* input() { starts++; yield stock(['test'], [1n]); }
  for (const missing of [undefined, null, 0, false, {}, '']) {
    await assert.rejects(table.overwriteArrowBatches(missing), invalid);
  }
  for (const mode of [{ where: 'sku = 1' }, { partitionBy: [] }, { sourceSchema: layout }, { retries: 1 }]) {
    await assert.rejects(table.overwriteArrowBatches(input(), mode), invalid);
  }
  await assert.rejects(table.overwriteArrowBatches(input(), { signal: AbortSignal.abort() }), { name: 'AbortError' });
  assert.equal(starts, 0);
  assert.equal((await table.latest()).version, 0n);
});
