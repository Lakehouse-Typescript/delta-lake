import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SqlSession } from 'iceberg-sql';
import { DeltaTable, s } from '../dist/index.js';
import { deltaSource } from '../dist/sql.js';
import { tempDirectory } from './temp-directory.mjs';

test('streams projected Delta SQL batches from a pinned snapshot', async (t) => {
  const path = await tempDirectory(t, 'delta-sql-');
  const empty = await DeltaTable.create(path, s.struct({
    id: s.long(),
    amount: s.decimal(28, 4).nullable(),
    day: s.date(),
    time: s.timestamp(),
    local: s.timestampNtz(),
    context: s.struct({ tags: s.array(s.string().nullable()) }),
    bytes: s.binary(),
    labels: s.map(s.string(), s.long().nullable()),
  }));
  const exact = 9_007_199_254_740_993n;
  const event = {
    id: exact, amount: '12345678901234567890.1200', day: '1969-12-31',
    time: -1n, local: 123n, context: { tags: ['delta', null] },
    bytes: Uint8Array.of(1, 2), labels: new Map([['one', 2n], ['two', null]]),
  };
  const snapshot = await empty.append([event, { ...event, id: exact + 1n, amount: null }]);
  const provider = deltaSource(snapshot, { batchSize: 1 });
  const selected = ['amount', 'id', 'time', 'local', 'day', 'context', 'bytes', 'labels'];
  const batches = await Array.fromAsync(provider.scan({ columns: selected.map((name) => ({ name })) }));

  assert.deepEqual(batches.map(({ rowCount }) => rowCount), [1, 1]);
  assert.deepEqual(batches[0].vectors.map((vector) => vector.get(0)), [
    { kind: 'decimal', coefficient: 123456789012345678901200n, scale: 4 },
    exact,
    { kind: 'timestamp', epochNanoseconds: -1_000n, withTimeZone: true },
    { kind: 'timestamp', epochNanoseconds: 123_000n, withTimeZone: false },
    { kind: 'date', day: -1 },
    { kind: 'struct', fields: { tags: { kind: 'list', elements: ['delta', null] } } },
    { kind: 'binary', bytes: Uint8Array.of(1, 2) },
    { kind: 'map', entries: [['one', 2n], ['two', null]] },
  ]);
  assert.equal(batches[1].vectors[0].get(0), null);
  assert.deepEqual(await Array.fromAsync(deltaSource(snapshot).scan({ columns: [] })), [
    { rowCount: 2, vectors: [] },
  ]);
  assert.deepEqual(await Array.fromAsync(deltaSource(empty).scan({ columns: [] })), []);

  const result = await new SqlSession()
    .register('events', deltaSource(snapshot))
    .query('SELECT id, amount FROM events ORDER BY id');
  assert.deepEqual(result.rows, [
    [exact, { kind: 'decimal', coefficient: 123456789012345678901200n, scale: 4 }],
    [exact + 1n, null],
  ]);

  const controller = new AbortController();
  const stream = provider.scan({ columns: [{ name: 'id' }], signal: controller.signal });
  assert.equal((await stream.next()).value.vectors[0].get(0), exact);
  const aborted = new Error('SQL query cancelled');
  controller.abort(aborted);
  await assert.rejects(stream.next(), (error) => error === aborted);
});

test('active file selection is read-only, ordered and restricted to its snapshot', async t => {
  const path = await tempDirectory(t, 'delta-files-');
  const table = await DeltaTable.create(path, s.struct({ id: s.long(), region: s.string() }), {
    partitionBy: ['region'], rows: [{ id: 1n, region: 'EU' }, { id: 2n, region: 'US' }],
  });
  const files = table.files();
  const paths = files.map(file => file.path);
  assert.equal(paths.length, 2);
  const selected = table.selectFiles(files.filter(file => file.partitionValues.region === 'EU').map(file => file.path));
  assert.equal(selected.append, undefined);
  assert.deepEqual(await Array.fromAsync(selected.scan()), [{ id: 1n, region: 'EU' }]);
  const batches = await Array.fromAsync(deltaSource(selected).scan({ columns: [{ name: 'region' }] }));
  assert.equal(batches[0].vectors[0].get(0), 'EU');
  assert.deepEqual(await Array.fromAsync(table.selectFiles([]).scan()), []);
  assert.deepEqual(await Array.fromAsync(table.selectFiles(paths.toReversed()).scan()), await Array.fromAsync(table.scan()));
  assert.throws(() => table.selectFiles(['missing']), /not active/);
  assert.throws(() => table.selectFiles([paths[0], paths[0]]), /Duplicate/);
});
