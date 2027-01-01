import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = {
  type: 'struct',
  fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }],
};
const versionName = (version) => String(version).padStart(20, '0');

const directory = (t) => tempDirectory(t, 'delta-transaction-versions-');

test('RESTORE rewinds Kafka partitions in the file commit and retains the writer fence', async t => {
  const path = await directory(t);
  const prefix = 'kafka-lakehouse-ts-v1|orders|sale|';
  const old = prefix + 'e|7|p|0';
  const current = prefix + 'e|8|p|0';
  const added = prefix + 'e|8|p|1';
  const app = { appId: 'independent-loader', version: 42n };
  let table = await createTable(path, schema, { rows: [{ id: 1 }], transaction: { appId: old, version: 1n } });
  table = await table.appendWithTransactions([{ id: 2 }], [
    { appId: old, version: 2n }, app,
  ]);
  table = await table.appendWithTransactions([{ id: 3 }, { id: 4 }], [
    { appId: current, version: 3n }, { appId: added, version: 1n },
  ]);
  const restored = await table.restore(0);
  assert.equal(restored.version, table.version + 1n);
  assert.deepEqual(await restored.read(), [{ id: 1 }]);
  const expected = new Map([[old, 1n], [current, 0n], [added, 0n]]);
  assert.deepEqual(restored.transactionVersions(prefix), expected);
  assert.equal(restored.transactionVersion(app.appId), 42n);
  await restored.checkpoint();
  const reopened = await openTable(path);
  assert.deepEqual(reopened.transactionVersions(prefix), expected);
  const replay = await reopened.appendWithTransactions([{ id: 2 }, { id: 3 }, { id: 4 }], [
    { appId: current, version: 3n }, { appId: added, version: 1n },
  ]);
  assert.deepEqual((await replay.read()).map(row => row.id).sort(), [1, 2, 3, 4]);
  assert.deepEqual((await replay.restore(restored.version)).transactionVersions(prefix), expected);
});

test('pins transaction identity before creation and streaming refresh can yield to the producer', async t => {
  const path = await directory(t);
  const transaction = { appId: 'orders', version: 1n };
  const rows = [{ id: 1 }];
  const creating = createTable(path, schema, { rows, transaction });
  transaction.version = 2n;
  rows.length = 0;
  let table = await creating;
  assert.equal(table.transactionVersion('orders'), 1n);
  assert.deepEqual(await table.read(), [{ id: 1 }]);
  const batch = { rowCount: 1, columns: { id: [2] } };
  const appending = table.appendBatches([batch], { transaction });
  transaction.version = 3n;
  table = await appending;
  assert.equal(table.transactionVersion('orders'), 2n);
  const arrows = table.scanArrow({ limit: 1 });
  const copying = table.appendArrowBatches(arrows, { transaction });
  transaction.appId = 'another-stream';
  transaction.version = 99n;
  table = await copying;
  assert.equal(table.transactionVersion('orders'), 3n);
  assert.equal(table.transactionVersion('another-stream'), undefined);
  const next = await table.append([{ id: 4 }], { transaction: { appId: 'orders', version: 4n } });
  assert.equal(next.version, 3n);
  assert.deepEqual((await next.read()).map(row => row.id).sort(), [1, 1, 2, 4]);
});

test('invalid transaction or create input leaves the application free to replay its batch', async t => {
  const path = await directory(t);
  const invalid = { deltaCode: 'INVALID_ARGUMENT' };
  const transaction = { appId: 'orders', version: 1 };
  for (const input of [{ rows: null }, { rows: {} }, { columnar: null }, { columnar: false }, { rows: Array(1) }]) {
    await assert.rejects(createTable(path, schema, { ...input, transaction }), invalid);
  }
  await assert.rejects(createTable(path, schema, { transaction: null }), invalid);
  const table = await createTable(path, schema);
  let starts = 0;
  function* batches() {starts++; yield { columns: { id: [1] }, rowCount: 1 };}
  for (const invalidId of [null, false, 0, '']) {
    await assert.rejects(table.append([{ id: 1 }], { transaction: invalidId }), invalid);
    await assert.rejects(table.appendBatches(batches(), { transaction: invalidId }), invalid);
  }
  assert.equal(starts, 0);
  assert.equal((await openTable(path)).version, 0n);
  const written = await table.appendBatches(batches(), { transaction });
  assert.equal(written.transactionVersion('orders'), 1n);
  assert.deepEqual(await written.read(), [{ id: 1 }]);
});

async function setTransactionTimestamp(path, version, appId, lastUpdated) {
  const filename = join(path, '_delta_log', `${versionName(version)}.json`);
  const actions = (await readFile(filename, 'utf8')).trim()
    .split('\n').map(JSON.parse);
  const transaction = actions.find((action) => action.txn?.appId === appId);
  assert.ok(transaction, `missing transaction ${appId} at version ${version}`);
  if (lastUpdated === undefined) {
    delete transaction.txn.lastUpdated;
  } else {
    transaction.txn.lastUpdated = lastUpdated;
  }
  await writeFile(filename, `${actions.map(JSON.stringify).join('\n')}\n`);
}

test('enumerates active transaction versions by a non-empty prefix', async (t) => {
  const path = await directory(t);
  let table = await createTable(path, schema);
  table = await table.append([], {
    transaction: { appId: 'lakehouse-kafka/orders/group-a/0', version: 12n },
  });
  table = await table.append([], {
    transaction: { appId: 'lakehouse-kafka/orders/group-a/1', version: 31n },
  });
  table = await table.append([], {
    transaction: { appId: 'other-sink/orders/group-a/0', version: 99n },
  });

  const versions = table.transactionVersions('lakehouse-kafka/orders/');
  assert.deepEqual([...versions], [
    ['lakehouse-kafka/orders/group-a/0', 12n],
    ['lakehouse-kafka/orders/group-a/1', 31n],
  ]);
  versions.set('lakehouse-kafka/orders/group-a/0', 500n);
  assert.equal(table.transactionVersion('lakehouse-kafka/orders/group-a/0'), 12n);
  assert.equal(table.transactionVersions('other-sink/').get(
    'other-sink/orders/group-a/0'), 99n);
});

test('transaction version enumeration uses the table transaction-retention policy', async (t) => {
  const path = await directory(t);
  let table = await createTable(path, schema);
  table = await table.append([], {
    transaction: { appId: 'source/topic/0', version: 5n },
  });
  await setTransactionTimestamp(path, table.version, 'source/topic/0', 1);
  table = await openTable(path);
  table = await table.append([], {
    transaction: { appId: 'source/topic/1', version: 8n },
  });
  await setTransactionTimestamp(path, table.version, 'source/topic/1', undefined);
  table = await openTable(path);
  table = await table.setProperties({
    'delta.setTransactionRetentionDuration': 'interval 1 day',
  });

  assert.equal(table.transactionVersion('source/topic/0'), undefined);
  assert.equal(table.transactionVersion('source/topic/1'), 8n);
  assert.deepEqual([...table.transactionVersions('source/topic/')], [
    ['source/topic/1', 8n],
  ]);
});

test('requires a non-empty transaction app ID prefix', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema);
  assert.throws(() => table.transactionVersions(''), {
    deltaCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => table.transactionVersions(undefined), {
    deltaCode: 'INVALID_ARGUMENT',
  });
});

test('one append publishes all application markers with its rows and replays as a unit', async t => {
  const path = await directory(t);
  const initial = await createTable(path, schema);
  const high = 9007199254740993n;
  const markers = [{ appId: 'p0', version: high }, { appId: 'p1', version: 5 }];
  const rows = [{ id: 1 }, { id: 2 }];
  const writing = initial.appendWithTransactions(rows, markers);
  markers[0].version++;
  markers.pop();
  rows[0].id = 999;
  const saved = await writing;
  assert.equal(saved.version, 1n);
  assert.equal(saved.files().length, 1);
  assert.equal(saved.transactionVersion('p0'), high);
  assert.equal(saved.transactionVersion('p1'), 5n);
  assert.deepEqual(await saved.read(), [{ id: 1 }, { id: 2 }]);
  assert.equal(initial.transactionVersion('p0'), undefined);

  const advances = [{ appId: 'p0', version: high + 1n }, { appId: 'p1', version: 6 }];
  const empty = await saved.appendWithTransactions([], advances);
  assert.equal(empty.version, 2n);
  assert.equal(empty.files().length, 1);
  await empty.checkpoint();
  const reopened = await openTable(path);
  const replay = await reopened.appendWithTransactions([{ id: 99 }], advances);
  assert.equal(replay.version, 2n);
  assert.equal(replay.transactionVersion('p0'), high + 1n);
  assert.equal(replay.transactionVersion('p1'), 6n);
  assert.deepEqual(await replay.read(), [{ id: 1 }, { id: 2 }]);
});

test('rejects invalid grouped appends without publishing any rows or markers', async t => {
  const path = await directory(t);
  const table = await createTable(path, schema);
  const marker = { appId: 'a', version: 1 };
  const invalid = { deltaCode: 'INVALID_ARGUMENT' };
  for (const markers of [[], null, {}, [marker, undefined], [marker, null],
    [marker, { ...marker, version: 2 }], [marker, { appId: 'b', version: 1n << 63n }]]) {
    await assert.rejects(table.appendWithTransactions([{ id: 3 }], markers), invalid);
  }
  await assert.rejects(table.appendWithTransactions(null, [marker]), invalid);
  await assert.rejects(table.appendWithTransactions([null], [marker]), invalid);
  assert.equal((await openTable(path)).version, 0n);
});

test('a concurrent single-stream commit forces a fresh selection of rows', async t => {
  const path = await directory(t);
  const base = await createTable(path, schema);
  const markers = [{ appId: 'a', version: 2n }, { appId: 'b', version: 7n }];
  const winner = await base.append([{ id: 1 }], { transaction: markers[0] });
  const rows = [{ id: 1 }, { id: 2 }];
  const conflict = { deltaCode: 'COMMIT_CONFLICT' };
  await assert.rejects(base.appendWithTransactions(rows, markers), conflict);
  await assert.rejects(winner.appendWithTransactions(rows, markers), conflict);
  const current = await openTable(path);
  assert.equal(current.version, 1n);
  assert.equal(current.transactionVersion('b'), undefined);
  const saved = await current.appendWithTransactions([rows[1]], [markers[1]]);
  assert.equal(saved.version, 2n);
  assert.deepEqual((await saved.read()).map(row => row.id).sort(), [1, 2]);
});

test('large integer batches keep exact statistics, change records and both transaction positions', async t => {
  const path = await directory(t);
  const layout = { ...schema, fields: [...schema.fields, { ...schema.fields[0], name: 'offset', type: 'long' }] };
  const base = await createTable(path, layout, { changeDataFeed: true });
  const rows = Array.from({ length: 512 }, (_, id) => ({ offset: 9007199254740993n + BigInt(id), id }));
  rows[0].offset = -(1n << 63n);
  rows[511].offset = (1n << 63n) - 1n;
  const markers = [{ appId: 'a', version: 9 }, { appId: 'b', version: 18 }];
  const expected = structuredClone(rows);
  const pending = base.appendWithTransactions(rows, markers);
  rows[0].offset = 0n;
  rows.pop();
  const saved = await pending;
  assert.deepEqual(await saved.read(), expected);
  assert.deepEqual(await Array.fromAsync(saved.changes(1), ({ id, offset }) => ({ id, offset })), expected);
  const [file] = saved.files();
  assert.match(file.stats, /"offset":-9223372036854775808/);
  assert.match(file.stats, /"offset":9223372036854775807/);
  assert.equal(saved.transactionVersion('a'), 9n);
  assert.equal(saved.transactionVersion('b'), 18n);
  const split = await saved.append(rows, { maxRowsPerFile: 257 });
  assert.equal(split.files().length, 3);
  assert.deepEqual(await split.read(), [...expected, ...rows]);
  const next = markers.map(({ appId, version }) => ({ appId, version: version + 1 }));
  rows[420].offset = 1n << 63n;
  await assert.rejects(split.appendWithTransactions(rows, next), /Column offset/);
  const fresh = await openTable(path);
  assert.equal(fresh.version, 2n);
  assert.equal(fresh.transactionVersion('b'), 18n);
});

test('empty commits fail replay and history with or without a checkpoint', async t => {
  for (const content of ['', ' \n\t\r\n']) {
    const path = await directory(t);
    const base = await createTable(path, schema, { rows: [{ id: 1 }] });
    if (content) {await base.checkpoint();}
    const latest = await base.append([{ id: 2 }]);
    const filename = versionName(1) + '.json';
    await writeFile(join(path, '_delta_log', filename), content);
    const invalid = { deltaCode: 'INVALID_METADATA', message: /version 1 in _delta_log\/00000000000000000001\.json/ };
    await assert.rejects(openTable(path), invalid);
    await assert.rejects(latest.history(), invalid);
    await assert.rejects(latest.append([{ id: 3 }]), invalid);
    assert.deepEqual(await (await openTable(path, { version: 0 })).read(), [{ id: 1 }]);
  }
});
