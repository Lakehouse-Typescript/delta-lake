import assert from 'node:assert/strict';
import { readdir, readFile, rm, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable } from 'delta-typescript';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type = 'integer', nullable = false) => ({ name, type, nullable, metadata: {} });
const schema = (...fields) => ({ type: 'struct', fields });
const layout = schema(field('id'));
const logPath = (root, version) => join(root, '_delta_log', `${String(version).padStart(20, '0')}.json`);
const log = async (root, version) => (await readFile(logPath(root, version), 'utf8')).trimEnd().split('\n').map(JSON.parse);
const writeLog = (root, version, actions) => writeFile(logPath(root, version), actions.map(JSON.stringify).join('\n') + '\n');

const directory = (t) => tempDirectory(t, 'delta-features-');

test('supports ordinary commits on a vacuumProtocolCheck table', async (t) => {
  const root = await directory(t);
  await createTable(root, layout);
  const actions = await log(root, 0);
  actions.find(({ protocol }) => protocol).protocol = {
    minReaderVersion: 3, minWriterVersion: 7,
    readerFeatures: ['vacuumProtocolCheck'], writerFeatures: ['vacuumProtocolCheck'],
  };
  await writeLog(root, 0, actions);

  const table = await (await openTable(root)).append([{ id: 1 }]);
  assert.equal(table.version, 1n);
  assert.deepEqual(await table.read(), [{ id: 1 }]);
});

test('enables in-commit timestamps over legacy history and increments them after conflicts', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, layout);
  const legacy = await log(root, 0);
  legacy[0].commitInfo.inCommitTimestamp = 1;
  await writeLog(root, 0, legacy);
  const legacyTime = Date.now() + 30_000;
  await utimes(logPath(root, 0), legacyTime / 1000, legacyTime / 1000);

  table = await table.setProperties({ 'delta.enableInCommitTimestamps': 'true', 'delta.enableChangeDataFeed': 'true' });
  const first = (await log(root, 1))[0].commitInfo.inCommitTimestamp;
  assert.ok(first > legacyTime - 1);
  assert.equal(table.metadata.configuration['delta.inCommitTimestampEnablementVersion'], '1');
  assert.equal(table.metadata.configuration['delta.inCommitTimestampEnablementTimestamp'], String(first));
  assert.ok(table.protocol.writerFeatures.includes('changeDataFeed'));
  await table.checkpoint();

  const pinned = await openTable(root);
  await Promise.all([pinned.append([{ id: 1 }]), pinned.append([{ id: 2 }])]);
  const [second, third] = await Promise.all([2, 3].map(async (version) => (await log(root, version))[0].commitInfo.inCommitTimestamp));
  assert.deepEqual([second, third], [first + 1, first + 2]);
  assert.equal((await openTable(root, { timestamp: first - 1 })).version, 0n);
  assert.equal((await openTable(root, { timestamp: second })).version, 2n);
  const latest = await pinned.latest();
  assert.deepEqual((await latest.history({ limit: 3 })).map(({ timestamp }) => timestamp), [third, second, first]);
  const changes = await Array.fromAsync(latest.changes(2n));
  assert.deepEqual(changes.map(({ _commit_timestamp }) => _commit_timestamp.getTime()), [second, third]);
});

test('keeps buffered durability fixed across handles without blocking synced reads', async (t) => {
  const root = await directory(t);
  const buffered = await createTable(root, layout, { syncWrites: false, rows: [{ id: 1 }] });
  const reader = await openTable(root);
  assert.deepEqual(await reader.read(), [{ id: 1 }]);
  await assert.rejects(reader.append([{ id: 2 }]), /requires buffered/);
  await assert.rejects(reader.checkpoint(), /requires buffered/);
  await assert.rejects(buffered.setProperties({ 'delta-lake-ts.writeDurability': 'synced' }), /fixed at creation/);
  const after = await (await openTable(root, { syncWrites: false })).append([{ id: 2 }]);
  assert.deepEqual(await after.read(), [{ id: 1 }, { id: 2 }]);

  const syncedRoot = await directory(t);
  await createTable(syncedRoot, layout);
  await assert.rejects((await openTable(syncedRoot, { syncWrites: false })).append([{ id: 1 }]), /requires synced/);
});

test('a pinned local handle cannot publish into a replacement table at the same version', async (t) => {
  const root = await directory(t);
  const stale = await createTable(root, layout, { rows: [{ id: 1 }] });
  await rm(root, { recursive: true });
  const replacement = await createTable(root, layout, { rows: [{ id: 2 }] });
  await assert.rejects(stale.append([{ id: 3 }]), /storage identity changed/);
  await assert.rejects(stale.checkpoint(), /storage identity changed/);
  assert.equal((await stale.latest()).metadata.id, replacement.metadata.id);
  assert.deepEqual(await (await openTable(root)).read(), [{ id: 2 }]);
});

test('uses decoded equivalence for mapped timestamp and null partition overwrite', async (t) => {
  const root = await directory(t);
  const stamp = '2001-01-01 00:00:00';
  await createTable(root, schema(field('id'), field('p', 'timestamp_ntz', true)), {
    rows: [{ id: 1, p: stamp }, { id: 2, p: null }], partitionBy: ['p'], columnMapping: 'name',
  });
  const actions = await log(root, 0);
  for (const { add } of actions) {
    if (!add) {continue;}
    const key = Object.keys(add.partitionValues)[0];
    add.partitionValues[key] = add.partitionValues[key] === null ? '' : stamp;
  }
  await writeLog(root, 0, actions);

  const before = await openTable(root);
  const after = await before.overwrite([{ id: 10, p: stamp }, { id: 20, p: null }], { dynamicPartitions: true });
  assert.deepEqual((await after.read()).map(({ id }) => id).toSorted(), [10, 20]);
  assert.equal(before.files().length, 2);
});

test('writes inline and file-backed masks, and change replay diffs repeated masks', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, layout, {
    deletionVectors: true, changeDataFeed: true, rows: Array.from({ length: 12_000 }, (_, id) => ({ id })),
  });
  const path = table.files()[0].path;
  table = await table.delete({ where: { op: 'eq', column: 'id', value: 5 } });
  assert.equal(table.files()[0].path, path);
  assert.equal(table.files()[0].deletionVector.storageType, 'i');
  assert.equal(JSON.parse(table.files()[0].stats).numRecords, 12_000);
  assert.equal(JSON.parse(table.files()[0].stats).maxValues.id, 11_999);
  assert.equal(JSON.parse(table.files()[0].stats).tightBounds, false);

  table = await table.delete({ where: { op: 'lt', column: 'id', value: 5_000 } });
  assert.equal(table.files()[0].path, path);
  assert.equal(table.files()[0].deletionVector.storageType, 'u');
  assert.equal(Number(table.files()[0].deletionVector.cardinality), 5_000);
  assert.equal((await table.read()).length, 7_000);
  assert.equal((await Array.fromAsync(table.changes(2n))).length, 4_999);

  const actions = await log(root, 2);
  await writeLog(root, 2, actions.filter(({ cdc }) => !cdc));
  const reopened = await openTable(root);
  const inferred = await Array.fromAsync(reopened.changes(2n));
  assert.equal(inferred.length, 4_999);
  assert.ok(inferred.every((row) => row._change_type === 'delete' && row.id < 5_000 && row.id !== 5));
});

test('removes a staged deletion-vector sidecar when a pinned write loses the log version', async (t) => {
  const root = await directory(t);
  const stale = await createTable(root, layout, {
    deletionVectors: true, rows: Array.from({ length: 12_000 }, (_, id) => ({ id })),
  });
  const winner = await stale.append([{ id: 20_000 }]);
  await assert.rejects(stale.delete({ where: { op: 'lt', column: 'id', value: 5_000 } }), /commit version 1 already exists/);
  assert.ok(!(await readdir(root)).some((name) => name.startsWith('deletion_vector_')));
  assert.equal((await winner.read()).length, 12_001);
});

test('restores physical row count from a stats-free checkpoint and infers restored rows', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, layout, {
    deletionVectors: true, changeDataFeed: true, rows: [{ id: 1 }, { id: 2 }, { id: 3 }],
  });
  table = await table.setProperties({ 'delta.checkpoint.writeStatsAsJson': 'false' });
  table = await table.delete({ where: { op: 'eq', column: 'id', value: 2 } });
  await table.checkpoint();
  table = await table.delete({ where: { op: 'eq', column: 'id', value: 3 } });
  table = await table.restore(2n);

  const restoredAdd = (await log(root, 4)).find(({ add }) => add).add;
  assert.equal(JSON.parse(restoredAdd.stats).numRecords, 3);
  assert.deepEqual(await table.read(), [{ id: 1 }, { id: 3 }]);
  assert.deepEqual((await Array.fromAsync(table.changes(4n))).map(({ id, _change_type }) => [id, _change_type]), [[3, 'insert']]);
});

test('feature upgrades keep legacy column mapping paired across protocol lists', async t => {
  for (const writer of [5, 6]) {
    const root = await directory(t);
    await createTable(root, layout);
    const actions = await log(root, 0);
    actions.find(a => a.protocol).protocol = { minReaderVersion: 1, minWriterVersion: writer };
    await writeLog(root, 0, actions);
    const table = await openTable(root);
    const upgraded = await table.setProperties({ 'delta.enableDeletionVectors': 'true' });
    assert.ok(upgraded.protocol.readerFeatures.includes('columnMapping'));
    assert.ok(upgraded.protocol.writerFeatures.includes('columnMapping'));
    assert.deepEqual((await openTable(root)).protocol, upgraded.protocol);
  }
});
