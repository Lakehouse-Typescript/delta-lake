import assert from 'node:assert/strict';
import { readFile, readdir, rename, rm, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';
import { editJsonLines } from './edit-json-lines.mjs';

const field = (name, type, nullable = false) => ({ name, type, nullable, metadata: {} });
const schema = { type: 'struct', fields: [field('id', 'integer')] };
const logKey = (version) => `_delta_log/${String(version).padStart(20, '0')}.json`;

const tableDirectory = (t) => tempDirectory(t, 'delta-checkpoint-');

const editCommit = (root, version, edit) =>
  editJsonLines(join(root, logKey(version)), edit, { trimEnd: true });

test('automatic checkpoints publish usable hints and latest only reads new commits', async (t) => {
  const root = await tableDirectory(t);
  const disk = new FileStorage(root);
  const reads = [];
  const minimums = [];
  const storage = {
    list: disk.list.bind(disk),
    listFrom(dir, first) {
      minimums.push(first);
      return disk.listFrom(dir, first);
    },
    async read(key, range) {
      reads.push(key);
      return disk.read(key, range);
    },
    stat: disk.stat.bind(disk), create: disk.create.bind(disk), replace: disk.replace.bind(disk),
  };

  let table = await createTable(storage, schema);
  table = await table.setProperties({ 'delta.checkpointInterval': '2' });
  table = await table.append([{ id: 1 }]);
  const path = join(root, '_delta_log', '_last_checkpoint');
  const hint = JSON.parse(await readFile(path, 'utf8'));
  assert.equal(hint.version, 2);
  assert.match(hint.checksum, /^[0-9a-f]{32}$/);

  table = await openTable(storage);
  assert.equal(minimums.at(-1), '00000000000000000002');
  await table.append([{ id: 2 }]);
  reads.length = 0;
  table = await table.latest();
  assert.deepEqual(reads, [logKey(3)]);
  reads.length = 0;
  table = await table.latest();
  assert.deepEqual(reads, []);
  assert.equal(table.version, 3n);

  await writeFile(path, '{"version":1000,"size":1}\n');
  assert.equal((await openTable(storage)).version, 3n);
});

test('a failed or stale checkpoint hint still permits recovery through a complete checkpoint', async (t) => {
  const root = await tableDirectory(t);
  const disk = new FileStorage(root);
  let hintFails = false;
  let staleListing = false;
  const storage = {
    list: disk.list.bind(disk),
    async listFrom(dir, first) {
      const entries = await disk.listFrom(dir, first);
      return staleListing ? entries.filter(({ name }) => name.endsWith('.json')) : entries;
    },
    read: disk.read.bind(disk), stat: disk.stat.bind(disk), create: disk.create.bind(disk),
    async replace(key, bytes) {
      if (hintFails) {throw new Error('metadata hint replacement failed');}
      return disk.replace(key, bytes);
    },
  };
  let table = await createTable(storage, schema);
  table = await table.append([{ id: 1 }]);
  await table.checkpoint();
  const hintPath = join(root, '_delta_log', '_last_checkpoint');
  const previous = await readFile(hintPath, 'utf8');
  hintFails = true;
  table = await table.append([{ id: 2 }]);
  await table.checkpoint();
  assert.equal(await readFile(hintPath, 'utf8'), previous);

  for (let version = 0; version <= 2; version++) {await rm(join(root, logKey(version)));}
  staleListing = true;
  const recovered = await openTable(storage);
  assert.equal(recovered.version, 2n);
  assert.deepEqual(await recovered.read(), [{ id: 1 }, { id: 2 }]);
  await assert.rejects(recovered.atVersion(0n), /cannot be reconstructed/);
  await recovered.append([{ id: 3 }]);
  assert.deepEqual(await (await recovered.latest()).read(), [{ id: 1 }, { id: 2 }, { id: 3 }]);
});

test('a pinned local snapshot cannot write or checkpoint a replacement table', async (t) => {
  const root = await tableDirectory(t);
  const path = join(root, 'table');
  const previous = await (await createTable(path, schema)).append([{ id: 1 }]);
  await rename(path, join(root, 'archived'));
  const replacement = await (await createTable(path, schema)).append([{ id: 2 }]);
  assert.equal(previous.version, replacement.version);
  assert.notEqual(previous.metadata.id, replacement.metadata.id);
  const latest = await previous.latest();
  assert.equal(latest.metadata.id, replacement.metadata.id);
  assert.deepEqual(await latest.read(), [{ id: 2 }]);
  await assert.rejects(previous.append([{ id: 3 }]), /table storage identity changed/);
  await assert.rejects(previous.checkpoint(), /table storage identity changed/);
  assert.equal((await openTable(path)).version, 1n);
});

test('a checkpoint reader cannot fetch history or metrics from a replacement table', async (t) => {
  const root = await tableDirectory(t);
  const path = join(root, 'table');
  const original = await (await createTable(path, schema)).append([{ id: 1 }]);
  await original.checkpoint();
  const pinned = await openTable(path);
  assert.equal((await pinned.operationMetrics()).insertedRows, 1);
  await rename(path, join(root, 'archived'));
  const replacement = await (await createTable(path, schema)).append([{ id: 2 }, { id: 3 }]);
  assert.equal(pinned.version, replacement.version);
  assert.equal((await replacement.operationMetrics()).insertedRows, 2);
  await assert.rejects(pinned.operationMetrics(), { deltaCode: 'VERSION_ERROR', message: /identity changed/ });
  await assert.rejects(pinned.history(), { deltaCode: 'VERSION_ERROR', message: /identity changed/ });
  assert.deepEqual(await (await pinned.latest()).history(), await replacement.history());
});

test('structured V2 sidecars preserve physical partitions and exact file stats without JSON stats', async (t) => {
  const root = await tableDirectory(t);
  const mapped = { type: 'struct', fields: [
    field('id', 'long'), field('day', 'date'), field('value', 'decimal(38,10)'),
  ] };
  let table = await createTable(root, mapped, { columnMapping: 'name', partitionBy: ['day'], checkpointPolicy: 'v2' });
  table = await table.setProperties({
    'delta.checkpoint.writeStatsAsStruct': 'true', 'delta.checkpoint.writeStatsAsJson': 'false',
  });
  table = await table.append([
    { id: 10n, day: '2026-01-01', value: '1234567890123456789012345678.1234567890' },
    { id: 11n, day: '2026-01-02', value: '2.0000000000' },
  ]);
  const [id, day, value] = table.schema.fields.map(({ metadata }) => metadata['delta.columnMapping.physicalName']);
  await editCommit(root, table.version, (rows) => {
    const add = rows.find((row) => row.add).add;
    add.stats = `{"numRecords":1,"minValues":{"${id}":10,"${value}":1234567890123456789012345678.1234567890}}`;
  });
  table = await openTable(root);
  const checkpoint = await table.checkpoint({ sidecarMaxRows: 1 });
  const actions = (await readFile(join(root, checkpoint), 'utf8')).trimEnd().split('\n').map(JSON.parse);
  const sidecars = actions.flatMap((action) => action.sidecar ?? []);
  assert.equal(sidecars.length, 2);
  assert.ok(sidecars.every(({ sizeInBytes }) => sizeInBytes > 0));
  assert.equal(actions.some((action) => action.add || action.remove), false);
  assert.equal((await readdir(join(root, '_delta_log', '_sidecars'))).length, 2);
  await rm(join(root, logKey(table.version)));
  table = await openTable(root);

  const [add] = table.files();
  assert.equal(add.stats, undefined);
  assert.equal(add.partitionValues_parsed[day], '2026-01-01');
  assert.equal(add.stats_parsed.minValues[id], 10n);
  assert.equal(add.stats_parsed.minValues[value], '1234567890123456789012345678.1234567890');
  assert.deepEqual(await table.read({ columns: ['id'] }), [{ id: 10n }, { id: 11n }]);

  table = await table.setProperties({
    'delta.checkpoint.writeStatsAsStruct': 'false', 'delta.checkpoint.writeStatsAsJson': 'true',
  });
  await table.checkpoint({ format: 'classic' });
  await rm(join(root, logKey(table.version)));
  const recovered = await openTable(root);
  assert.match(recovered.files()[0].stats, /1234567890123456789012345678\.1234567890/);
});

test('classic checkpoint recovery preserves an undated tombstone', async (t) => {
  const root = await tableDirectory(t);
  let table = await createTable(root, schema);
  table = await table.append([{ id: 1 }]);
  const old = table.files()[0].path;
  await utimes(join(root, old), new Date(0), new Date(0));
  table = await table.overwrite([{ id: 2 }]);
  await editCommit(root, table.version, (rows) => delete rows.find((row) => row.remove).remove.deletionTimestamp);
  table = await openTable(root);
  const options = { retentionHours: 0, enforceRetention: false };
  assert.ok(!(await table.vacuumDryRun(options)).includes(old));
  await table.checkpoint();
  await rm(join(root, logKey(table.version)));
  assert.ok(!(await (await openTable(root)).vacuumDryRun(options)).includes(old));
});

test('transaction retention expires dated markers and keeps undated markers through checkpointing', async (t) => {
  const root = await tableDirectory(t);
  let table = await createTable(root, schema);
  table = await table.append([{ id: 1 }], { transaction: { appId: 'expired', version: 5 } });
  await editCommit(root, 1, (rows) => { rows.find((row) => row.txn).txn.lastUpdated = 1; });
  table = await table.append([{ id: 2 }], { transaction: { appId: 'undated', version: 6 } });
  await editCommit(root, 2, (rows) => delete rows.find((row) => row.txn).txn.lastUpdated);
  table = await (await openTable(root)).setProperties({ 'delta.setTransactionRetentionDuration': 'interval 1 day' });
  assert.equal(table.transactionVersion('expired'), undefined);
  assert.equal(table.transactionVersion('undated'), 6n);
  await table.checkpoint();
  await rm(join(root, logKey(table.version)));
  table = await openTable(root);
  assert.equal(table.transactionVersion('expired'), undefined);
  assert.equal(table.transactionVersion('undated'), 6n);
  assert.equal((await table.append([{ id: 3 }], { transaction: { appId: 'expired', version: 5 } })).version, 4n);
});
