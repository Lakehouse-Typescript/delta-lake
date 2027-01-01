import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage } from '../dist/index.js';
import { failingWrites } from './failing-writes.mjs';
import {
  assertDisjointRowIdRanges, defaultRowId, rowTrackingBackfillFiles, trackingLong,
  trackingNonNegativeLong, usesInvariants,
} from '../dist/table-support.js';
import { tempDirectory } from './temp-directory.mjs';
import { editJsonLines } from './edit-json-lines.mjs';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };
const versionName = (version) => String(version).padStart(20, '0');

const directory = (t) => tempDirectory(t, 'delta-row-tracking-');

const editCommit = (root, version, edit) =>
  editJsonLines(join(root, '_delta_log', `${versionName(version)}.json`), edit);

class ConflictingStorage extends FileStorage {
  armed = false;

  armVersionOneConflict() {
    let signalBlocked;
    let release;
    const blocked = new Promise((resolve) => { signalBlocked = resolve; });
    const released = new Promise((resolve) => { release = resolve; });
    this.armed = true;
    this.signalBlocked = signalBlocked;
    this.released = released;
    return { blocked, release };
  }

  async create(key, contents) {
    if (this.armed && key === '_delta_log/00000000000000000001.json') {
      this.armed = false;
      this.signalBlocked();
      await this.released;
    }
    return super.create(key, contents);
  }
}

test('backfills row IDs for existing files and continues them on later appends', async (t) => {
  assert.equal(usesInvariants({
    type: 'map', keyType: 'string',
    valueType: { type: 'struct', fields: [{ name: 'required', type: 'integer', nullable: false, metadata: {} }] },
    valueContainsNull: true,
  }), true);
  const state = {
    version: 3n,
    active: new Map([
      ['complete', { path: 'complete', baseRowId: 1n, defaultRowCommitVersion: 2n }],
      ['incomplete', { path: 'incomplete', defaultRowCommitVersion: 2n }],
    ]),
  };
  assert.deepEqual([...rowTrackingBackfillFiles(state)].map(({ file }) => file.path), ['incomplete']);
  assert.throws(() => trackingLong('one', 'row ID'), /Invalid Delta row tracking/);
  assert.throws(() => trackingNonNegativeLong(-1, 'row ID'), /Invalid Delta row tracking/);
  assert.throws(() => defaultRowId(9_223_372_036_854_775_807n, 1), /signed 64-bit range/);
  assert.doesNotThrow(() => assertDisjointRowIdRanges([[2n, 2n], [1n, 1n]]));

  const path = await directory(t);
  let table = await createTable(path, schema, {
    rows: [{ id: 10 }, { id: 20 }, { id: 30 }],
    maxRowsPerFile: 1,
  });
  assert.equal(table.protocol.writerFeatures?.includes('rowTracking') ?? false, false);
  await assert.rejects(table.read({ includeRowTracking: true }), /delta.enableRowTracking to be true/);

  table = await table.setProperties({ 'delta.enableRowTracking': 'true' });
  assert.equal(table.version, 1n);
  assert.equal(table.metadata.configuration['delta.enableRowTracking'], 'true');
  assert.ok(table.protocol.writerFeatures.includes('rowTracking'));
  assert.ok(table.protocol.writerFeatures.includes('domainMetadata'));
  assert.deepEqual((await table.read({ includeRowTracking: true })).map(({ id, _metadata }) => [
    id, _metadata.row_id, _metadata.row_commit_version,
  ]), [[10, 0n, 1n], [20, 1n, 1n], [30, 2n, 1n]]);
  assert.deepEqual(await table.read({ columns: ['id'], where: { op: 'eq', column: 'id', value: 20 }, includeRowTracking: true }), [
    { id: 20, _metadata: { row_id: 1n, row_commit_version: 1n } },
  ]);

  const trackedFiles = table.files().sort((left, right) => left.baseRowId < right.baseRowId ? -1 : 1);
  assert.deepEqual(trackedFiles.map(({ baseRowId, defaultRowCommitVersion }) => [baseRowId, defaultRowCommitVersion]), [
    [0n, 1n], [1n, 1n], [2n, 1n],
  ]);
  table = await table.append([{ id: 40 }]);
  assert.deepEqual((await table.read({ includeRowTracking: true })).map(({ id, _metadata }) => [
    id, _metadata.row_id, _metadata.row_commit_version,
  ]), [[10, 0n, 1n], [20, 1n, 1n], [30, 2n, 1n], [40, 3n, 2n]]);

  const failing = await createTable(await directory(t), schema, { rows: [{ id: 1 }] });
  failing._storage = failingWrites(failing._storage);
  await assert.rejects(failing.setProperties({ 'delta.enableRowTracking': 'true' }), /may have been published/);
});

test('uses bounded protocol-upgrade and backfill commits for large tables', async (t) => {
  const path = await directory(t);
  const rows = Array.from({ length: 1001 }, (_, id) => ({ id }));
  const legacy = await createTable(path, schema, { rows, maxRowsPerFile: 1 });
  assert.equal(legacy.files().length, 1001);

  const tracked = await legacy.setProperties({ 'delta.enableRowTracking': 'true' });
  assert.equal(tracked.metadata.configuration['delta.enableRowTracking'], 'true');
  assert.ok(tracked.version >= 4n);
  const history = await tracked.history();
  assert.equal(history.filter(({ operation }) => operation === 'ROW TRACKING BACKFILL').length, 2);
  assert.equal(history.find(({ operation }) => operation === 'UPGRADE PROTOCOL')?.version, 1n);

  const rowsWithMetadata = await tracked.read({ includeRowTracking: true });
  assert.equal(rowsWithMetadata.length, 1001);
  assert.equal(rowsWithMetadata[0]._metadata.row_id, 0n);
  assert.equal(rowsWithMetadata.at(-1)._metadata.row_id, 1000n);
  assert.ok(rowsWithMetadata.every(({ _metadata }) => _metadata.row_commit_version <= tracked.version));
});

test('can disable and re-enable tracking with preexisting and suspended files', async (t) => {
  const path = await directory(t);
  let table = await createTable(path, schema, { rows: [{ id: 1 }, { id: 2 }], rowTracking: true, maxRowsPerFile: 1 });
  table = await table.setProperties({ 'delta.enableRowTracking': 'false' });
  await assert.rejects(table.read({ includeRowTracking: true }), /delta.enableRowTracking to be true/);
  table = await table.setProperties({ 'delta.enableRowTracking': 'true' });
  assert.deepEqual((await table.read({ includeRowTracking: true })).map(({ _metadata }) => _metadata.row_id), [0n, 1n]);

  let suspended = await createTable(await directory(t), schema, { rowTracking: true });
  suspended._state.metadata = { ...suspended._state.metadata, configuration: {
    ...suspended._state.metadata.configuration,
    'delta.enableRowTracking': 'false', 'delta.rowTrackingSuspended': 'true',
  } };
  suspended = await suspended.append([{ id: 1 }, { id: 2 }], { maxRowsPerFile: 1 });
  assert.ok(suspended.files().every(({ baseRowId }) => baseRowId === undefined));
  suspended._state.metadata = { ...suspended._state.metadata, configuration: {
    ...suspended._state.metadata.configuration, 'delta.rowTrackingSuspended': 'false',
  } };
  suspended = await suspended.setProperties({ 'delta.enableRowTracking': 'true' });
  assert.deepEqual(suspended.files().map(({ baseRowId }) => baseRowId), [0n, 1n]);
});

test('replans a row tracking backfill after a concurrent append wins the first commit', async (t) => {
  const path = await directory(t);
  const storage = new ConflictingStorage(path);
  const legacy = await createTable(storage, schema, { rows: [{ id: 1 }] });
  const race = storage.armVersionOneConflict();
  const enabling = legacy.setProperties({ 'delta.enableRowTracking': 'true' });
  await race.blocked;
  const appended = await legacy.append([{ id: 2 }]);
  assert.equal(appended.version, 1n);
  race.release();

  const tracked = await enabling;
  assert.equal(tracked.version, 2n);
  assert.deepEqual((await tracked.read({ includeRowTracking: true })).map(({ id, _metadata }) => [id, _metadata.row_id]), [[1, 0n], [2, 1n]]);
});

test('rejects a row tracking backfill when the table identity changes during a conflict refresh', async (t) => {
  const path = await directory(t);
  const storage = new ConflictingStorage(path);
  const table = await createTable(storage, schema, { rows: [{ id: 1 }] });
  const race = storage.armVersionOneConflict();
  const enabling = table.setProperties({ 'delta.enableRowTracking': 'true' });
  await race.blocked;
  await table.append([{ id: 2 }]);
  const originalActions = (await readFile(join(path, '_delta_log', `${versionName(0)}.json`), 'utf8')).trim().split('\n').map(JSON.parse);
  const metadata = structuredClone(originalActions.find(({ metaData }) => metaData).metaData);
  metadata.id = 'replacement';
  await editCommit(path, 1n, (actions) => { actions.push({ metaData: metadata }); });
  race.release();
  await assert.rejects(enabling, /identity changed during row-tracking backfill/);
});

test('rejects a row tracking protocol upgrade when the table identity changes during refresh', async (t) => {
  const path = await directory(t);
  const storage = new ConflictingStorage(path);
  const rows = Array.from({ length: 1001 }, (_, id) => ({ id }));
  const table = await createTable(storage, schema, { rows, maxRowsPerFile: 1 });
  const race = storage.armVersionOneConflict();
  const enabling = table.setProperties({ 'delta.enableRowTracking': 'true' });
  await race.blocked;
  await table.append([{ id: 1001 }]);
  const originalActions = (await readFile(join(path, '_delta_log', `${versionName(0)}.json`), 'utf8')).trim().split('\n').map(JSON.parse);
  const metadata = structuredClone(originalActions.find(({ metaData }) => metaData).metaData);
  metadata.id = 'replacement';
  await editCommit(path, 1n, (actions) => { actions.push({ metaData: metadata }); });
  race.release();
  await assert.rejects(enabling, /identity changed during row-tracking backfill/);
});

test('deletion vector recommits follow suspended and resumed row tracking', async t => {
  for (const suspended of [true, false]) {
    const root = await directory(t);
    const table = await createTable(root, schema, {
      deletionVectors: true, rowTracking: true, rows: [{ id: 1 }, { id: 2 }],
    });
    await editCommit(root, 0, actions => {
      const config = actions.find(a => a.metaData).metaData.configuration;
      config['delta.enableRowTracking'] = 'false';
      config['delta.rowTrackingSuspended'] = String(suspended);
      if (!suspended) {
        const { add } = actions.find(a => a.add);
        delete add.baseRowId;
        delete add.defaultRowCommitVersion;
      }
    });
    const updated = await (await table.atVersion(0)).delete({ where: 'id = 1' });
    const [file] = updated.files();
    assert.ok(file.deletionVector);
    assert.equal(file.baseRowId, suspended ? undefined : 2n);
    assert.equal(file.defaultRowCommitVersion, suspended ? undefined : 1n);
    assert.deepEqual(await updated.read(), [{ id: 2 }]);
  }
});
