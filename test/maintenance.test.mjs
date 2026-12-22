import assert from 'node:assert/strict';
import { mkdir, readFile, readdir, rename, rm, stat, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { prepareDeletionVector } from '../dist/deletion-vector-write.js';
import { syncPublishedDirectories } from '../dist/fs-storage.js';
import { UnityCatalogClient } from '../dist/unity-catalog.js';
import { tempDirectory } from './temp-directory.mjs';
import { editJsonLines } from './edit-json-lines.mjs';

const field = (name) => ({ name, type: 'integer', nullable: false, metadata: {} });
const schema = { type: 'struct', fields: [field('id')] };
const versionName = (version) => String(version).padStart(20, '0');
const commit = (version) => `_delta_log/${versionName(version)}.json`;
const oldTime = new Date('2000-01-01T00:00:00Z');

const directory = (t) => tempDirectory(t, 'delta-maintenance-');

async function makeOld(root, ...files) {
  await Promise.all(files.map((key) => utimes(join(root, key), oldTime, oldTime)));
}

const editCommit = (root, version, edit) => editJsonLines(join(root, commit(version)), edit);

test('vacuum deletes expired orphans, protects recent archived CDC, and syncs successful removals', async (t) => {
  const root = await directory(t);
  const storage = new FileStorage(root);
  let table = await createTable(storage, schema, { changeDataFeed: true, rows: [{ id: 1 }] });
  const tombstone = table.files()[0].path;
  table = await table.update({ where: () => true, values: { id: 2 } });
  const active = table.files()[0].path;
  const [name] = await readdir(join(root, '_change_data'));
  const cdc = `_change_data/${name}`;
  await writeFile(join(root, '_change_data/orphan.parquet'), 'expired');
  await writeFile(join(root, 'orphan.parquet'), 'expired');
  await makeOld(root, tombstone, active, cdc, '_change_data/orphan.parquet', 'orphan.parquet');
  await assert.rejects(table.vacuum({ retentionHours: 0 }), /retention is shorter/);

  const sync = storage[syncPublishedDirectories].bind(storage);
  const synced = [];
  storage[syncPublishedDirectories] = async (keys) => { synced.push(...keys); await sync(keys); };
  const expected = ['_change_data/orphan.parquet', 'orphan.parquet'];
  assert.deepEqual(await table.vacuumDryRun(), expected);
  assert.deepEqual(await table.vacuum(), expected);
  assert.deepEqual(synced.sort(), expected);
  assert.deepEqual(await table.vacuum(), []);
  assert.ok((await stat(join(root, cdc))).isFile());
  assert.deepEqual(await table.read(), [{ id: 2 }]);
  assert.deepEqual(await (await table.atVersion(0)).read(), [{ id: 1 }]);

  await table.checkpoint();
  await rm(join(root, commit(table.version)));
  assert.deepEqual(await (await openTable(root)).vacuum(), []);
  assert.ok((await stat(join(root, cdc))).isFile());
});

test('vacuum through Unity Catalog forwards FileStorage private symbol methods', async (t) => {
  const root = await directory(t);
  await createTable(root, schema, { rows: [{ id: 1 }] });
  await writeFile(join(root, 'orphan.parquet'), 'expired');
  await makeOld(root, 'orphan.parquet');
  const client = new UnityCatalogClient({ endpoint: 'https://catalog.example/api/2.1/unity-catalog', fetch: async (input) => {
    const url = new URL(input);
    if (url.pathname.endsWith('/tables/main.default.table')) {
      return Response.json({ table_id: 'table-id', storage_location: root, data_source_format: 'DELTA' });
    }
    return Response.json({});
  } });
  const table = await client.openTable('main.default.table', { storage: () => new FileStorage(root) });

  assert.deepEqual(await table.vacuum({ retentionHours: 0, enforceRetention: false }), ['orphan.parquet']);
  await assert.rejects(stat(join(root, 'orphan.parquet')), { code: 'ENOENT' });
});

test('vacuum protects a shared on-disk vector and an absolute alias, even with a reserved partition name', async (t) => {
  const root = await directory(t);
  const options = { allowExternalFiles: true, deletionVectors: true, partitionBy: ['_delta_log'] };
  await createTable(root, { ...schema, fields: [field('id'), field('_delta_log')] }, {
    ...options, maxRowsPerFile: 3_600, rows: Array.from({ length: 7_200 }, (_, id) => ({ id, _delta_log: 1 })),
  });
  const vector = prepareDeletionVector(Array.from({ length: 3_500 }, (_, index) => index));
  assert.ok(vector.sidecar);
  await writeFile(join(root, vector.sidecar.key), vector.sidecar.bytes);
  const orphan = 'deletion_vector_00000000-0000-0000-0000-000000000000.bin';
  await writeFile(join(root, orphan), vector.sidecar.bytes);
  await mkdir(join(root, '_delta_log=1'));
  await writeFile(join(root, '_delta_log=1/expired.parquet'), 'expired');
  let original;
  await editCommit(root, 0, (actions) => {
    const files = actions.flatMap(({ add }) => add ? [add] : []);
    original = files[1].path;
    files[1].path = pathToFileURL(join(root, original)).href;
    for (const file of files) {
      file.deletionVector = vector.descriptor;
      file.stats = JSON.stringify({ numRecords: 3_600, tightBounds: false });
    }
  });
  await makeOld(root, original, vector.sidecar.key, orphan, '_delta_log=1/expired.parquet', commit(0));
  const table = await openTable(root, options);
  assert.deepEqual(await table.vacuum(), ['_delta_log=1/expired.parquet', orphan]);
  assert.ok((await stat(join(root, vector.sidecar.key))).isFile());
  assert.equal((await table.read()).length, 200);
  assert.ok((await stat(join(root, commit(0)))).isFile());
});

test('revalidates maintenance candidates when the table advances', async (t) => {
  const root = await directory(t);
  let advance;
  class RacingStorage extends FileStorage {
    async *walk(directory, include, prefetch) {
      if (directory === '' && advance) {
        const append = advance;
        advance = undefined;
        await append();
      }
      yield* super.walk(directory, include, prefetch);
    }
  }
  const storage = new RacingStorage(root);
  const table = await createTable(storage, schema);
  await writeFile(join(root, 'orphan.parquet'), 'expired');
  await makeOld(root, 'orphan.parquet');
  advance = () => table.append([{ id: 1 }]);
  assert.deepEqual(await table.vacuum(), ['orphan.parquet']);
  await writeFile(join(root, 'orphan.parquet'), 'expired');
  await makeOld(root, 'orphan.parquet');
  await editCommit(root, 1, (actions) => actions.push({ protocol: {
    minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['vacuumProtocolCheck'],
    writerFeatures: ['vacuumProtocolCheck', 'unknownWriterFeature'],
  } }));
  await assert.rejects(table.vacuum(), /Unsupported Delta writer feature: unknownWriterFeature/);
  assert.ok((await stat(join(root, 'orphan.parquet'))).isFile());

  const cleanupRoot = await directory(t);
  const cleanupTable = await createTable(cleanupRoot, schema);
  const baseLatest = cleanupTable._latestSnapshot.bind(cleanupTable);
  let latestCalls = 0;
  cleanupTable._latestSnapshot = async () => {
    latestCalls++;
    if (latestCalls === 2) {await (await openTable(cleanupRoot)).append([{ id: 2 }]);}
    return baseLatest();
  };
  assert.deepEqual(await cleanupTable.metadataCleanup(), []);
});

test('a pinned handle cannot vacuum a replacement table at the same version', async (t) => {
  const root = await directory(t);
  const path = join(root, 'table');
  const original = await createTable(path, schema);
  await rename(path, join(root, 'archived'));
  const replacement = await createTable(path, schema);
  await writeFile(join(path, 'orphan.parquet'), 'expired');
  await makeOld(path, 'orphan.parquet');
  assert.equal(original.version, replacement.version);
  await assert.rejects(original.vacuum(), /table (?:storage )?identity changed|changed identity/);
  assert.ok((await stat(join(path, 'orphan.parquet'))).isFile());
});

test('vacuum respects a retention increase after a checkpoint pruned its old tombstones', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, schema, { rows: [{ id: 1 }] });
  const old = table.files()[0].path;
  await makeOld(root, old);
  table = await table.overwrite([{ id: 2 }]);
  await editCommit(root, table.version, (actions) => {
    actions.find(({ remove }) => remove).remove.deletionTimestamp = Date.now() - 86_400_000;
  });
  table = await (await openTable(root)).setProperties({ 'delta.deletedFileRetentionDuration': 'interval 0 days' });
  await table.checkpoint();
  table = await table.setProperties({ 'delta.deletedFileRetentionDuration': 'interval 7 days' });
  assert.deepEqual(await table.vacuum(), []);
  assert.deepEqual(await (await table.atVersion(0)).read(), [{ id: 1 }]);
});

test('metadata cleanup preserves the checkpoint anchor, its JSON, and referenced sidecars', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, schema, { checkpointPolicy: 'v2', rows: [{ id: 1 }] });
  const earlier = await table.checkpoint({ sidecarMaxRows: 1 });
  const olderReference = (await readFile(join(root, earlier), 'utf8')).split('\n').map((line) => line && JSON.parse(line))
    .find((action) => action?.sidecar).sidecar.path;
  table = await table.append([{ id: 2 }]);
  const anchor = await table.checkpoint({ sidecarMaxRows: 1 });
  table = await table.append([{ id: 3 }]);
  const obsoleteCRC = `_delta_log/${versionName(0)}.crc`;
  const oldCompact = `_delta_log/${versionName(0)}.${versionName(1)}.compacted.json`;
  await writeFile(join(root, obsoleteCRC), '{}');
  await writeFile(join(root, oldCompact), '');
  const sidecarDirectory = '_delta_log/_sidecars';
  const sidecars = (await readdir(join(root, sidecarDirectory))).map((file) => `${sidecarDirectory}/${file}`);
  const stagedDirectory = join(root, '_delta_log', '_staged_commits');
  await mkdir(stagedDirectory, { recursive: true });
  const stagedCandidate = `_delta_log/_staged_commits/${versionName(1)}.123e4567-e89b-12d3-a456-426614174000.json`;
  await writeFile(join(root, stagedCandidate), '{}');
  await writeFile(join(stagedDirectory, 'not-a-staged-commit.json'), '{}');
  await makeOld(root, commit(0), commit(1), ...sidecars);
  const oldSidecar = `${sidecarDirectory}/${olderReference}`;
  const candidates = [commit(0), earlier, obsoleteCRC, oldCompact, oldSidecar, stagedCandidate].sort();
  assert.deepEqual(await table.metadataCleanupDryRun(), candidates);
  for (const key of candidates) {assert.ok((await stat(join(root, key))).isFile());}
  assert.deepEqual(await table.metadataCleanup(), candidates);
  for (const key of candidates) {await assert.rejects(stat(join(root, key)), { code: 'ENOENT' });}
  assert.ok((await stat(join(root, anchor))).isFile());
  assert.ok((await stat(join(root, commit(1)))).isFile());
  const reopened = await openTable(root);
  assert.deepEqual(await reopened.read(), [{ id: 1 }, { id: 2 }, { id: 3 }]);
  assert.deepEqual(await (await reopened.atVersion(1)).read(), [{ id: 1 }, { id: 2 }]);
});

test('metadata cleanup keeps a classic checkpoint as the anchor for retained history', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, schema, { rows: [{ id: 1 }] });
  table = await table.append([{ id: 2 }]);
  const anchor = await table.checkpoint({ format: 'classic' });
  table = await table.append([{ id: 3 }]);
  table = await table.setProperties({ 'delta.logRetentionDuration': 'interval 0 days' });
  for (let version = 0; version <= table.version; version++) {
    await editCommit(root, version, (actions) => {
      const commitInfo = actions.find((action) => action.commitInfo)?.commitInfo;
      if (commitInfo) {commitInfo.timestamp = oldTime.getTime();}
    });
  }
  await makeOld(root, ...Array.from({ length: Number(table.version) + 1 }, (_, version) => commit(version)));

  table = await openTable(root);
  assert.deepEqual(await table.metadataCleanup(), [commit(0)]);
  assert.ok((await stat(join(root, anchor))).isFile());
  await assert.rejects(stat(join(root, commit(0))), { code: 'ENOENT' });

  const reopened = await openTable(root);
  assert.deepEqual(await reopened.read(), [{ id: 1 }, { id: 2 }, { id: 3 }]);
  assert.deepEqual(await (await reopened.atVersion(1)).read(), [{ id: 1 }, { id: 2 }]);
});

test('metadata cleanup uses version-ordered timestamps when a later log mtime goes backwards', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, schema, { rows: [{ id: 1 }] });
  table = await table.append([{ id: 2 }]);
  await table.checkpoint();
  await makeOld(root, commit(1));
  assert.deepEqual(await table.metadataCleanupDryRun(), []);
  assert.ok((await stat(join(root, commit(0)))).isFile());
});

test('metadata cleanup skips corrupt checkpoints and ignores a disappeared sidecar', async (t) => {
  const corruptRoot = await directory(t);
  let corruptTable = await createTable(corruptRoot, schema, {
    checkpointPolicy: 'v2', rows: [{ id: 1 }],
  });
  const corruptCheckpoint = await corruptTable.checkpoint({ format: 'v2', sidecarMaxRows: 1 });
  corruptTable = await corruptTable.setProperties({ 'delta.logRetentionDuration': 'interval 0 days' });
  await editCommit(corruptRoot, 0, (actions) => {
    actions.find(({ commitInfo }) => commitInfo).commitInfo.timestamp = oldTime.getTime();
  });
  await makeOld(corruptRoot, commit(0));
  await writeFile(join(corruptRoot, corruptCheckpoint), 'unreadable checkpoint');
  assert.deepEqual(await corruptTable.metadataCleanupDryRun(), []);

  class StaleSidecarStorage extends FileStorage {
    includeMissingSidecar = false;
    failMissingSidecarStat = false;
    async list(directory) {
      const entries = await super.list(directory);
      return directory === '_delta_log/_sidecars' && this.includeMissingSidecar
        ? [...entries, { name: 'disappeared.parquet' }]
        : entries;
    }
    async stat(key) {
      if (key.endsWith('/disappeared.parquet') && this.failMissingSidecarStat) {
        throw new Error('sidecar stat failed');
      }
      return super.stat(key);
    }
  }
  const sidecarRoot = await directory(t);
  const storage = new StaleSidecarStorage(sidecarRoot);
  let table = await createTable(storage, schema, { checkpointPolicy: 'v2', rows: [{ id: 2 }] });
  await table.checkpoint({ format: 'v2', sidecarMaxRows: 1 });
  table = await table.setProperties({ 'delta.logRetentionDuration': 'interval 0 days' });
  await editCommit(sidecarRoot, 0, (actions) => {
    actions.find(({ commitInfo }) => commitInfo).commitInfo.timestamp = oldTime.getTime();
  });
  await makeOld(sidecarRoot, commit(0));
  storage.includeMissingSidecar = true;
  const candidates = await table.metadataCleanupDryRun();
  assert.equal(candidates.includes('_delta_log/_sidecars/disappeared.parquet'), false);
  storage.failMissingSidecarStat = true;
  await assert.rejects(table.metadataCleanupDryRun(), /sidecar stat failed/);
});

test('keeps metadata candidates when a retained checkpoint cannot prove sidecar references', async (t) => {
  const root = await directory(t);
  class CheckpointReadFailureStorage extends FileStorage {
    checkpointPath;
    checkpointReads = 0;
    async read(key, range, signal) {
      if (key === this.checkpointPath && ++this.checkpointReads > 1) {
        throw new Error('checkpoint reference read failed');
      }
      return super.read(key, range, signal);
    }
  }
  const storage = new CheckpointReadFailureStorage(root);
  let table = await createTable(storage, schema, { checkpointPolicy: 'v2', rows: [{ id: 1 }] });
  storage.checkpointPath = await table.checkpoint({ format: 'v2', sidecarMaxRows: 1 });
  table = await table.setProperties({ 'delta.logRetentionDuration': 'interval 0 days' });
  await editCommit(root, 0, (actions) => {
    actions.find(({ commitInfo }) => commitInfo).commitInfo.timestamp = oldTime.getTime();
  });
  await makeOld(root, commit(0));
  assert.deepEqual(await table.metadataCleanupDryRun(), []);
});
