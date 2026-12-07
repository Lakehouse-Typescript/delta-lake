import assert from 'node:assert/strict';
import { lstat, mkdir, readFile, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { test } from 'node:test';
import { FileStorage, syncPublishedDirectories } from '../dist/fs-storage.js';
import { ensureDataExists, metadataCleanupCandidates, removeMetadataCleanupCandidates, removeVacuumCandidates, vacuumCandidates } from '../dist/maintenance.js';
import { encodeCommit } from '../dist/log.js';
import { tempDirectory } from './temp-directory.mjs';

test('removes only unchanged in-root candidates and tolerates missing entries', async (t) => {
  const root = await tempDirectory(t, 'delta-vacuum-remove-');
  const outside = await tempDirectory(t, 'delta-vacuum-outside-');
  const storage = new FileStorage(root);
  await writeFile(join(root, 'safe.parquet'), 'safe');
  await writeFile(join(root, 'changed.parquet'), 'changed');
  await writeFile(join(outside, 'outside.parquet'), 'external');
  await symlink(join(outside, 'outside.parquet'), join(root, 'alias.parquet'));
  const safeTime = (await storage.stat('safe.parquet')).modifiedAt;
  const aliasTime = (await lstat(join(root, 'alias.parquet'))).mtimeMs;
  const removed = await removeVacuumCandidates(storage, [
    { key: 'missing.parquet', modifiedAt: 0 },
    { key: 'alias.parquet', modifiedAt: aliasTime },
    { key: 'changed.parquet', modifiedAt: -1 },
    { key: 'safe.parquet', modifiedAt: safeTime },
  ]);
  assert.deepEqual(removed, ['safe.parquet']);
  await assert.rejects(storage.stat('safe.parquet'), { code: 'ENOENT' });
  assert.equal((await lstat(join(root, 'alias.parquet'))).isSymbolicLink(), true);
  assert.equal(await readFile(join(outside, 'outside.parquet'), 'utf8'), 'external');
  assert.equal((await storage.stat('changed.parquet')).size, 'changed'.length);
});

test('reports removal and directory sync failures together', async (t) => {
  const root = await tempDirectory(t, 'delta-vacuum-failures-');
  const storage = new FileStorage(root, { syncWrites: false });
  await writeFile(join(root, 'first.parquet'), 'first');
  await writeFile(join(root, 'second.parquet'), 'second');
  const firstTime = (await storage.stat('first.parquet')).modifiedAt;
  const secondTime = (await storage.stat('second.parquet')).modifiedAt;
  const remove = storage.remove.bind(storage);
  const removalError = new Error('remove failed');
  const syncError = new Error('sync failed');
  storage.remove = async (key) => {
    if (key === 'second.parquet') {throw removalError;}
    return remove(key);
  };
  storage[syncPublishedDirectories] = async () => { throw syncError; };
  await assert.rejects(removeVacuumCandidates(storage, [
    { key: 'first.parquet', modifiedAt: firstTime },
    { key: 'second.parquet', modifiedAt: secondTime },
  ]), (error) => error instanceof AggregateError && error.errors[0] === removalError && error.errors[1] === syncError);
  await assert.rejects(removeVacuumCandidates({}, []), /does not support safe file removal/);
});

test('rethrows a standalone removal failure', async (t) => {
  const root = await tempDirectory(t, 'delta-vacuum-single-failure-');
  const storage = new FileStorage(root);
  await writeFile(join(root, 'blocked.parquet'), 'blocked');
  const modifiedAt = (await storage.stat('blocked.parquet')).modifiedAt;
  const failure = new Error('remove failed');
  storage.remove = async () => { throw failure; };
  await assert.rejects(removeVacuumCandidates(storage, [{ key: 'blocked.parquet', modifiedAt }]),
    (error) => error === failure);
});

test('removes matching files through a non-filesystem storage backend', async () => {
  const removed = [];
  const storage = {
    async stat(key) { return { size: 1, modifiedAt: key === 'same.parquet' ? 5 : 6 }; },
    async remove(key) { removed.push(key); },
  };
  assert.deepEqual(await removeVacuumCandidates(storage, [
    { key: 'same.parquet', modifiedAt: 5 }, { key: 'changed.parquet', modifiedAt: 5 },
  ]), ['same.parquet']);
  assert.deepEqual(removed, ['same.parquet']);
});

test('rechecks metadata candidates before removal and tolerates files disappearing', async () => {
  const counts = new Map();
  const removed = [];
  const storage = {
    async stat(key) {
      const count = counts.get(key) ?? 0;
      counts.set(key, count + 1);
      if (key === 'missing-first' || key === 'missing-second' && count > 0) {
        throw Object.assign(new Error('missing'), { code: 'ENOENT' });
      }
      if (key === 'changed-size' && count > 0) {return { size: 2, modifiedAt: 5 };}
      if (key === 'changed-time' && count > 0) {return { size: 1, modifiedAt: 6 };}
      return { size: 1, modifiedAt: key === 'missing-time' ? undefined : 5 };
    },
    async remove(key) {
      if (key === 'missing-remove') {throw Object.assign(new Error('missing'), { code: 'ENOENT' });}
      removed.push(key);
    },
  };
  const candidates = ['missing-first', 'missing-second', 'changed-size', 'changed-time', 'missing-time', 'missing-remove', 'kept']
    .sort();
  assert.deepEqual(await removeMetadataCleanupCandidates(storage, candidates), ['kept', 'missing-time']);
  assert.deepEqual(removed, ['kept', 'missing-time']);
  await assert.rejects(removeMetadataCleanupCandidates({}, []), /does not support safe metadata cleanup/);

  await assert.rejects(removeMetadataCleanupCandidates({
    async stat() {throw new Error('metadata stat failed');}, async remove() {},
  }, ['broken']), /metadata stat failed/);
  await assert.rejects(removeMetadataCleanupCandidates({
    async stat() {return { size: 1 };}, async remove() {throw new Error('metadata remove failed');},
  }, ['remove-failed']), /metadata remove failed/);
});

test('checks local and external data through stat or a one-byte read fallback', async () => {
  const calls = [];
  await ensureDataExists({
    async stat(key) { calls.push(['stat', key]); return { size: 3 }; },
    async statExternal(uri) { calls.push(['external', uri]); return { size: 3 }; },
    async read(key, range) { calls.push(['read', key, range]); return Uint8Array.of(1); },
  }, 'file:///tmp/example.parquet');
  await ensureDataExists({ async read(key, range) { calls.push(['read', key, range]); return Uint8Array.of(1); } }, 'folder/file.parquet');
  assert.deepEqual(calls, [
    ['external', 'file:///tmp/example.parquet'],
    ['read', 'folder/file.parquet', { start: 0, end: 1 }],
  ]);
});

test('filters vacuum paths and accepts only configured partition directories', async () => {
  const state = {
    version: 0n,
    protocol: { minReaderVersion: 1, minWriterVersion: 2 },
    metadata: { configuration: {}, partitionColumns: ['_part'] },
    schema: { type: 'struct', fields: [{ name: '_part', type: 'string', nullable: true, metadata: {} }] },
    active: new Map(), removed: new Map(),
  };
  const commit = encodeCommit(0n, [{ commitInfo: { timestamp: 1 } }])[1];
  const storage = {
    async list(directory) {
      return directory === '_delta_log' ? [{ name: '00000000000000000000.json', modifiedAt: 1 }] : [];
    },
    async read() { return commit; },
    async *walk() {
      for (const key of [
        '_part=west/data.parquet', '_other=west/data.parquet', '_change_data/change.parquet',
        '_delta_log/00000000000000000000.json', '.hidden/data.parquet', 'deletion_vector_bad.bin',
        'deletion_vector_12345678-1234-1234-1234-123456789abc.bin',
      ]) {yield { key, modifiedAt: 0 };}
    },
  };
  const candidates = await vacuumCandidates(storage, state, { retentionHours: 0, enforceRetention: false });
  assert.deepEqual(candidates.map(({ key }) => key), [
    '_part=west/data.parquet', '_change_data/change.parquet',
    'deletion_vector_12345678-1234-1234-1234-123456789abc.bin',
  ]);
  await assert.rejects(vacuumCandidates(storage, state, { retentionHours: Number.MAX_SAFE_INTEGER }), /outside its supported range/);
  assert.deepEqual(await vacuumCandidates({ ...storage, async *walk() {} }, state, { retentionHours: 0, enforceRetention: false }), []);
});

test('skips external vacuum aliases on non-filesystem storage and handles undated logs', async () => {
  const state = {
    version: 0n,
    protocol: { minReaderVersion: 1, minWriterVersion: 2 },
    metadata: { configuration: {}, partitionColumns: [] },
    schema: { type: 'struct', fields: [] },
    active: new Map([['external.parquet', { path: 's3://bucket/external.parquet' }]]), removed: new Map(),
  };
  assert.deepEqual(await vacuumCandidates({ async *walk() { yield { key: 'orphan.parquet', modifiedAt: 0 }; } },
    state, { retentionHours: 0, enforceRetention: false }), []);

  const [, bytes] = encodeCommit(0n, [{ commitInfo: { operation: 'WRITE' } }]);
  const undated = {
    async list() { return [{ name: '00000000000000000000.json' }]; },
    async read() { return bytes; },
  };
  assert.deepEqual(await metadataCleanupCandidates(undated, {
    ...state, active: new Map(), metadata: { ...state.metadata, configuration: {} },
  }), []);
});

test('binary-searches in-commit timestamps across the retention cutoff', async () => {
  const day = 86_400_000;
  const cutoff = Math.floor(Date.now() / day) * day;
  const versions = [0n, 1n, 2n, 3n];
  const paths = new Map();
  const entries = versions.map((version) => {
    const name = `${version.toString().padStart(20, '0')}.json`;
    const info = version === 0n
      ? { timestamp: cutoff - 4 * day }
      : { timestamp: cutoff - day, inCommitTimestamp: version === 3n ? cutoff + 1 : cutoff - Number(4n - version) * day };
    paths.set(`_delta_log/${name}`, encodeCommit(version, [{ commitInfo: info }])[1]);
    return { name, modifiedAt: cutoff - 4 * day };
  });
  const reads = [];
  const storage = {
    async list(directory) { return directory === '_delta_log' ? entries : []; },
    async read(key) { reads.push(key); return paths.get(key); },
  };
  const state = {
    version: 3n,
    protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['inCommitTimestamp'] },
    metadata: { configuration: {
      'delta.logRetentionDuration': 'interval 0 days',
      'delta.enableInCommitTimestamps': 'true',
      'delta.inCommitTimestampEnablementVersion': '1',
      'delta.inCommitTimestampEnablementTimestamp': String(cutoff - 4 * day),
    }, partitionColumns: [] },
    schema: { type: 'struct', fields: [] },
    active: new Map(), removed: new Map(),
  };

  assert.deepEqual(await metadataCleanupCandidates(storage, state), []);
  assert.deepEqual(reads, [
    `_delta_log/${versions[2].toString().padStart(20, '0')}.json`,
    `_delta_log/${versions[3].toString().padStart(20, '0')}.json`,
  ]);
});

test('handles a missing staged log file and refuses uncovered extended-retention vacuum', async () => {
  const state = {
    version: 0n,
    protocol: { minReaderVersion: 1, minWriterVersion: 2 },
    metadata: { configuration: { 'delta.logRetentionDuration': 'interval 0 days',
      'delta.deletedFileRetentionDuration': 'interval 0 hours' }, partitionColumns: [] },
    schema: { type: 'struct', fields: [] }, active: new Map(), removed: new Map(),
  };
  const staged = '.delta-123e4567-e89b-12d3-a456-426614174000.tmp';
  const missing = Object.assign(new Error('missing'), { code: 'ENOENT' });
  const storage = {
    async list(directory) { return directory === '_delta_log' ? [{ name: staged }] : []; },
    async stat() { throw missing; },
  };
  assert.deepEqual(await metadataCleanupCandidates(storage, state), []);

  const orphanStorage = {
    async list() { return []; },
    async *walk() { yield { key: 'old.parquet', modifiedAt: 0 }; },
  };
  assert.deepEqual(await vacuumCandidates(orphanStorage, state, { retentionHours: 1 }), []);
});

test('rethrows staged-file stat failures that are not missing-file errors', async () => {
  const state = {
    version: 0n,
    protocol: { minReaderVersion: 1, minWriterVersion: 2 },
    metadata: { configuration: { 'delta.logRetentionDuration': 'interval 0 days' }, partitionColumns: [] },
    schema: { type: 'struct', fields: [] }, active: new Map(), removed: new Map(),
  };
  const failure = new Error('staged file stat failed');
  await assert.rejects(metadataCleanupCandidates({
    async list(directory) {
      return directory === '_delta_log' ? [{ name: '.delta-123e4567-e89b-12d3-a456-426614174000.tmp' }] : [];
    },
    async stat() { throw failure; },
  }, state), (error) => error === failure);
});

test('resolves absolute filesystem aliases and skips missing and remote references', async (t) => {
  const root = await tempDirectory(t, 'delta-vacuum-aliases-');
  await mkdir(join(root, '_delta_log'));
  await writeFile(join(root, 'protected.parquet'), 'protected');
  const storage = new FileStorage(root);
  storage.walk = async function* () {
    yield { key: 'protected.parquet', modifiedAt: 0 };
    yield { key: 'orphan.parquet', modifiedAt: 0 };
  };
  const state = {
    version: 0n,
    protocol: { minReaderVersion: 1, minWriterVersion: 2 },
    metadata: { configuration: {}, partitionColumns: [] },
    schema: { type: 'struct', fields: [] },
    active: new Map([
      ['absolute', { path: join(root, 'protected.parquet') }],
      ['missing', { path: `file://${join(root, 'missing.parquet')}` }],
      ['remote', { path: 's3://bucket/object.parquet' }],
    ]),
    removed: new Map(),
  };
  assert.deepEqual((await vacuumCandidates(storage, state, { retentionHours: 0, enforceRetention: false }))
    .map(({ key }) => key), ['orphan.parquet']);
});
