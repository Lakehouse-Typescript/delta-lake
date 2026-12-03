import assert from 'node:assert/strict';
import { lstat, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { FileStorage, syncPublishedDirectories } from '../dist/fs-storage.js';
import { ensureDataExists, metadataCleanupCandidates, removeVacuumCandidates, vacuumCandidates } from '../dist/maintenance.js';
import { encodeCommit } from '../dist/log.js';

async function directory(t, prefix) {
  const root = await mkdtemp(join(tmpdir(), prefix));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test('removes only unchanged in-root candidates and tolerates missing entries', async (t) => {
  const root = await directory(t, 'delta-vacuum-remove-');
  const outside = await directory(t, 'delta-vacuum-outside-');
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
  const root = await directory(t, 'delta-vacuum-failures-');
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
  const root = await directory(t, 'delta-vacuum-single-failure-');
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
