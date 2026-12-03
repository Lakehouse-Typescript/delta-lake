import assert from 'node:assert/strict';
import { mkdtemp, readdir, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, DeltaCommitOutcomeUnknownError, FileStorage } from '../dist/index.js';
import { stageFile, syncPublishedDirectories } from '../dist/fs-storage.js';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

async function storageFor(t) {
  const path = await mkdtemp(join(tmpdir(), 'delta-commit-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return new FileStorage(join(path, 'new', 'table'));
}

test('links data and change files before the log and syncs the log before returning', async (t) => {
  const storage = await storageFor(t);
  let table = await createTable(storage, schema, { rows: [{ id: 1 }], changeDataFeed: true });
  const sync = storage[syncPublishedDirectories].bind(storage);
  const commit = '_delta_log/00000000000000000001.json';
  const barriers = [];
  storage[syncPublishedDirectories] = async (keys) => {
    barriers.push([...keys]);
    if (keys.includes(commit)) {assert.ok((await readFile(join(storage.root, commit))).length);}
    else {
      await assert.rejects(readFile(join(storage.root, commit)), { code: 'ENOENT' });
      for (const key of keys) {assert.ok((await readFile(join(storage.root, key))).length);}
    }
    await sync(keys);
  };
  table = await table.update(() => true, { id: 2 });
  assert.equal(table.version, 1n);
  assert.equal(barriers.length, 2);
  assert.equal(barriers[0].some((key) => key.startsWith('part-')), true);
  assert.equal(barriers[0].some((key) => key.startsWith('_change_data/')), true);
  assert.deepEqual(barriers[1], [commit]);
});

test('a failure before log publication removes newly linked files', async (t) => {
  const storage = await storageFor(t);
  const table = await createTable(storage, schema, { rows: [{ id: 1 }] });
  const original = await readdir(storage.root);
  const failure = new Error('data directory sync failed');
  storage[syncPublishedDirectories] = async () => { throw failure; };
  await assert.rejects(table.append([{ id: 2 }]), (error) => error === failure);
  assert.deepEqual((await readdir(storage.root)).sort(), original.sort());
  assert.deepEqual(await readdir(join(storage.root, '_delta_log')), ['00000000000000000000.json']);
  assert.deepEqual(await (await table.latest()).read(), [{ id: 1 }]);
});

test('a failure after log publication preserves the commit and its files', async (t) => {
  const storage = await storageFor(t);
  const table = await createTable(storage, schema, { rows: [{ id: 1 }] });
  const sync = storage[syncPublishedDirectories].bind(storage);
  const failure = new Error('log directory sync failed');
  storage[syncPublishedDirectories] = async (keys) => {
    if (keys.some((key) => key.startsWith('_delta_log/'))) {throw failure;}
    await sync(keys);
  };
  let commitId;
  await assert.rejects(table.append([{ id: 2 }]), (error) => {
    assert.ok(error instanceof DeltaCommitOutcomeUnknownError);
    assert.equal(error.version, 1n);
    assert.equal(error.cause, failure);
    commitId = error.commitId;
    return true;
  });
  const latest = await table.latest();
  assert.equal(latest.version, 1n);
  assert.equal((await latest.history(1))[0].txnId, commitId);
  assert.deepEqual(await latest.read(), [{ id: 1 }, { id: 2 }]);
});

test('retries an append after an engine without txnId wins the commit version', async (t) => {
  class CompetingStorage extends FileStorage {
    wroteCompetingCommit = false;
    async create(key, contents) {
      if (key === '_delta_log/00000000000000000001.json' && !this.wroteCompetingCommit) {
        this.wroteCompetingCommit = true;
        const otherEngineCommit = new TextEncoder().encode('{"commitInfo":{"operation":"OTHER"}}\n');
        assert.equal(await super.create(key, otherEngineCommit), true);
        return false;
      }
      return super.create(key, contents);
    }
  }

  const initial = await storageFor(t);
  const storage = new CompetingStorage(initial.root);
  let table = await createTable(storage, schema, { rows: [{ id: 1 }] });
  table = await table.append([{ id: 2 }], { retries: 1 });

  assert.equal(table.version, 2n);
  assert.deepEqual(await table.read(), [{ id: 1 }, { id: 2 }]);
  assert.equal((await readdir(storage.root)).filter((name) => name.endsWith('.parquet')).length, 2);
});

test('metadata-only staging failures are reported before publication', async (t) => {
  const storage = await storageFor(t);
  const table = await createTable(storage, schema);
  const failure = new Error('could not stage log');
  storage[stageFile] = async () => { throw failure; };
  await assert.rejects(table.setProperties({ example: 'value' }), (error) => error === failure);
  assert.equal((await table.latest()).version, 0n);
});
