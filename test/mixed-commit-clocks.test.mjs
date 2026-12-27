import assert from 'node:assert/strict';
import { utimes } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, openTable, s } from '../dist/index.js';
import { encodeCommit, versionAtTimestamp } from '../dist/log.js';
import { tempDirectory } from './temp-directory.mjs';

test('limited history reads only requested commits when timestamps are recorded in the log', async t => {
  class CountingStorage extends FileStorage {
    commits = [];
    listings = 0;
    async read(key, ...rest) {
      if (/\/\d{20}\.json$/.test(key)) {this.commits.push(key);}
      return super.read(key, ...rest);
    }
    async list(...args) {this.listings++; return super.list(...args);}
    async listWithModificationTimes() {assert.fail('recorded timestamps need no file times');}
  }
  const root = await tempDirectory(t, 'delta-history-limit-');
  let table = await createTable(root, s.struct({ id: s.integer() }), { inCommitTimestamps: true });
  for (const id of [1, 2, 3]) {table = await table.append([{ id }]);}
  await table.checkpoint();
  const storage = new CountingStorage(root);
  const reopened = await openTable(storage);
  storage.commits.length = 0;
  storage.listings = 0;
  assert.deepEqual(await reopened.history({ limit: 0 }), []);
  assert.equal(storage.listings, 0);
  assert.deepEqual(storage.commits, []);
  const [last] = await reopened.history({ limit: 1 });
  assert.equal(last.version, 3n);
  assert.equal(last.timestamp, last.inCommitTimestamp);
  assert.deepEqual(storage.commits, ['_delta_log/00000000000000000003.json']);
});

test('history, time travel and changes keep recorded timestamps when a legacy commit has a later mtime', async (t) => {
  const root = await tempDirectory(t, 'delta-mixed-clocks-');
  const initial = await createTable(root, s.struct({ id: s.integer() }), { changeDataFeed: true });
  const legacy = await initial.append([{ id: 1 }]);
  const enabled = await legacy.setProperties({ 'delta.enableInCommitTimestamps': 'true' });
  const latest = await enabled.append([{ id: 2 }]);
  await latest.checkpoint();
  const first = Number(enabled.metadata.configuration['delta.inCommitTimestampEnablementTimestamp']);
  const future = new Date(first + 120_000);
  await utimes(join(root, '_delta_log', '00000000000000000000.json'), future, future);

  const reopened = await openTable(root);
  const [append, enablement] = await reopened.history({ limit: 2 });
  assert.equal(enablement.timestamp, first);
  assert.equal(append.timestamp, append.inCommitTimestamp);
  assert.equal((await reopened.atTimestamp(first)).version, enabled.version);
  assert.equal((await reopened.atTimestamp(append.timestamp)).version, latest.version);
  const [change] = await Array.fromAsync(reopened.changes(latest.version));
  assert.equal(change._commit_timestamp.getTime(), append.timestamp);
});

test('time travel searches only the eligible clock range and honors the recorded cutover', async () => {
  const commits = new Map();
  const files = new Map();
  for (const [version, time] of [[0n, 10], [1n, 20], [2n, 30], [3n, 40]]) {
    const info = version < 2n ? { timestamp: time } : { inCommitTimestamp: time };
    const [key, bytes] = encodeCommit(version, [{ commitInfo: info }]);
    commits.set(version, key.slice('_delta_log/'.length));
    files.set(key, bytes);
  }
  const state = {
    protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['inCommitTimestamp'] },
    metadata: { configuration: {
      'delta.enableInCommitTimestamps': 'true',
      'delta.inCommitTimestampEnablementVersion': '2',
      'delta.inCommitTimestampEnablementTimestamp': '30',
    } },
  };
  const index = { commits, modificationTimes: new Map(), latest: 3n };
  const reads = [];
  const storage = { async read(key) { reads.push(key); return files.get(key); } };
  assert.equal(await versionAtTimestamp(storage, index, 35, state), 2n);
  assert.deepEqual(reads.sort(), [...files.keys()].slice(2));
  reads.length = 0;
  assert.equal(await versionAtTimestamp(storage, index, 29, state), 1n);
  assert.deepEqual(reads.sort(), [...files.keys()].slice(0, 2));
  await assert.rejects(versionAtTimestamp(storage, index, 41, state), /outside the available/);

  // An unsupported latest protocol can require discovering enablement directly from the commits.
  index.modificationTimes.set(0n, 100);
  assert.equal(await versionAtTimestamp(storage, index, 30), 2n);
});
