import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, openTable, s } from '../dist/index.js';
import { actionKey } from '../dist/protocol.js';
import { tempDirectory } from './temp-directory.mjs';

const version = (number) => String(number).padStart(20, '0');
const commit = (number) => `_delta_log/${version(number)}.json`;
const compacted = (first, last) => `_delta_log/${version(first)}.${version(last)}.compacted.json`;

async function compact(path, first, last) {
  const actions = new Map();
  for (let index = first; index <= last; index++) {
    const contents = await readFile(join(path, commit(index)), 'utf8');
    for (const line of contents.trim().split('\n')) {
      const action = JSON.parse(line);
      if (action.add || action.remove) {
        actions.set(`file:${actionKey(action.add ?? action.remove)}`, action);
      } else if (action.txn) {actions.set(`txn:${action.txn.appId}`, action);}
      else if (action.domainMetadata) {actions.set(`domain:${action.domainMetadata.domain}`, action);}
      else if (action.protocol) {actions.set('protocol', action);}
      else if (action.metaData) {actions.set('metaData', action);}
    }
  }
  return [...actions.values()].map((action) => JSON.stringify(action)).join('\n') + '\n';
}

class ObservedStorage extends FileStorage {
  reads = [];
  async read(key, ...args) {
    this.reads.push(key);
    return super.read(key, ...args);
  }
}

test('replays compacted actions for snapshots while preserving history and change data', async (t) => {
  const path = join(await tempDirectory(t, 'delta-log-compaction-'), 'table');
  const schema = s.struct({ id: s.integer() });
  const initial = await createTable(path, schema, {
    rows: [{ id: 1 }], changeDataFeed: true, inCommitTimestamps: true, rowTracking: true,
  });
  const appended = await initial.append([{ id: 2 }], { transaction: { appId: 'stream', version: 1 } });
  const updated = await appended.update({ where: 'id = 1', values: { id: 3 } });
  const expected = await updated.append([{ id: 4 }], { transaction: { appId: 'stream', version: 2 } });
  const expectedRows = await expected.read();
  const expectedHistory = await expected.history();
  const expectedChanges = await Array.fromAsync(expected.changes(0));
  const full = compacted(1, 3);
  await writeFile(join(path, full), await compact(path, 1, 3));

  const storage = new ObservedStorage(path);
  const base = await openTable(storage, { version: 0 });
  storage.reads.length = 0;
  const refreshed = await base.latest();
  assert.ok(storage.reads.includes(full));
  for (const index of [1, 2, 3]) {assert.equal(storage.reads.includes(commit(index)), false);}
  assert.deepEqual(await refreshed.read(), expectedRows);
  assert.equal(refreshed.transactionVersion('stream'), 2n);
  assert.deepEqual(await refreshed.history(), expectedHistory);
  assert.deepEqual(await Array.fromAsync(refreshed.changes(0)), expectedChanges);
  assert.deepEqual(await refreshed.read({ includeRowTracking: true }), await expected.read({ includeRowTracking: true }));

  storage.reads.length = 0;
  const historical = await refreshed.atVersion(2);
  assert.deepEqual(await historical.read(), await updated.read());
  assert.equal(storage.reads.includes(full), false);
  storage.reads.length = 0;
  assert.deepEqual(await (await openTable(storage)).read(), expectedRows);
  assert.ok(storage.reads.includes(full));

  const next = await refreshed.append([{ id: 5 }]);
  const [newest, previous] = await next.history({ limit: 2 });
  assert.ok(newest.inCommitTimestamp > previous.inCommitTimestamp);
  const tracked = await next.read({ includeRowTracking: true });
  const newId = tracked.find(({ id }) => id === 5)._metadata.row_id;
  assert.ok(tracked.filter(({ id }) => id !== 5).every(({ _metadata }) => _metadata.row_id < newId));
});

test('falls back to shorter compactions or commits when a compaction cannot be read', async (t) => {
  const path = join(await tempDirectory(t, 'delta-log-compaction-fallback-'), 'table');
  let table = await createTable(path, s.struct({ id: s.integer() }), { rows: [{ id: 0 }] });
  for (let id = 1; id <= 3; id++) {table = await table.append([{ id }]);}
  const short = compacted(1, 2);
  const long = compacted(1, 3);
  await writeFile(join(path, short), await compact(path, 1, 2));
  await writeFile(join(path, long), '{broken');
  const storage = new ObservedStorage(path);
  const reopened = await openTable(storage);
  assert.deepEqual(await reopened.read(), await table.read());
  assert.ok(storage.reads.includes(long));
  assert.ok(storage.reads.includes(short));
  assert.ok(storage.reads.includes(commit(3)));
  await writeFile(join(path, short), '');
  storage.reads.length = 0;
  assert.deepEqual(await (await openTable(storage)).read(), await table.read());
  for (const index of [1, 2, 3]) {assert.ok(storage.reads.includes(commit(index)));}
});

test('invalid compacted actions leave the original commit range available on open and refresh', async t => {
  const path = await tempDirectory(t, 'delta-compacted-actions-');
  const base = await createTable(path, s.struct({ id: s.integer() }), { rows: [{ id: 0 }] });
  const next = await base.append([{ id: 1 }]);
  const latest = await next.append([{ id: 2 }], { transaction: { appId: 'stream', version: 2 } });
  const file = join(path, compacted(1, 2));
  for (const invalid of [
    { commitInfo: { operation: 'WRITE' } },
    { checkpointMetadata: { version: 2 } },
    { sidecar: { path: 'other.parquet' } },
    { metaData: { ...base.metadata, schemaString: '{broken' } },
  ]) {
    await writeFile(file, JSON.stringify(invalid) + '\n');
    for (const snapshot of [await openTable(path), await base.latest()]) {
      assert.equal(snapshot.version, latest.version);
      assert.equal(snapshot.transactionVersion('stream'), 2n);
      assert.deepEqual(await snapshot.read(), [{ id: 0 }, { id: 1 }, { id: 2 }]);
    }
  }
});
