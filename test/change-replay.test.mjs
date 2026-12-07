import assert from 'node:assert/strict';
import { test } from 'node:test';

import { createTable, FileStorage, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

class TrackLogReads extends FileStorage {
  commits = new Map();

  read(key, range) {
    if (/^_delta_log\/\d{20}\.json$/.test(key)) {this.commits.set(key, (this.commits.get(key) ?? 0) + 1);}
    return super.read(key, range);
  }
}

const storageFor = async (t) => new TrackLogReads(await tempDirectory(t, 'delta-changes-'));

test('a change feed visits each commit once as its range grows', async (t) => {
  const storage = await storageFor(t);
  let table = await createTable(storage, schema, { changeDataFeed: true, rows: [{ id: 0 }] });
  for (let id = 1; id <= 64; id++) {table = await table.append([{ id }]);}

  for (const end of [32, 64]) {
    storage.commits.clear();
    const changes = await Array.fromAsync(table.changes(1, end));
    assert.deepEqual(changes.map(({ id }) => id), Array.from({ length: end }, (_, index) => index + 1));
    assert.equal(storage.commits.size, end + 1);
    assert.ok([...storage.commits.values()].every((reads) => reads === 1));
  }
});

test('a change feed can start at a retained checkpoint when preimages are available', async (t) => {
  const storage = await storageFor(t);
  let table = await createTable(storage, schema, { changeDataFeed: true, rows: [{ id: 1 }] });
  table = await table.update({ where: () => true, values: { id: 2 } });
  await table.checkpoint();
  await storage.remove('_delta_log/00000000000000000000.json');
  table = await table.append([{ id: 3 }]);

  const changes = await Array.fromAsync((await openTable(storage)).changes(1, 2));
  assert.deepEqual(changes.map(({ id, _change_type, _commit_version }) => [id, _change_type, _commit_version]), [
    [1, 'update_preimage', 1n], [2, 'update_postimage', 1n], [3, 'insert', 2n],
  ]);
});

test('the change feed resolves a remove against the preceding snapshot', async (t) => {
  const storage = await storageFor(t);
  let table = await createTable(storage, schema, { changeDataFeed: true, rows: [{ id: 1 }] });
  table = await table.append([{ id: 2 }]);
  const changesSince = await Array.fromAsync(table.changesSince(0n));
  assert.ok(changesSince.some(({ id, _change_type }) => id === 2 && _change_type === 'insert'));
  table = await table.restore(0);
  const changes = await Array.fromAsync(table.changes(2, 2));
  assert.deepEqual(changes.map(({ id, _change_type, _commit_version }) => [id, _change_type, _commit_version]), [
    [2, 'delete', 2n],
  ]);
});
