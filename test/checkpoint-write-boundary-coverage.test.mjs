import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, openTable } from '../dist/index.js';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

async function directory(t) {
  const root = await mkdtemp(join(tmpdir(), 'delta-checkpoint-boundary-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test('handles duplicate classic checkpoints and read-only checkpoint storage', async (t) => {
  const root = await directory(t);
  const storage = new FileStorage(root);
  const table = await createTable(storage, schema);
  const first = await table.checkpoint();
  assert.equal(await table.checkpoint(), first);

  const readOnlyStorage = {
    list: storage.list.bind(storage),
    listFrom: storage.listFrom.bind(storage),
    directoryIdentity: storage.directoryIdentity.bind(storage),
    read: storage.read.bind(storage),
    stat: storage.stat.bind(storage),
    walk: storage.walk.bind(storage),
  };
  const readOnly = await openTable(readOnlyStorage);
  await assert.rejects(readOnly.checkpoint(), /storage is read-only/);
});

test('reports a failed V2 checkpoint publication after serialization', async (t) => {
  const root = await directory(t);
  const storage = new FileStorage(root);
  const table = await createTable(storage, schema, { checkpointPolicy: 'v2' });
  storage.create = async () => false;
  await assert.rejects(table.checkpoint({ format: 'v2' }), /checkpoint path already exists/);
});
