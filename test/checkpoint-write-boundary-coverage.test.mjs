import assert from 'node:assert/strict';
import { test } from 'node:test';

import { createTable, FileStorage, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

const directory = (t) => tempDirectory(t, 'delta-checkpoint-boundary-');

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
