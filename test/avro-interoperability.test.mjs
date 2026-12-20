import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readAvro, writeAvro } from 'avro-type';
import { createTable, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const avroSchema = {
  type: 'record',
  name: 'OrderEvent',
  fields: [
    { name: 'id', type: 'long' },
    { name: 'revision', type: 'int' },
    { name: 'cents', type: 'long' },
    { name: 'shop', type: 'int' },
  ],
};

const deltaSchema = {
  type: 'struct',
  fields: [
    { name: 'id', type: 'long', nullable: false, metadata: {} },
    { name: 'revision', type: 'integer', nullable: false, metadata: {} },
    { name: 'cents', type: 'long', nullable: false, metadata: {} },
    { name: 'shop', type: 'integer', nullable: false, metadata: {} },
  ],
};

test('appends generated Avro records directly and reads them after reopening', async (t) => {
  const path = await tempDirectory(t, 'delta-avro-interop-');
  const bytes = writeAvro(avroSchema, [{ id: 125n, revision: 4, cents: 90_143n, shop: 0 }]);
  const records = [...readAvro(bytes).records];

  assert.notEqual(Object.getPrototypeOf(records[0]), Object.prototype);
  assert.deepEqual(Object.keys(records[0]), ['id', 'revision', 'cents', 'shop']);

  const table = await createTable(path, deltaSchema);
  const appended = await table.append(records);
  const reopened = await openTable(path);
  const rows = await reopened.read();

  assert.equal(appended.version, 1n);
  assert.deepEqual(rows.map(({ id, revision, cents, shop }) => [
    String(id), revision, String(cents), shop,
  ]), [['125', 4, '90143', 0]]);
});
