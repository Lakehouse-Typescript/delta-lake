import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, openTable, s } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const empty = new Uint8Array();
const invalid = { deltaCode: 'INVALID_ARGUMENT', message: /empty partition value/ };

test('binary partition writes preserve the distinction between empty bytes and SQL null', async (t) => {
  const path = await tempDirectory(t, 'delta-binary-partition-');
  const schema = s.struct({ id: s.integer(), key: s.binary(), payload: s.binary() });
  const row = { id: 1, key: empty, payload: empty };
  await assert.rejects(createTable(path, schema, { partitionBy: ['key'], rows: [row] }), invalid);

  const valid = { ...row, key: Uint8Array.of(65) };
  const table = await createTable(path, schema, { partitionBy: ['key'], rows: [valid] });
  const batch = { rowCount: 1, columns: { id: [2], key: [empty], payload: [empty] } };
  await assert.rejects(table.append(batch), invalid);
  await assert.rejects(table.overwriteBatches([batch]), invalid);
  await assert.rejects(table.update({ where: 'id = 1', values: { key: empty } }), invalid);
  const reopened = await openTable(path);
  assert.equal(reopened.version, table.version);
  assert.deepEqual(await reopened.read(), [valid]);
});

test('dynamic overwrite with empty bytes leaves the mapped null partition intact', async (t) => {
  const path = await tempDirectory(t, 'delta-binary-overwrite-');
  const schema = s.struct({ id: s.integer(), region: s.string(), key: s.binary().nullable() });
  const rows = [{ id: 1, region: 'east', key: null }, { id: 2, region: 'east', key: Uint8Array.of(65) }];
  const table = await createTable(path, schema, {
    partitionBy: ['region', 'key'], columnMapping: 'id', changeDataFeed: true, rows,
  });
  const options = { dynamicPartitions: true };
  await assert.rejects(table.overwrite([{ id: 3, region: 'east', key: empty }], options), invalid);
  const reopened = await openTable(path);
  assert.equal(reopened.version, table.version);
  assert.deepEqual(await reopened.read(), rows);

  const replacement = { id: 4, region: 'east', key: null };
  const updated = await reopened.overwrite([replacement], options);
  assert.deepEqual((await updated.read()).toSorted((a, b) => a.id - b.id), [rows[1], replacement]);
  assert.deepEqual(await Array.fromAsync(updated.changesSince(table.version), row => [row._change_type, row.id, row.key]),
    [['insert', 4, null], ['delete', 1, null]]);
});
