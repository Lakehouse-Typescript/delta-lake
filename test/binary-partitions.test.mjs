import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, FileStorage, openTable, s } from '../dist/index.js';
import { openTable as openBrowserTable } from '../dist/browser.js';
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

for (const layout of ['dictionary', 'partition', 'mapped partition']) {
  test(`binary values are independent across rows and nested items in a ${layout}`, async (t) => {
    const path = await tempDirectory(t, 'delta-binary-reads-');
    const bytes = () => Uint8Array.of(97, 98, 99);
    const schema = s.struct({ id: s.integer(), key: s.binary(), items: s.array(s.binary()) });
    const rows = Array.from({ length: 300 }, (_, id) => ({ id, key: bytes(), items: [bytes(), bytes()] }));
    const table = await createTable(path, schema, {
      rows, changeDataFeed: true, partitionBy: layout === 'dictionary' ? [] : ['key'],
      ...(layout === 'mapped partition' ? { columnMapping: 'id' } : {}),
    });

    const selected = table.selectFiles(table.files().map((file) => file.path));
    const projected = selected.scanColumnar({ columns: ['key'], batchSize: 1 });
    (await projected.next()).value.columns.key[0][0] = 68;
    assert.deepEqual((await projected.next()).value.columns.key[0], bytes());
    await projected.return();

    const edit = (row) => {
      row.key[0] = 68;
      row.items[0][0] = 68;
      assert.deepEqual(row.items[1], bytes());
    };
    const read = await table.read();
    edit(read[0]);
    assert.deepEqual(read[1], rows[1]);
    const stream = table.scan();
    edit((await stream.next()).value);
    assert.deepEqual((await stream.next()).value, rows[1]);
    await stream.return();

    const browser = await openBrowserTable(new FileStorage(path));
    const browserRows = await browser.read();
    edit(browserRows[0]);
    assert.deepEqual(browserRows[1], rows[1]);
    const changes = await Array.fromAsync(table.changes(0));
    edit(changes[0]);
    assert.deepEqual(changes[1].key, bytes());
    assert.deepEqual(changes[1].items, rows[1].items);
    const { columns } = await table.readColumnar();
    edit({ key: columns.key[0], items: columns.items[0] });
    assert.deepEqual(columns.key[1], bytes());
    assert.deepEqual(columns.items[1], rows[1].items);

    await table.overwrite(read);
    const persisted = await (await openTable(path)).read();
    edit(rows[0]);
    assert.deepEqual(persisted.toSorted((a, b) => a.id - b.id), rows);
  });
}
