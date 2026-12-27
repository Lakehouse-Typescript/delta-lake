import assert from 'node:assert/strict';
import { rename } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { createTable, FileStorage, openTable, VARIANT_NULL, variantScalarValue } from '../dist/index.js';
import { readCommit } from '../dist/log.js';
import { readParquetRecords } from '../dist/parquet.js';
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

test('a pinned change feed rejects a replacement table before and during replay', async (t) => {
  const root = await tempDirectory(t, 'delta-changes-replaced-');
  const path = join(root, 'table');
  const create = async (id) => (await createTable(path, schema, {
    changeDataFeed: true, rows: [{ id }],
  })).append([{ id: id + 1 }]);
  const original = await create(1);
  await original.checkpoint();
  const disk = new FileStorage(path);
  const withoutDirectoryId = await openTable({
    list: disk.list.bind(disk), read: disk.read.bind(disk), stat: disk.stat.bind(disk),
  });
  const feed = (await openTable(path)).changes(0);
  assert.equal((await feed.next()).value.id, 1);
  await rename(path, join(root, 'archived'));
  const replacement = await create(101);
  assert.equal(original.version, replacement.version);
  assert.notEqual(original.metadata.id, replacement.metadata.id);
  await assert.rejects(feed.next(), { deltaCode: 'VERSION_ERROR', message: /identity changed/ });
  await assert.rejects(withoutDirectoryId.changesSince(0).next(), { deltaCode: 'VERSION_ERROR', message: /identity changed/ });
  assert.deepEqual(await Array.fromAsync(replacement.changesSince(0), (row) => row.id), [102]);
});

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

const payload = { name: 'payload', type: 'variant', nullable: true, metadata: {} };
const withPayload = { type: 'struct', fields: [...schema.fields, payload] };

test('change files and inferred changes expose the same Variant values as reads', async (t) => {
  const storage = await storageFor(t);
  const nested = { name: 'nested', type: { type: 'struct', fields: [payload] }, nullable: true, metadata: {} };
  const layout = { type: 'struct', fields: [...withPayload.fields, nested] };
  const rows = [
    { id: 1, payload: { items: [true, null] }, nested: { payload: VARIANT_NULL } },
    { id: 2, payload: VARIANT_NULL, nested: { payload: null } },
    { id: 3, payload: null, nested: null },
  ];
  const table = await createTable(storage, layout, {
    changeDataFeed: true, deletionVectors: true, columnMapping: 'name', rows,
  });
  const values = (changes) => changes.map(({ id, payload, nested }) => ({ id, payload, nested }));
  assert.deepEqual(values(await Array.fromAsync(table.changes(0))), await table.read());

  const updated = await table.update({ where: 'id = 1', values: { payload: 'new' } });
  const changes = await Array.fromAsync(updated.changesSince(0));
  assert.deepEqual(changes.map(row => row._change_type), ['update_preimage', 'update_postimage']);
  assert.deepEqual(values(changes), [rows[0], { ...rows[0], payload: 'new' }]);

  const restored = await updated.restore(0);
  const inferred = await Array.fromAsync((await openTable(storage)).changes(restored.version));
  assert.deepEqual(inferred.map(row => row._change_type), ['delete', 'insert']);
  assert.deepEqual(values(inferred), [{ ...rows[0], payload: 'new' }, rows[0]]);
});

test('full overwrite preserves the original Variant encoding in change feed deletes', async (t) => {
  const storage = await storageFor(t);
  const scalars = [
    { type: 'uuid', value: '123e4567-e89b-12d3-a456-426614174000' },
    { type: 'float', value: 1.25 },
    { type: 'time', value: 123n },
  ];
  const table = await createTable(storage, withPayload, {
    changeDataFeed: true, rows: scalars.map((scalar, id) => ({ id, payload: variantScalarValue(scalar) })),
  });
  const original = await readParquetRecords(storage, table.files()[0].path);
  const overwritten = await table.overwrite([{ id: 3, payload: null }]);
  const actions = await readCommit(storage, overwritten.version);
  const { cdc } = actions.find(action => action.cdc);
  const stored = await readParquetRecords(storage, cdc.path);
  const deleted = stored.filter(row => row._change_type === 'delete');
  assert.deepEqual(deleted.map(row => row.payload), original.map(row => row.payload));
  assert.deepEqual(stored.filter(row => row._change_type === 'insert'), [{ id: 3, payload: null, _change_type: 'insert' }]);
});

test('streaming overwrite preserves Variant bytes across change feed delete files', async (t) => {
  const storage = await storageFor(t);
  const nested = { name: 'nested', type: { type: 'struct', fields: [payload] }, nullable: false, metadata: {} };
  const layout = { type: 'struct', fields: [...withPayload.fields, nested] };
  const uuid = variantScalarValue({ type: 'uuid', value: '123e4567-e89b-12d3-a456-426614174000' });
  const time = variantScalarValue({ type: 'time', value: 123n });
  const float = variantScalarValue({ type: 'float', value: 1.25 });
  const table = await createTable(storage, layout, { changeDataFeed: true, rows: [
    { id: 1, payload: uuid, nested: { payload: time } },
    { id: 2, payload: float, nested: { payload: { values: [uuid, time] } } },
  ] });
  const original = await readParquetRecords(storage, table.files()[0].path);
  const overwritten = await table.overwriteBatches([], { maxRowsPerFile: 1 });
  const actions = await readCommit(storage, overwritten.version);
  const files = actions.flatMap(action => action.cdc ? [action.cdc] : []);
  assert.equal(files.length, 2);
  const deleted = await Promise.all(files.map(file => readParquetRecords(storage, file.path)));
  assert.deepEqual(deleted.flat(), original.map(row => ({ ...row, _change_type: 'delete' })));
});

test('mutating a change timestamp cannot affect other rows of the same commit', async (t) => {
  const table = await createTable(await storageFor(t), schema, { changeDataFeed: true, rows: [{ id: 1 }, { id: 2 }] });
  const updated = await table.update({ where: 'id = 1', values: { id: 3 } });
  for (const version of [0, 1]) {
    const changes = updated.changes(version, version);
    const first = (await changes.next()).value;
    const time = first._commit_timestamp.getTime();
    first._commit_timestamp.setTime(time + 1);
    const second = (await changes.next()).value;
    assert.equal(second._commit_timestamp.getTime(), time);
    assert.equal((await changes.next()).done, true);
  }
});
