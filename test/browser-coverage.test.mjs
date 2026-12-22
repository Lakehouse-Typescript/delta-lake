import assert from 'node:assert/strict';
import { test } from 'node:test';

import { createTable, FileStorage, s } from '../dist/index.js';
import { BrowserDeltaTable, openTable } from '../dist/browser.js';
import { tempDirectory } from './temp-directory.mjs';

test('validates browser snapshot schemas on open and refresh', async (t) => {
  const location = await tempDirectory(t, 'delta-browser-schema-');
  const schema = s.struct({ id: s.integer() });
  const table = await createTable(location, schema, { columnMapping: 'name', rows: [{ id: 2 }] });
  const browser = await openTable(new FileStorage(location), { schema });
  assert.deepEqual(await browser.read(), [{ id: 2 }]);
  await table.renameColumn('id', 'eventId');
  await assert.rejects(browser.latest({ schema }), /schema mismatch.*\["id"\] is missing/);
  const latest = await browser.latest({ schema: s.struct({ eventId: s.integer() }) });
  assert.deepEqual(await latest.read(), [{ eventId: 2 }]);
});

const schema = {
  type: 'struct',
  fields: [
    { name: 'id', type: 'integer', nullable: false, metadata: {} },
    { name: 'region', type: 'string', nullable: true, metadata: {} },
    { name: 'label', type: 'string', nullable: true, metadata: {} },
  ],
};

const storageFor = async (t) => new FileStorage(await tempDirectory(t, 'delta-browser-coverage-'));

test('opens browser snapshots and reads projected, filtered, and partitioned rows', async (t) => {
  const storage = await storageFor(t);
  let table = await createTable(storage, schema, {
    partitionBy: ['region'],
    rows: [
      { id: 1, region: 'west', label: 'first' },
      { id: 2, region: 'east', label: null },
      { id: 3, region: null, label: 'third' },
    ],
  });
  const initialVersion = table.version;
  table = await table.append([{ id: 4, region: 'west', label: 'fourth' }]);

  const initial = await openTable(storage, { version: initialVersion });
  assert.equal(initial.version, initialVersion);
  assert.equal((await initial.read()).length, 3);
  const browser = await BrowserDeltaTable.open(storage);
  assert.equal(browser.version, table.version);
  assert.equal((await browser.latest()).version, table.version);
  const latestTimestamp = (await table.history())[0].timestamp;
  assert.equal((await openTable(storage, { timestamp: new Date(latestTimestamp) })).version, table.version);
  await assert.rejects(openTable(storage, { version: 0, timestamp: Date.now() }), { deltaCode: 'INVALID_ARGUMENT' });

  const copySchema = browser.schema;
  copySchema.fields[0].name = 'changed';
  assert.equal(browser.schema.fields[0].name, 'id');
  const files = browser.files();
  assert.ok(files.length > 0);
  files[0].path = 'changed.parquet';
  assert.notEqual(browser.files()[0].path, 'changed.parquet');

  assert.deepEqual(await browser.read({ columns: ['id'], where: { op: 'eq', column: 'region', value: 'west' } }), [
    { id: 1 }, { id: 4 },
  ]);
  assert.deepEqual(await browser.read({ columns: ['id'], where: { op: 'is-null', column: 'region' } }), [{ id: 3 }]);
  assert.deepEqual(await browser.read({ columns: ['label'], where: (row) => row.id > 2 }), [
    { label: 'third' }, { label: 'fourth' },
  ]);
  assert.deepEqual(await browser.read({ where: 'id > 2' }), [
    { id: 3, region: null, label: 'third' }, { id: 4, region: 'west', label: 'fourth' },
  ]);
  assert.deepEqual(await browser.read({ where: 'region IS NULL' }), [{ id: 3, region: null, label: 'third' }]);
  assert.deepEqual(await Array.fromAsync(browser.scan({ columns: ['id'], limit: 2 })), [{ id: 1 }, { id: 2 }]);
  assert.deepEqual(await browser.read({ limit: 0 }), []);

  const progress = [];
  const rows = await browser.read({ columns: ['id'], onProgress: (value) => progress.push(value) });
  assert.equal(rows.length, 4);
  assert.ok(progress.some(({ filesTotal }) => filesTotal === browser.files().length));
  await assert.rejects(browser.read({ columns: ['id', 'id'] }), /duplicates/);
  await assert.rejects(browser.read({ columns: ['unknown'] }), /Unknown Delta column/);
  await assert.rejects(browser.read({ where: 'id + 1' }), /Expected a Boolean SQL filter/);
  await assert.rejects(browser.read({ limit: -1 }), /Invalid Delta row limit/);
  const controller = new AbortController();
  controller.abort(new Error('browser scan stopped'));
  await assert.rejects(browser.read({ signal: controller.signal }), /browser scan stopped/);
  assert.equal(await openTable(storage).then((value) => value instanceof BrowserDeltaTable), true);
});


test('evaluates SQL on unprojected columns before returning the requested columns', async (t) => {
  const storage = await storageFor(t);
  const table = await createTable(storage, s.struct({ id: s.integer(), value: s.integer(), name: s.string() }), {
    rows: [
      { id: 1, value: 4, name: 'long' },
      { id: 2, value: 6, name: 'no' },
      { id: 3, value: 7, name: 'first' },
      { id: 4, value: 8, name: 'second' },
    ],
  });
  const browser = await openTable(storage);
  const options = { columns: ['id'], where: 'value > 5 AND length(name) > 3' };
  for (const reader of [table, browser]) {
    assert.deepEqual(await reader.read(options), [{ id: 3 }, { id: 4 }]);
    assert.deepEqual(await Array.fromAsync(reader.scan(options)), [{ id: 3 }, { id: 4 }]);
  }
  assert.deepEqual(await table.readColumnar(options), { rowCount: 2, columns: { id: new Int32Array([3, 4]) } });
});
