import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { DateDay, Dictionary, Int32, makeData, makeVector, TimestampMicrosecond, vectorFromArray } from 'apache-arrow';
import { RecordBatch } from 'apache-arrow/recordbatch';
import { arrowBatchToRows } from '../dist/arrow-exchange-read.js';
import { columnarToArrowBatch } from '../dist/arrow-exchange.js';
import { createTable, FileStorage, openTable, s } from '../dist/index.js';
import { openTable as openBrowserTable } from '../dist/browser.js';
import { readDataRows, writeDataRows } from '../dist/parquet.js';
import { R2BindingStorage } from '../dist/r2-binding-storage.js';
import { parquetMetadata, rewriteParquetMetadata } from './parquet-utils.mjs';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type, metadata = {}) => ({ name, type, nullable: false, metadata });
const struct = (...fields) => ({ type: 'struct', fields });
const log = (root, version) => join(root, '_delta_log', String(version).padStart(20, '0') + '.json');
const readLog = async (root, version) => (await readFile(log(root, version), 'utf8')).trim().split('\n').map(JSON.parse);

test('preserves leading BOM characters in file statistics and deletes matching rows', async (t) => {
  const root = await tempDirectory(t, 'delta-bom-');
  const rows = Array.from({ length: 300 }, (_, id) => ({ id, text: '\uFEFFhello' }));
  let table = await createTable(root, s.struct({ id: s.integer(), text: s.string() }), { rows });
  const where = { op: 'eq', column: 'text', value: '\uFEFFhello' };
  assert.equal((await table.read({ where })).length, rows.length);
  assert.equal((await table.read({ where: { ...where, value: 'hello' } })).length, 0);
  table = await table.delete({ where });
  assert.deepEqual(await table.read(), []);
});

test('decodes dictionary dates and timestamps from sliced Arrow batches', async (t) => {
  const root = await tempDirectory(t, 'delta-dictionary-');
  const schema = s.struct({ day: s.date().nullable(), ts: s.timestamp() });
  const dates = vectorFromArray([
    new Date('2024-01-01T00:00:00Z'), null, new Date('2024-01-05T00:00:00Z'),
  ], new Dictionary(new DateDay(), new Int32()));
  const timestamp = new TimestampMicrosecond('UTC');
  const micros = BigInt(Date.parse('2024-01-05T00:00:00Z')) * 1000n + 123n;
  const dictionary = makeVector(makeData({ type: timestamp, data: BigInt64Array.of(micros), length: 1 }));
  const times = makeVector(makeData({
    type: new Dictionary(timestamp, new Int32()), data: Int32Array.of(0, 0, 0), dictionary, length: 3,
  }));
  const batch = new RecordBatch({ day: dates.data[0], ts: times.data[0] }).slice(1, 3);
  const expected = [{ day: null, ts: micros }, { day: '2024-01-05', ts: micros }];
  assert.deepEqual(arrowBatchToRows(batch, schema), expected);
  const table = await createTable(root, schema);
  assert.deepEqual(await (await table.appendArrow(batch)).read(), expected);
});

test('uses the supplied zone for generated dates and requires it for writes', async (t) => {
  const root = await tempDirectory(t, 'delta-generated-zone-');
  const schema = struct(
    field('id', 'integer'), field('ts', 'timestamp'),
    field('day', 'date', { 'delta.generationExpression': 'CAST(ts AS DATE)' }), field('label', 'string'),
  );
  const row = { id: 1, ts: '2024-03-01T04:30:00Z', label: 'before' };
  await assert.rejects(createTable(join(root, 'missing-zone'), schema, { rows: [row] }), /explicit timeZone/);
  let table = await createTable(join(root, 'table'), schema, {
    partitionBy: ['day'], rows: [row], timeZone: 'America/New_York',
  });
  assert.equal((await table.read())[0].day, '2024-02-29');
  await assert.rejects(table.update({ where: 'id = 1', values: { label: 'after' } }), /explicit timeZone/);
  table = await table.update({ where: 'id = 1', values: { label: 'after' }, timeZone: 'America/New_York' });
  assert.equal((await table.read())[0].day, '2024-02-29');
  assert.equal((await table.read())[0].label, 'after');
  await assert.rejects(table.append([{ ...row, id: 2 }], { timeZone: 'Invalid/Zone' }), /Invalid SQL time zone/);
});

test('reads old date partitions after a timestamp_ntz widening', async (t) => {
  const root = await tempDirectory(t, 'delta-widen-partition-');
  const schema = s.struct({ id: s.integer(), day: s.date() });
  const path = join(root, 'partitioned');
  await createTable(path, schema, { partitionBy: ['day'], rows: [{ id: 1, day: '2024-03-01' }] });
  const original = await readLog(path, 0);
  let example = await createTable(join(root, 'example'), schema);
  example = await example.setProperties({ 'delta.enableTypeWidening': 'true' });
  example = await example.widenColumn('day', 'timestamp_ntz');
  const actions = await readLog(join(root, 'example'), Number(example.version));
  const metadata = actions.find(({ metaData }) => metaData).metaData;
  metadata.id = original.find(({ metaData }) => metaData).metaData.id;
  metadata.partitionColumns = ['day'];
  await writeFile(log(path, 1), [actions.find(({ protocol }) => protocol), { metaData: metadata }].map(JSON.stringify).join('\n') + '\n');
  const table = await openTable(path);
  const day = BigInt(Date.parse('2024-03-01T00:00:00Z')) * 1000n;
  assert.deepEqual(await table.read(), [{ id: 1, day }]);
  assert.deepEqual(await table.read({ where: { op: 'eq', column: 'day', value: day } }), [{ id: 1, day }]);
  assert.equal((await (await table.append([{ id: 2, day }])).read()).length, 2);
});

test('rejects writes through an R2 handle after a table is recreated', async () => {
  const objects = new Map();
  const info = (key, bytes) => ({ key, size: bytes.length, uploaded: new Date() });
  const binding = {
    async head(key) {const bytes = objects.get(key); return bytes ? info(key, bytes) : null;},
    async get(key, options) {
      const bytes = objects.get(key);
      if (!bytes) {return null;}
      const range = options?.range;
      const selected = range ? bytes.slice(range.offset, range.offset + range.length) : bytes;
      return { ...info(key, bytes), async arrayBuffer() {return selected.slice().buffer;} };
    },
    async put(key, value, options) {
      if (options?.onlyIf && objects.has(key)) {return null;}
      const bytes = new Uint8Array(value);
      objects.set(key, bytes);
      return info(key, bytes);
    },
    async delete(key) {objects.delete(key);},
    async list({ prefix = '', delimiter } = {}) {
      const entries = [...objects].filter(([key]) => key.startsWith(prefix) && (!delimiter || !key.slice(prefix.length).includes(delimiter)));
      return { objects: entries.map(([key, bytes]) => info(key, bytes)), truncated: false };
    },
  };
  const storage = new R2BindingStorage({ binding });
  const schema = s.struct({ id: s.integer() });
  const old = await createTable(storage, schema, { rows: [{ id: 1 }] });
  objects.clear();
  const replacement = await createTable(storage, schema, { rows: [{ id: 2 }] });
  await assert.rejects(old.append([{ id: 3 }]), /identity changed/);
  assert.deepEqual(await (await replacement.latest()).read(), [{ id: 2 }]);
});

test('compares mixed integer lists and floating-point values using SQL coercion', async (t) => {
  const root = await tempDirectory(t, 'delta-numeric-compare-');
  const table = await createTable(root, s.struct({ id: s.long() }), {
    rows: [{ id: 1n }, { id: 2n }, { id: 9007199254740993n }],
  });
  assert.deepEqual(await table.read({ where: 'id IN (1, 2, NULL)' }), [{ id: 1n }, { id: 2n }]);
  assert.deepEqual(await table.read({ where: 'id NOT IN (1, 2, NULL)' }), []);
  assert.deepEqual(await table.read({ where: 'id = 9007199254740992D' }), [{ id: 9007199254740993n }]);
});

test('preserves NaN matches with finite external statistics and safe Parquet bounds', async (t) => {
  const root = await tempDirectory(t, 'delta-nan-bounds-');
  const schema = s.struct({ id: s.integer(), x: s.double() });
  await createTable(root, schema, { rows: [{ id: 1, x: 1 }, { id: 2, x: 5 }, { id: 3, x: NaN }] });
  const actions = await readLog(root, 0);
  const add = actions.find(({ add }) => add)?.add;
  const metadata = parquetMetadata(await readFile(join(root, add.path)));
  const stats = metadata.row_groups[0].columns.find(({ meta_data }) => meta_data.path_in_schema[0] === 'x').meta_data.statistics;
  assert.equal(stats.min_value, undefined);
  assert.equal(stats.max_value, undefined);
  add.stats = JSON.stringify({ numRecords: 3, nullCount: { id: 0, x: 0 }, minValues: { x: 1 }, maxValues: { x: 5 } });
  await writeFile(log(root, 0), actions.map(JSON.stringify).join('\n') + '\n');
  const table = await openTable(root);
  const browser = await openBrowserTable(new FileStorage(root));
  for (const reader of [table, browser]) {
    assert.deepEqual(await reader.read({ columns: ['id'], where: 'x > 10' }), [{ id: 3 }]);
    assert.deepEqual(await reader.read({ columns: ['id'], where: 'x <= 5' }), [{ id: 1 }, { id: 2 }]);
    assert.deepEqual(await reader.read({ columns: ['id'], where: { op: 'eq', column: 'x', value: NaN } }), [{ id: 3 }]);
  }
  const deleted = await table.delete({ where: 'x > 10' });
  assert.deepEqual(await deleted.read({ columns: ['id'] }), [{ id: 1 }, { id: 2 }]);
});

test('builds Arrow lists with large child vectors', () => {
  const field = { name: 'values', type: { type: 'array', elementType: 'integer', containsNull: false }, nullable: false, metadata: {} };
  const values = Array.from({ length: 200_000 }, (_, index) => index);
  const batch = columnarToArrowBatch([field], 1, { values: [values] });
  const list = batch.getChild('values').get(0);
  assert.equal(list.length, values.length);
  assert.equal(list.get(values.length - 1), values.length - 1);
});

test('reads legacy two-level Parquet lists with primitive and struct elements', async () => {
  const day = field('day', 'date');
  const cases = [
    { element: 'date', wrapper: 'element', values: [['2024-01-01', '2024-01-05'], [], null] },
    { element: struct(day), wrapper: 'array', values: [[{ day: '2024-01-01' }], [], null] },
    { element: struct(day, field('x', 'integer')), wrapper: 'element', values: [[{ day: '2024-01-05', x: 7 }], [], null] },
  ];
  for (const { element, wrapper, values } of cases) {
    const items = { name: 'items', type: { type: 'array', elementType: element, containsNull: false }, nullable: true, metadata: {} };
    const rows = values.map((value) => ({ items: value }));
    const canonical = writeDataRows(rows, [items], 'none').bytes;
    const legacy = rewriteParquetMetadata(canonical, (metadata) => {
      const list = metadata.schema.findIndex(({ name }) => name === 'list');
      const element = metadata.schema[list + 1];
      element.name = wrapper;
      element.repetition_type = 'REPEATED';
      metadata.schema.splice(list, 1);
      for (const group of metadata.row_groups) {
        for (const { meta_data: meta } of group.columns) {
          meta.path_in_schema = ['items', wrapper, ...meta.path_in_schema.slice(3)];
        }
      }
    });
    const storage = { read: async (_key, range) => range ? legacy.subarray(range.start, range.end) : legacy };
    const file = { path: 'legacy.parquet', size: legacy.length, partitionValues: {} };
    assert.deepEqual(await Array.fromAsync(readDataRows(storage, file, [items], [], 'none')), rows);
  }
});
