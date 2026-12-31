import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable } from '../dist/index.js';
import { stageFile, stageFiles, syncPublishedDirectories } from '../dist/fs-storage.js';
import { captureColumns, captureIntegralRows, prepareColumnarFiles, prepareFlatFiles, rowsFromColumns } from '../dist/writer-files.js';
import { VARIANT_NULL } from '../dist/schema.js';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const schema = (...fields) => ({ type: 'struct', fields });
const clusteringColumn = (field, path = [field.name]) => ({ path, physicalPath: path, field });

test('normalizes supported columnar values and preserves typed vectors', () => {
  const fields = [field('id', 'integer', false), field('serial', 'long', false), field('label', 'string'), field('value', 'variant')];
  const layout = schema(...fields);
  const input = {
    rowCount: 2,
    columns: { id: [1, 2], serial: [3, 4n], label: ['one', null], value: [VARIANT_NULL, null] },
  };
  const captured = captureColumns(input, layout);
  assert.deepEqual(captured, [[1, 2], [3, 4n], ['one', null], [null, undefined]]);

  const owned = captureColumns({
    rowCount: 2, columns: {
      id: new Int32Array([1, 2]), serial: new BigInt64Array([3n, 4n]), label: ['a', 'b'], value: [{ ok: true }, null],
    },
  }, layout);
  assert.ok(owned[0] instanceof Int32Array);
  assert.ok(owned[1] instanceof BigInt64Array);
  assert.deepEqual(owned[2], ['a', 'b']);
  assert.deepEqual(owned[3], [{ ok: true }, undefined]);
  assert.throws(() => captureColumns({ rowCount: 1, columns: { id: [1] } }, schema(field('ratio', 'double'))),
    /supports integer, long, string and Variant/);
  assert.throws(() => captureColumns({ rowCount: 1, columns: { extra: [1] } }, schema(field('id', 'integer'))), /Unknown Delta column/);
  assert.throws(() => captureColumns({ rowCount: 1, columns: { id: [1, 2] } }, schema(field('id', 'integer', false))),
    /invalid vector length/);
  assert.throws(() => captureColumns({ rowCount: 1, columns: { label: [7] } }, schema(field('label', 'string'))), /Column label/);

  assert.deepEqual(rowsFromColumns({ rowCount: 2, columns: { id: [2, 3], omitted: undefined } },
    schema(field('id', 'integer'), field('omitted', 'integer'))),
    [{ id: 2 }, { id: 3 }]);
  assert.deepEqual(rowsFromColumns({ rowCount: 2, columns: {} }, schema(field('id', 'integer'))), [{}, {}]);
  assert.throws(() => rowsFromColumns({ rowCount: 1, columns: { other: [1] } }, schema(field('id', 'integer'))), /Unknown Delta column/);
});

test('routes typed columns into partition groups and calculates column statistics', () => {
  const id = field('id', 'long', false);
  const region = field('region', 'string', false);
  const layout = schema(id, region);
  const input = { rowCount: 3, columns: {
    id: new BigInt64Array([10n, 20n, 30n]), region: ['west', 'east', 'west'],
  } };
  const files = prepareColumnarFiles(input, layout, [id], [region], 'none', 1, {}, [], []);
  assert.deepEqual(files.map(({ values, rowCount }) => [values, rowCount]), [
    [{ region: 'west' }, 1], [{ region: 'west' }, 1], [{ region: 'east' }, 1],
  ]);

  const integer = field('number', 'integer', false);
  const stats = prepareColumnarFiles({ rowCount: 2, columns: { number: [2, 4] } }, schema(integer),
    [integer], [], 'none', 10, {}, [], [clusteringColumn(integer)]);
  assert.deepEqual(stats[0].clusteringStatistics, {
    nullCount: { number: 0 }, minValues: { number: 2 }, maxValues: { number: 4 },
  });

  const second = field('label', 'string');
  assert.throws(() => prepareColumnarFiles({ rowCount: 1, columns: { number: [1], label: ['one'] } }, schema(integer, second),
    [integer], [], 'none', 1, {}, [clusteringColumn(integer)], []), /require every unpartitioned table column/);
  assert.throws(() => prepareColumnarFiles({ rowCount: 1, columns: { number: [1] } }, schema(integer),
    [integer], [], 'none', 1, {}, [], [clusteringColumn(integer, ['outer', 'number'])]), /top-level statistics columns/);
  assert.throws(() => prepareColumnarFiles({ rowCount: 1, columns: { number: [1] } }, schema(integer),
    [integer], [], 'none', 1, {}, [clusteringColumn(integer, ['outer', 'number'])],
    [clusteringColumn(integer, ['outer', 'number'])]), /top-level clustering columns/);
});

test('handles flat writer files with simple and fallback schemas', () => {
  const simple = schema(field('id', 'integer', false), field('label', 'string'));
  const simpleFiles = prepareFlatFiles([
    { id: 1, label: 'one' }, { id: 2, label: 'two' }, { id: 3, label: null },
  ], simple, simple.fields, [], 'none', 2, {});
  assert.deepEqual(simpleFiles.map(({ rowCount, values }) => [rowCount, values]), [[2, {}], [1, {}]]);
  assert.ok(simpleFiles.every((file) => file.encode().bytes.length > 0));

  const wide = schema(...Array.from({ length: 17 }, (_, index) => field(`c${index}`, 'integer', false)));
  const row = Object.fromEntries(wide.fields.map(({ name }, index) => [name, index]));
  const fallback = prepareFlatFiles([row], wide, wide.fields, [], 'none', 1, {});
  assert.deepEqual(fallback.map(({ values, rowCount }) => [values, rowCount]), [[{}, 1]]);
  assert.ok(fallback[0].encode().bytes.length > 0);

  const partitioned = schema(field('id', 'integer', false), field('region', 'string', false), field('zone', 'string'));
  const grouped = prepareFlatFiles([
    { id: 1, region: 'west', zone: 'a' }, { id: 2, region: 'west', zone: 'b' },
  ], partitioned, [partitioned.fields[0]], [partitioned.fields[1], partitioned.fields[2]], 'none', 2, {});
  assert.deepEqual(grouped.map(({ values }) => values), [
    { region: 'west', zone: 'a' }, { region: 'west', zone: 'b' },
  ]);
  assert.ok(grouped.every((file) => file.encode().bytes.length > 0));
});

test('stages grouped local files and handles writer upload failures', async (t) => {
  const groupedRoot = await mkdtemp(join(tmpdir(), 'delta-writer-grouped-staging-'));
  t.after(() => rm(groupedRoot, { recursive: true, force: true }));
  const grouped = await createTable(groupedRoot, schema(field('id', 'integer', false)), {
    columnar: { rowCount: 5, columns: { id: new Int32Array([1, 2, 3, 4, 5]) } },
    maxRowsPerFile: 1,
  });
  assert.equal(grouped.files().length, 5);
  assert.deepEqual(await grouped.read(), [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }, { id: 5 }]);

  const byteRoot = await mkdtemp(join(tmpdir(), 'delta-writer-group-byte-budget-'));
  t.after(() => rm(byteRoot, { recursive: true, force: true }));
  const byteTable = await createTable(byteRoot, schema(field('payload', 'string', false)));
  const payloads = Array.from({ length: 5 }, () => randomBytes(1_700_000).toString('base64'));
  const byteResult = await byteTable.append({ rowCount: payloads.length, columns: { payload: payloads } }, {
    maxRowsPerFile: 1,
  });
  assert.equal(byteResult.files().length, 5);

  const uploadRoot = await mkdtemp(join(tmpdir(), 'delta-writer-flush-error-'));
  t.after(() => rm(uploadRoot, { recursive: true, force: true }));
  const uploadTable = await createTable(uploadRoot, schema(field('id', 'integer', false)));
  uploadTable._storage = new Proxy(uploadTable._storage, {
    get(target, property) {
      if (property === 'create') {return async () => {throw new Error('injected upload failure');};}
      if (property === stageFile || property === stageFiles || property === syncPublishedDirectories) {return undefined;}
      const value = Reflect.get(target, property, target);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  await assert.rejects(uploadTable.append([{ id: 1 }]), /injected upload failure/);
  assert.equal((await openTable(uploadRoot)).files().length, 0);

  const collisionRoot = await mkdtemp(join(tmpdir(), 'delta-writer-group-collision-'));
  t.after(() => rm(collisionRoot, { recursive: true, force: true }));
  const collisionTable = await createTable(collisionRoot, schema(field('id', 'integer', false)));
  collisionTable._storage[stageFiles] = async (entries) => entries.map(([key]) => ({
    key, async publish() { return false; }, async discard() {},
  }));
  await assert.rejects(collisionTable.append({
    rowCount: 5, columns: { id: new Int32Array([1, 2, 3, 4, 5]) },
  }, { maxRowsPerFile: 1 }), /data file path collision/);

  const logRoot = await mkdtemp(join(tmpdir(), 'delta-writer-log-stage-failure-'));
  t.after(() => rm(logRoot, { recursive: true, force: true }));
  const logTable = await createTable(logRoot, schema(field('id', 'integer', false)));
  const logStorage = logTable._storage;
  const stage = logStorage[stageFile];
  logStorage[stageFile] = (key, contents) => key.includes('_delta_log/')
    ? Promise.reject(new Error('injected commit stage failure'))
    : stage.call(logStorage, key, contents);
  await assert.rejects(logTable.append({ rowCount: 1, columns: { id: new Int32Array([1]) } }),
    /injected commit stage failure/);
  assert.equal((await openTable(logRoot)).files().length, 0);
});

test('dense integral inputs are copied to owned vectors without truncation or coercion', () => {
  const layout = schema(field('id', 'long'), field('lane', 'integer'));
  const rows = Array.from({ length: 300 }, (_, i) => ({ lane: i, id: 9007199254740993n + BigInt(i) }));
  rows[0] = { id: -(1n << 63n), lane: -2147483648 };
  rows[1] = { id: (1n << 63n) - 1n, lane: 2147483647 };
  const input = captureIntegralRows(rows, layout);
  const [ids, lanes] = captureColumns(input, layout);
  assert.ok(ids instanceof BigInt64Array);
  assert.ok(lanes instanceof Int32Array);
  assert.equal(ids, input.columns.id);
  assert.equal(lanes, input.columns.lane);
  assert.deepEqual(rowsFromColumns(input, layout), rows);
  rows[0].lane = 7;
  rows[1].id = 0n;
  assert.equal(lanes[0], -2147483648);
  assert.equal(ids[1], (1n << 63n) - 1n);
  for (const row of [
    { id: 1n << 63n, lane: 1 }, { id: -(1n << 63n) - 1n, lane: 1 },
    { id: 1n, lane: 2147483648 }, { id: 1n, lane: -2147483649 }, { id: 1n, lane: 1.5 },
    { id: 1n, lane: null }, { id: 1n }, { id: 1n, lane: 2, extra: 0 },
    { id: 1n, lane: 2, [Symbol()]: true }, { get id() { throw Error('early getter'); }, lane: 3 },
    { id: 1n, other: 1 }, null,
  ]) {
    rows[299] = row;
    assert.equal(captureIntegralRows(rows, layout), undefined);
  }
});
