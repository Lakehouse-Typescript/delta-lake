import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { readColumnRanges, readDataRows, writeDataRows } from '../dist/parquet.js';
import { prepareRowFilterScan } from '../dist/row-filter.js';
import { parquetMetadata, rewriteParquetMetadata } from './parquet-utils.mjs';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type) => ({ name, type, nullable: true, metadata: {} });
const fields = [field('id', 'integer'), field('label', 'string'), field('payload', 'string')];
const schema = { type: 'struct', fields };
const rows = Array.from({ length: 700 }, (_, id) => ({
  id: id % 37 === 0 ? null : id, label: id % 3 === 0 ? 'α' : 'z',
  payload: createHash('shake256', { outputLength: 800 }).update(String(id)).digest('hex'),
}));
const bytes = writeDataRows(rows, fields, 'none', undefined, { codec: 'UNCOMPRESSED', rowGroupSizeBytes: 64_000 }).bytes;

class CountingStorage extends FileStorage {
  transferred = 0;
  paths = new Set();
  async read(path, range, signal) {
    const data = await super.read(path, range, signal);
    if (path.startsWith('part-')) {
      this.transferred += data.length;
      this.paths.add(path);
    }
    return data;
  }
}

async function read(data, where) {
  let transferred = 0;
  const storage = {
    async read(_path, range) {
      const result = range ? data.subarray(range.start, range.end) : data;
      transferred += result.length;
      return result;
    },
  };
  const filter = where && prepareRowFilterScan(where, schema, fields, 'test').filter;
  const result = await Array.fromAsync(readDataRows(storage,
    { path: 'data.parquet', size: data.length, partitionValues: {} }, fields, [], 'none', undefined, { filter }));
  return { result, transferred };
}

test('skips row groups using Parquet bounds while preserving SQL null semantics', async () => {
  assert.ok(parquetMetadata(bytes).row_groups.length > 3);
  const all = await read(bytes);
  const predicates = [
    { op: 'eq', column: 'id', value: 312 },
    { op: 'and', predicates: [{ op: 'gte', column: 'id', value: 300 }, { op: 'lt', column: 'id', value: 320 }] },
    { op: 'is-null', column: 'id' },
    { op: 'or', predicates: [{ op: 'eq', column: 'id', value: 1 }, { op: 'eq', column: 'label', value: 'α' }] },
    { op: 'not', predicate: { op: 'gte', column: 'id', value: 690 } },
  ];
  for (const predicate of predicates) {
    const plan = prepareRowFilterScan(predicate, schema, fields, 'test');
    const actual = await read(bytes, predicate);
    assert.deepEqual(actual.result, rows.filter((row) => plan.bound.evaluate((field) => row[field.name]) === true));
  }
  const selected = await read(bytes, predicates[0]);
  assert.deepEqual(selected.result, [rows[312]]);
  assert.ok(selected.transferred < all.transferred * 0.75,
    `selected ${selected.transferred} bytes, full scan ${all.transferred} bytes`);
});

test('prefix filters skip unrelated Parquet row groups', async () => {
  const sorted = rows.map((row, index) => ({ ...row, label: String(index).padStart(3, '0') }));
  const data = writeDataRows(sorted, fields, 'none', undefined, { codec: 'UNCOMPRESSED', rowGroupSizeBytes: 64_000 }).bytes;
  const selected = await read(data, { op: 'starts-with', column: 'label', value: '31' });
  assert.deepEqual(selected.result, sorted.slice(310, 320));
  assert.ok(selected.transferred < data.length / 2);
});

test('prefix scans skip mapped files but retain mixed files and filter nulls', async t => {
  const storage = new CountingStorage(await tempDirectory(t, 'delta-prefix-files-'));
  const input = ['aa', 'ab', 'ba', null, 'bc', 'ca', 'cb', 'cc'].map((label, id) => ({ label, id }));
  const table = await createTable(storage, { type: 'struct', fields: fields.slice(0, 2) }, {
    rows: input, columnMapping: 'id', maxRowsPerFile: 2,
  });
  const files = table.files();
  assert.equal(files.length, 4);
  for (const [op, ids, indexes] of [
    ['starts-with', [2, 4], [1, 2]],
    ['not-starts-with', [0, 1, 5, 6, 7], [0, 2, 3]],
  ]) {
    storage.paths.clear();
    const result = await table.read({ where: { op, column: 'label', value: 'b' }, columns: ['id'] });
    assert.deepEqual(result, ids.map(id => ({ id })));
    assert.deepEqual(storage.paths, new Set(indexes.map(index => files[index].path)));
  }
});

test('scans omit filter-only columns for proven matches and still evaluate partial SQL filters', async t => {
  const storage = new CountingStorage(await tempDirectory(t, 'delta-filter-projection-'));
  const table = await createTable(storage, schema, { rows });
  const [file] = table.files();
  const options = { columns: ['id'], where: "payload >= '0'" };
  const ids = rows.map(row => row.id);
  assert.deepEqual((await table.readColumnar(options)).columns.id, ids);
  assert.deepEqual(await table.read(options), ids.map(id => ({ id })));
  assert.ok(storage.transferred < Number(file.size) / 2);
  assert.deepEqual(await table.read({ where: "payload >= '0' AND id % 2 = 1", columns: ['label'] }),
    rows.filter(row => row.id % 2 === 1).map(({ label }) => ({ label })));
});

test('vector deletes and updates skip unrelated groups and retain earlier deletes in those groups', async t => {
  const storage = new CountingStorage(await tempDirectory(t, 'delta-vector-pruning-'));
  let table = await createTable(storage, schema, { deletionVectors: true, changeDataFeed: true });
  table = await table.setProperties({
    'delta.parquet.compression.codec': 'uncompressed', 'delta.parquet.row-group-size-bytes': '64000',
  });
  table = await table.append(rows);
  const [file] = table.files();
  const start = table.version + 1n;
  for (const id of [2, 650, 312]) {
    storage.transferred = 0;
    table = id === 650
      ? await table.update({ where: { op: 'eq', column: 'id', value: id }, values: { label: 'changed' } })
      : await table.delete({ where: `id = ${id}` });
    assert.ok(storage.transferred < Number(file.size) / 2, `id ${id} read ${storage.transferred} of ${file.size} bytes`);
  }
  const latest = await openTable(storage);
  assert.equal(Number(latest.files().find(entry => entry.path === file.path).deletionVector.cardinality), 3);
  const visible = await latest.read();
  assert.deepEqual(visible.filter(row => row.id !== 650), rows.filter(row => ![2, 650, 312].includes(row.id)));
  assert.deepEqual(visible.filter(row => row.id === 650), [{ ...rows[650], label: 'changed' }]);
  const changes = await Array.fromAsync(latest.changes(start), row => [row.id, row._change_type]);
  assert.deepEqual(changes, [[2, 'delete'], [650, 'update_preimage'], [650, 'update_postimage'], [312, 'delete']]);
});

test('reads groups with missing bounds and keeps physical row positions', async () => {
  const data = rewriteParquetMetadata(bytes, (metadata) => {
    for (const column of metadata.row_groups[0].columns) {
      if (column.meta_data.path_in_schema[0] === 'id') {column.meta_data.statistics = undefined;}
    }
  });
  const predicate = { op: 'eq', column: 'id', value: 5 };
  const filter = prepareRowFilterScan(predicate, schema, fields, 'test').filter;
  const positions = [];
  const storage = { async read(_path, range) { return range ? data.subarray(range.start, range.end) : data; } };
  const selected = await Array.fromAsync(readDataRows(storage,
    { path: 'data.parquet', size: data.length, partitionValues: {} }, fields, [], 'none', undefined,
    { filter, onPhysicalRow: (position) => positions.push(position) }));
  assert.deepEqual(selected, [rows[5]]);
  assert.deepEqual(positions, [5]);
});

test('column ranges keep row offsets after pruning and stop at the selected limit', async () => {
  const storage = { async read(_path, range) { return range ? bytes.subarray(range.start, range.end) : bytes; } };
  const file = { path: 'data.parquet', size: bytes.length, partitionValues: {} };
  const { filter, filteredFields } = prepareRowFilterScan('id >= 312', schema, [fields[1]], 'test');
  const values = [];
  for await (const range of readColumnRanges(storage, file, filteredFields, [], 'none', { filter, limit: 177 })) {
    assert.deepEqual(range.columns.map(column => column.name), ['label']);
    for (const index of range.indices) {values.push(range.columns[0].get(index));}
  }
  assert.deepEqual(values, rows.filter(row => row.id >= 312).slice(0, 177).map(row => row.label));
});
