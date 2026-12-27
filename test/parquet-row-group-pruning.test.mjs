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

class CountingStorage extends FileStorage {
  transferred = 0;
  async read(path, range, signal) {
    const data = await super.read(path, range, signal);
    if (path.startsWith('part-')) {this.transferred += data.length;}
    return data;
  }
}

async function groupedTable(storage, options, input = rows) {
  let table = await createTable(storage, schema, options);
  table = await table.setProperties({
    'delta.parquet.compression.codec': 'uncompressed', 'delta.parquet.row-group-size-bytes': '64000',
  });
  return table.append(input);
}

test('vector deletes and updates skip unrelated groups and retain earlier deletes in those groups', async t => {
  const storage = new CountingStorage(await tempDirectory(t, 'delta-vector-pruning-'));
  let table = await groupedTable(storage, { deletionVectors: true, changeDataFeed: true });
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

test('key and SQL MERGE skip unrelated groups while preserving deletions and tracked IDs', async t => {
  const storage = new CountingStorage(await tempDirectory(t, 'delta-merge-pruning-'));
  let table = await groupedTable(storage, {
    deletionVectors: true, changeDataFeed: true, rowTracking: true, columnMapping: 'name',
  });
  const [file] = table.files();
  table = await table.delete({ where: 'id = 2' });
  const start = table.version + 1n;
  for (const [id, options] of [
    [650, { keys: ['id'] }],
    [312, { on: 'target.id = source.id AND target.label <> source.label', whenMatched: [{ action: 'update' }] }],
  ]) {
    storage.transferred = 0;
    table = await table.merge([{ ...rows[id], label: 'changed' }], options);
    assert.ok(storage.transferred < Number(file.size) / 2, `id ${id} read ${storage.transferred} of ${file.size} bytes`);
  }
  const latest = await openTable(storage);
  assert.equal(Number(latest.files().find(entry => entry.path === file.path).deletionVector.cardinality), 3);
  const visible = await latest.read({ includeRowTracking: true });
  assert.equal(visible.length, rows.length - 1);
  assert.ok(!visible.some(row => row.id === 2));
  const updated = visible.filter(row => row.label === 'changed').sort((a, b) => a.id - b.id);
  assert.deepEqual(updated.map(row => [row.id, row._metadata.row_id]), [[312, 312n], [650, 650n]]);
  const changes = await Array.fromAsync(latest.changes(start), row => [row.id, row._change_type]);
  assert.deepEqual(changes, [[650, 'update_preimage'], [650, 'update_postimage'], [312, 'update_preimage'], [312, 'update_postimage']]);
});

for (const [kind, options] of [
  ['key', { keys: ['payload'], whenMatched: 'keep' }],
  ['SQL', { on: 'target.payload = source.payload', whenNotMatched: [{ action: 'insert' }] }],
]) {
  test(`insert-only ${kind} MERGE prunes groups and keeps the original file`, async t => {
    const storage = new CountingStorage(await tempDirectory(t, 'delta-insert-pruning-'));
    const sorted = rows.map((row, i) => ({ ...row, payload: String(i).padStart(4, '0') + row.payload }));
    const table = await groupedTable(storage, { changeDataFeed: true }, sorted);
    const [file] = table.files();
    const added = { ...sorted[650], payload: sorted[650].payload + 'new' };
    storage.transferred = 0;
    const progress = [];
    const merged = await table.merge([{ ...sorted[650], label: 'ignored' }, added], {
      ...options, maxRowsPerFile: 100, onProgress: event => progress.push(event.rowsProcessed),
    });
    assert.ok(storage.transferred < Number(file.size) / 2, `read ${storage.transferred} of ${file.size} bytes`);
    assert.deepEqual(progress, [1, 2]); // One insert and its change record.
    assert.ok(merged.files().some(entry => entry.path === file.path));
    const metrics = await merged.operationMetrics();
    assert.equal(metrics.insertedRows, 1);
    assert.equal(metrics.removedFiles, 0);
    assert.deepEqual((await merged.read({ where: 'id = 650' })).sort((a, b) => a.payload.length - b.payload.length), [sorted[650], added]);
    assert.deepEqual(await Array.fromAsync(merged.changes(merged.version), row => row._change_type), ['insert']);
  });
}

test('shortened UTF-8 bounds keep matches near both ends of each row group', async () => {
  const sorted = rows.map((row, i) => ({ ...row, label: String(i).padStart(4, '0') + '🌏'.repeat(8) }));
  const data = writeDataRows(sorted, fields, 'none', undefined, { codec: 'UNCOMPRESSED', rowGroupSizeBytes: 64_000 }).bytes;
  const groups = parquetMetadata(data).row_groups;
  const stats = groups[0].columns[1].meta_data.statistics;
  assert.equal(stats.is_min_value_exact, false);
  assert.equal(stats.is_max_value_exact, false);
  const last = Number(groups[0].num_rows) - 1;
  const expected = [sorted[0], sorted[last], sorted[last + 1], sorted.at(-1)];
  const selected = await read(data, { op: 'in', column: 'label', values: expected.map(row => row.label) });
  assert.deepEqual(selected.result, expected);
  assert.ok(selected.transferred < data.length / 2);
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
