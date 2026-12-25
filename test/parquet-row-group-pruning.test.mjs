import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { readColumnRanges, readDataRows, writeDataRows } from '../dist/parquet.js';
import { prepareRowFilterScan } from '../dist/row-filter.js';
import { parquetMetadata, rewriteParquetMetadata } from './parquet-utils.mjs';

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
