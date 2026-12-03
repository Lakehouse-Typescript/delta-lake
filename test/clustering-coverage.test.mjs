import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  ClusteringStatisticsCollector,
  clusteringDomainMetadata,
  compareRowsByClusteringColumns,
  hasClusteringStatistics,
  mergeClusteringStatistics,
  parseClusteringColumns,
  resolveClusteringColumns,
} from '../dist/clustering.js';

const field = (name, type, metadata = {}) => ({ name, type, nullable: true, metadata });
const struct = (...fields) => ({ type: 'struct', fields });
const physical = (name) => ({ 'delta.columnMapping.physicalName': `col-${name}` });
const schema = struct(
  field('id', 'integer', physical('id')),
  field('name', 'string', physical('name')),
  field('active', 'boolean', physical('active')),
  field('amount', 'decimal(10,2)', physical('amount')),
  field('time', 'timestamp', physical('time')),
  field('profile', struct(field('age', 'long', physical('age')), field('height', 'long', physical('height'))), physical('profile')),
  field('score', 'double', physical('score')),
  field('items', { type: 'array', elementType: 'integer', containsNull: true }, physical('items')),
);

test('resolves clustering paths and round trips their physical metadata', () => {
  const columns = resolveClusteringColumns(schema, ['id', ['profile', 'age']], 'name');
  assert.deepEqual(columns.map(({ path, physicalPath }) => [path, physicalPath]), [
    [['id'], ['col-id']], [['profile', 'age'], ['col-profile', 'col-age']],
  ]);
  const domain = clusteringDomainMetadata(columns);
  assert.deepEqual(parseClusteringColumns(domain, schema, 'name'), columns);

  for (const [paths, error] of [
    [undefined, /Expected Delta clustering columns/],
    [[''], /one or more names/],
    [[[]], /one or more names/],
    [[[null]], /one or more names/],
    [['missing'], /Unknown Delta clustering column/],
    [[['id', 'child']], /not a struct field/],
    [['items'], /comparable scalar type/],
    [['id', 'id'], /Duplicate Delta clustering column/],
    [['id', 'name', 'active', 'amount', 'time'], /up to four clustering columns/],
  ]) {
    assert.throws(() => resolveClusteringColumns(schema, paths, 'name'), error);
  }

  for (const domain of [undefined, { domain: 'other', configuration: '{}' },
    { domain: 'delta.clustering', configuration: '{}', removed: true }]) {
    assert.throws(() => parseClusteringColumns(domain, schema, 'name'), /missing its clustering metadata/);
  }
  assert.throws(() => parseClusteringColumns({ domain: 'delta.clustering', configuration: '{' }, schema, 'name'), /Invalid Delta clustering metadata/);
  for (const configuration of ['[]', '{"clusteringColumns":"id"}', '{"clusteringColumns":[[]]}',
    '{"clusteringColumns":[["id",1]]}', '{"clusteringColumns":[["missing"]]}']) {
    assert.throws(() => parseClusteringColumns({ domain: 'delta.clustering', configuration }, schema, 'name'), /Invalid Delta clustering metadata/);
  }
  for (const physicalPath of [['col-id', 'child'], ['col-profile']]) {
    const configuration = JSON.stringify({ clusteringColumns: [physicalPath] });
    assert.throws(() => parseClusteringColumns({ domain: 'delta.clustering', configuration }, schema, 'name'), /Invalid Delta clustering metadata path/);
  }
});

test('orders nulls, nested values, decimals, strings, booleans, and non-finite numbers', () => {
  const columns = resolveClusteringColumns(schema, [
    ['profile', 'age'], 'name', 'active', 'amount',
  ], 'name');
  assert.equal(compareRowsByClusteringColumns({}, { profile: { age: 1n } }, columns), -1);
  assert.equal(compareRowsByClusteringColumns({ profile: { age: 1n } }, {}, columns), 1);
  assert.equal(compareRowsByClusteringColumns({ profile: { age: 2n } }, { profile: { age: 3n } }, columns), -1);
  assert.ok(compareRowsByClusteringColumns({ profile: { age: 2n }, name: 'a' },
    { profile: { age: 2n }, name: 'é' }, columns) < 0);
  assert.equal(compareRowsByClusteringColumns({ profile: { age: 2n }, name: 'x', active: false },
    { profile: { age: 2n }, name: 'x', active: true }, columns), -1);
  assert.equal(compareRowsByClusteringColumns({ profile: { age: 2n }, name: 'x', active: true, amount: '1.02' },
    { profile: { age: 2n }, name: 'x', active: true, amount: '1.20' }, columns), -1);
  assert.equal(compareRowsByClusteringColumns({}, {}, columns), 0);

  const decimal = resolveClusteringColumns(schema, ['amount'], 'name');
  assert.equal(compareRowsByClusteringColumns({ amount: '3.00' }, { amount: '3.0' }, decimal), 0);
  const floats = resolveClusteringColumns(schema, ['score'], 'name');
  assert.equal(compareRowsByClusteringColumns({ score: 2 }, { score: Number.NaN }, floats), -1);
  assert.equal(compareRowsByClusteringColumns({ score: Number.NaN }, { score: 2 }, floats), 1);
  assert.equal(compareRowsByClusteringColumns({ score: Number.NaN }, { score: Number.NaN }, floats), 0);
  const timestamps = resolveClusteringColumns(schema, ['time'], 'name');
  assert.equal(compareRowsByClusteringColumns({ time: 1n }, { time: 2n }, timestamps), -1);
});

test('collects, merges, and validates clustering statistics', () => {
  const columns = resolveClusteringColumns(schema, [
    ['profile', 'age'], 'score', 'time',
  ], 'name');
  const collector = new ClusteringStatisticsCollector(columns);
  collector.addRow({ profile: { age: 4n }, score: 1.5, time: 1_700_000_000_000_000n });
  collector.addValues([null, Number.NaN, 1_700_000_000_000_001n]);
  collector.addValues([2n, 3.5, 1_699_999_999_999_999n]);
  assert.throws(() => collector.addValues([1n]), /do not match their columns/);
  const additions = collector.finish();
  assert.deepEqual(additions.nullCount, { 'col-profile': { 'col-age': 1 }, 'col-score': 0, 'col-time': 0 });
  assert.deepEqual(additions.minValues, { 'col-profile': { 'col-age': 2n }, 'col-time': '2023-11-14T22:13:19.999999Z' });
  assert.deepEqual(additions.maxValues, { 'col-profile': { 'col-age': 4n }, 'col-time': '2023-11-14T22:13:20.000001Z' });

  const merged = mergeClusteringStatistics({ custom: 'keep', nullCount: { p: { age: 9, other: 2 } },
    minValues: { p: { age: 0, other: 1 } }, maxValues: { p: { age: 8, other: 4 } } }, 3, columns, {
    nullCount: { 'col-profile': { 'col-age': 1 }, 'col-score': 0 },
    minValues: { 'col-profile': { 'col-age': 2n }, 'col-time': 'new-time' },
    maxValues: { 'col-profile': { 'col-age': 4n }, 'col-time': 'new-time' },
  });
  assert.equal(merged.numRecords, 3);
  assert.equal(merged.custom, 'keep');
  assert.equal(merged.nullCount['col-profile']['col-age'], 1);
  assert.deepEqual(merged.nullCount['col-time'], 0);
  assert.equal(merged.minValues['col-profile']['col-age'], 2n);
  assert.equal(merged.minValues['col-time'], 'new-time');
  assert.equal(merged.minValues['col-score'], undefined);

  const integer = resolveClusteringColumns(schema, ['id'], 'name');
  const float = resolveClusteringColumns(schema, ['score'], 'name');
  assert.equal(hasClusteringStatistics({}, []), true);
  for (const file of [
    {}, { stats: 1 }, { stats: '{' }, { stats: '[]' },
    { stats: '{"numRecords":1,"nullCount":{}}' },
    { stats: '{"numRecords":-1,"nullCount":{"col-id":0},"minValues":{"col-id":1},"maxValues":{"col-id":1}}' },
    { stats: '{"numRecords":1,"nullCount":{"col-id":2},"minValues":{"col-id":1},"maxValues":{"col-id":1}}' },
    { stats: '{"numRecords":1,"nullCount":{"col-id":0}}' },
  ]) {assert.equal(hasClusteringStatistics(file, integer), false);}
  assert.equal(hasClusteringStatistics({ stats: '{"numRecords":1,"nullCount":{"col-id":1}}' }, integer), true);
  assert.equal(hasClusteringStatistics({ stats: '{"numRecords":1,"nullCount":{"col-score":0}}' }, float), true);

  const nested = resolveClusteringColumns(schema, [['profile', 'age'], ['profile', 'height']], 'name');
  const nestedStats = new ClusteringStatisticsCollector(nested);
  nestedStats.addValues([1n, 2n]);
  assert.deepEqual(nestedStats.finish().minValues, { 'col-profile': { 'col-age': 1n, 'col-height': 2n } });

  for (const [base, expected] of [
    [{ 'col-profile': { 'col-age': 3n } }, {}],
    [{ 'col-profile': { 'col-age': 3n, retained: 4n } }, { 'col-profile': { retained: 4n } }],
  ]) {
    const result = mergeClusteringStatistics({ minValues: base, maxValues: structuredClone(base) }, 1,
      [nested[0]], { nullCount: { 'col-profile': { 'col-age': 0 } }, minValues: {}, maxValues: {} });
    assert.deepEqual(result.minValues, expected);
    assert.deepEqual(result.maxValues, expected);
  }
});

test('covers equal-prefix clustering order and sparse statistics cleanup', () => {
  const names = resolveClusteringColumns(schema, ['name'], 'name');
  assert.equal(compareRowsByClusteringColumns({ name: 'a' }, { name: 'aa' }, names), -1);
  assert.equal(compareRowsByClusteringColumns({ name: 'aa' }, { name: 'a' }, names), 1);

  const scores = resolveClusteringColumns(schema, ['score'], 'name');
  assert.equal(compareRowsByClusteringColumns({ score: 1 }, { score: 2 }, scores), -1);
  assert.equal(compareRowsByClusteringColumns({ score: 2 }, { score: 1 }, scores), 1);
  assert.equal(compareRowsByClusteringColumns({ score: 2 }, { score: 2 }, scores), 0);

  const nested = resolveClusteringColumns(schema, [['profile', 'age']], 'name');
  assert.deepEqual(mergeClusteringStatistics(null, 1, nested, {
    nullCount: {}, minValues: {}, maxValues: {},
  }), { numRecords: 1, nullCount: { 'col-profile': { 'col-age': 0 } }, minValues: {}, maxValues: {} });
  assert.equal(hasClusteringStatistics({ stats: '{"numRecords":1.5,"nullCount":{"col-id":0}}' },
    resolveClusteringColumns(schema, ['id'], 'name')), false);
});
