import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, FileStorage } from '../dist/index.js';
import { mergeFilePredicate } from '../dist/merge-join.js';
import { bindPredicate } from '../dist/predicate.js';
import { collectMergeSourceRows, mergeSourceFiles } from '../dist/table-merge.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const schema = { type: 'struct', fields: [field('id', 'integer'), field('group', 'string')] };
const metadata = { partitionColumns: [], configuration: {} };
const protocol = { minReaderVersion: 1, minWriterVersion: 2 };
const file = (path, minValues, maxValues = minValues) => ({
  path, partitionValues: {}, size: 1, modificationTime: 0, dataChange: true,
  ...(minValues && { stats: JSON.stringify({ numRecords: 1, minValues, maxValues, nullCount: {} }) }),
});
const paths = (files) => [...files].map(({ path }) => path);

test('prunes large key sets and composite keys using independent bounds', () => {
  const files = [file('match', { id: 10, group: 'a' }), file('other', { id: 60000, group: 'a' }), file('unknown')];
  const active = new Map(files.map((entry) => [entry.path, entry]));
  const keys = new Map(Array.from({ length: 5000 }, (_, id) => [id * 10, { id: id * 10 }]));
  assert.deepEqual(paths(mergeSourceFiles(keys, [], ['id'], schema, active, metadata, protocol)), ['match', 'unknown']);

  const sources = collectMergeSourceRows([{ id: 10, group: 'a' }, { id: 20, group: 'z' }],
    ['id', 'group'], schema.fields, undefined, (row) => row, undefined);
  assert.deepEqual(paths(mergeSourceFiles(sources.sourceByKey, sources.valuesByColumn,
    ['id', 'group'], schema, active, metadata, protocol)), ['match', 'unknown']);
});

test('keeps UTF-8 equivalent strings and unknown bounds when pruning', () => {
  const predicate = bindPredicate({ op: 'in', column: 'group', values: ['\ud800'] }, schema);
  assert.equal(predicate.forFile({ ...file('partition'), partitionValues: { group: '\ufffd' } }, new Set(['group']), 'none'), true);
  assert.equal(predicate.forFile(file('unknown'), new Set(), 'none'), undefined);
  assert.equal(predicate.evaluate(() => '\ufffd'), true);
});

test('builds conservative SQL merge predicates only for simple joins', () => {
  const source = [{ id: 1, group: null }, { id: 2, group: 'a' }, { id: null, group: 'z' }];
  const sql = 'target.id = source.id AND source.group <=> target.group';
  const predicate = bindPredicate(mergeFilePredicate(sql, schema, schema, source), schema);
  assert.notEqual(predicate.forFile({ ...file('match', { id: 1 }), partitionValues: { group: null } },
    new Set(['group']), 'none'), false);
  assert.equal(predicate.forFile(file('other', { id: 9 }), new Set(), 'none'), false);
  const literal = bindPredicate(mergeFilePredicate("target.id = source.id AND 'a' = target.group", schema, schema,
    [{ id: 1 }, { id: 2 }]), schema);
  assert.equal(literal.forFile({ ...file('other', { id: 2 }), partitionValues: { group: 'b' } }, new Set(['group']), 'none'), false);
  assert.equal(mergeFilePredicate('target.id = source.id OR target.group = source.group', schema, schema, source), undefined);
  assert.equal(mergeFilePredicate(sql, schema, schema, [{ id: Symbol(), group: 'a' }]), undefined);
});

test('skips unrelated SQL merge files and scans all files for by-source clauses', async (t) => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-merge-pruning-'), { syncWrites: false });
  const target = { type: 'struct', fields: [...schema.fields, field('value', 'string')] };
  let table = await createTable(storage, target, { partitionBy: ['group'], rows: [
    { id: 1, group: 'a', value: 'old' }, { id: 2, group: 'b', value: 'old' }, { id: 3, group: null, value: 'old' },
  ] });
  const read = storage.read.bind(storage);
  const scanned = new Set();
  storage.read = async (path, ...args) => {
    if (path.endsWith('.parquet')) {scanned.add(path);}
    return read(path, ...args);
  };
  await table.read({ where: { op: 'or', predicates: [
    { op: 'eq', column: 'group', value: 'a' }, { op: 'is-null', column: 'group' },
  ] } });
  const matchingFiles = new Set(scanned);
  scanned.clear();
  table = await table.merge([{ id: 1, group: 'a', value: 'new' }, { id: 3, group: null, value: 'new' }], {
    on: 'target.id = source.id AND target.group <=> source.group',
    whenMatched: [{ action: 'update', set: { value: 'source.value' } }],
  });
  assert.equal(scanned.size, 2);
  assert.deepEqual(scanned, matchingFiles);
  scanned.clear();
  await table.read({ where: { op: 'eq', column: 'group', value: 'a' } });
  const literalFiles = new Set(scanned);
  scanned.clear();
  table = await table.merge([{ id: 1, value: 'literal' }, { id: 2, value: 'unused' }], {
    on: "target.id = source.id AND 'a' = target.group",
    whenMatched: [{ action: 'update', set: { value: 'source.value' } }],
  });
  assert.equal(scanned.size, 1);
  assert.deepEqual(scanned, literalFiles);
  table = await table.merge([{ id: 1, group: 'a', value: 'new' }], {
    on: 'target.id = source.id AND target.group <=> source.group',
    whenNotMatchedBySource: [{ action: 'delete' }],
  });
  assert.deepEqual(await table.read(), [{ id: 1, group: 'a', value: 'literal' }]);
});

test('scattered merges retain the original file when deletion vectors are enabled', async (t) => {
  const root = await tempDirectory(t, 'delta-merge-vectors-');
  const schema = { type: 'struct', fields: [field('id', 'integer', false), field('value', 'string')] };
  const original = await createTable(root, schema, {
    deletionVectors: true,
    rows: Array.from({ length: 20 }, (_, id) => ({ id, value: 'old' })),
  });
  const path = original.files()[0].path;
  const merged = await original.merge(
    [1, 5, 11, 17].map((id) => ({ id, value: 'new' })), { keys: ['id'] },
  );
  const retained = merged.files().find((file) => file.path === path);
  assert.equal(Number(retained.deletionVector.cardinality), 4);
  const rows = await merged.read();
  assert.equal(rows.length, 20);
  assert.deepEqual(rows.filter(({ value }) => value === 'new').map(({ id }) => id).toSorted((a, b) => a - b), [1, 5, 11, 17]);
});
