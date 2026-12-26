import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { mergeCandidates, mergeFilePredicate } from '../dist/merge-join.js';
import { bindPredicate } from '../dist/predicate.js';
import { collectMergeSourceRows, mergeSourceFiles } from '../dist/table-merge.js';
import { parquetMetadata } from './parquet-utils.mjs';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const schema = { type: 'struct', fields: [field('id', 'integer'), field('group', 'string')] };
const metadata = { partitionColumns: [], configuration: {} };
const protocol = { minReaderVersion: 1, minWriterVersion: 2 };
const file = (path, minValues, maxValues = minValues) => ({
  path, partitionValues: {}, size: 1, modificationTime: 0, dataChange: true,
  ...(minValues && { stats: JSON.stringify({ numRecords: 1, minValues, maxValues, nullCount: {} }) }),
});
const paths = ({ files }) => [...files].map(({ path }) => path);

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

test('grouped SQL joins index only matching source rows and retain target filters', () => {
  const source = [
    { id: 1, group: null }, { id: 1, group: ')' }, { id: 2, group: null }, { id: 1, group: null },
  ];
  const flat = "target.id = source.id AND source.group <=> target.group AND target.group != '('";
  const grouped = "((target.id = source.id) AND ((source.group <=> target.group) AND (target.group != '(')))";
  const candidates = mergeCandidates(grouped, schema, schema, source);
  assert.deepEqual(candidates({ id: 1, group: null }).map(([index]) => index), [0, 3]);
  assert.deepEqual(candidates({ id: 1, group: ')' }).map(([index]) => index), [1]);
  assert.deepEqual(candidates({ id: null, group: null }), []);
  const predicate = mergeFilePredicate(flat, schema, schema, source);
  assert.ok(predicate);
  assert.deepEqual(mergeFilePredicate(grouped, schema, schema, source), predicate);
});

test('version checks and source filters keep the equality index without filtering out unmatched sources', () => {
  const fields = { type: 'struct', fields: [...schema.fields, field('seq', 'long')] };
  const source = Array.from({ length: 10000 }, (_, id) => ({ id, group: 'skip', seq: 1n }));
  const sql = "source.seq > target.seq AND (target.id = source.id AND 'skip' <> source.group) AND source.seq IS NOT NULL";
  const candidates = mergeCandidates(sql, fields, fields, source);
  assert.equal(source.reduce((count, row) => count + candidates(row).length, 0), source.length);
  assert.deepEqual(candidates({ id: 17, seq: 2n }), [[17, source[17]]]);
  const predicate = bindPredicate(mergeFilePredicate(sql, fields, fields, source), fields);
  assert.equal(predicate.forFile(file('outside', { id: 10000 }), new Set(), 'none'), false);
  assert.notEqual(predicate.forFile(file('inside', { id: 17, group: 'skip' }), new Set(), 'none'), false);
});

test('target null checks prune partitions alongside null-safe keys', () => {
  const source = [{ id: null, group: 'a' }];
  for (const [check, match, miss] of [['IS NULL', null, 'a'], ['IS NOT NULL', 'a', null]]) {
    const sql = `target.id <=> source.id AND target.group ${check}`;
    const candidates = mergeCandidates(sql, schema, schema, source);
    assert.deepEqual(candidates({ id: 1 }), []);
    assert.deepEqual(candidates({ id: null }), [[0, source[0]]]);
    const predicate = bindPredicate(mergeFilePredicate(sql, schema, schema, source), schema);
    const partition = group => ({ ...file('part'), partitionValues: { group } });
    assert.notEqual(predicate.forFile(partition(match), new Set(['group']), 'none'), false);
    assert.equal(predicate.forFile(partition(miss), new Set(['group']), 'none'), false);
  }
});

test('grouping never turns OR, NOT or computed comparisons into merge keys', () => {
  const source = [{ id: 1, group: 'a' }, { id: 2, group: 'b' }];
  for (const sql of [
    '(target.id = source.id OR target.group = source.group)',
    '(target.id = source.id) AND (target.group = source.group OR target.group IS NULL)',
    'NOT (target.id = source.id)',
    '(target.id + 1) = source.id',
    '(target.id = source.id) = false',
    'source.id > target.id AND source.group IS NOT NULL',
    'source.id = target.id AND source.group IS NULL OR target.group IS NULL',
    'source.id = target.id AND (target.id + 1) > source.id',
  ]) {
    assert.equal(mergeFilePredicate(sql, schema, schema, source), undefined, sql);
    const candidates = mergeCandidates(sql, schema, schema, source);
    assert.equal(candidates(source[0]).length, source.length, sql);
  }
});

test('SQL merge evaluates the full ON condition before marking either side matched', async (t) => {
  const path = await tempDirectory(t, 'delta-merge-version-');
  const target = { type: 'struct', fields: [...schema.fields, field('seq', 'long')] };
  const rows = [1, 2, 3, 4, 5].map(id => ({ id, group: 'old', seq: 2n }));
  const table = await createTable(path, target, { rows, maxRowsPerFile: 1 });
  const merged = await table.merge([
    { id: 1, group: 'new', seq: 3n }, { id: 1, group: 'stale', seq: 1n },
    { id: 2, group: 'skip', seq: 4n }, { id: 3, group: 'unknown', seq: null },
    { id: 4, group: null, seq: 5n },
  ], {
    on: "target.id = source.id AND (source.seq > target.seq AND source.group <> 'skip') AND source.group IS NOT NULL",
    whenMatched: [{ action: 'update' }],
    whenNotMatched: [{ action: 'insert' }],
    whenNotMatchedBySource: [{ action: 'delete' }],
  });
  const result = (await merged.read()).sort((a, b) => a.id - b.id || Number(a.seq - b.seq));
  assert.deepEqual(result, [
    { id: 1, group: 'stale', seq: 1n }, { id: 1, group: 'new', seq: 3n },
    { id: 2, group: 'skip', seq: 4n }, { id: 3, group: 'unknown', seq: null },
    { id: 4, group: null, seq: 5n },
  ]);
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
    on: "((target.id = source.id) AND ('a' = target.group))",
    whenMatched: [{ action: 'update', set: { value: 'source.value' } }],
  });
  assert.equal(scanned.size, 1);
  assert.deepEqual(scanned, literalFiles);
  scanned.clear();
  table = await table.merge([{ id: 1, value: 'z' }, { id: 2, value: 'z' }, { id: 3, value: 'z' }], {
    on: 'target.id = source.id AND target.group IS NULL AND target.value < source.value',
    whenMatched: [{ action: 'update', set: { value: 'source.value' } }],
  });
  assert.equal(scanned.size, 1);
  assert.deepEqual(await table.read({ where: 'id = 3' }), [{ id: 3, group: null, value: 'z' }]);
  table = await table.merge([{ id: 1, group: 'a', value: 'new' }], {
    on: '(target.id = source.id AND target.group <=> source.group)',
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

test('insert-only merges stop after finding all keys and never stage target rows', async (t) => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-merge-keep-'), { syncWrites: false });
  const table = await createTable(storage, schema, {
    rows: [0, 4, 8, 1, 5, 9].map(id => ({ id, group: 'old' })), maxRowsPerFile: 3,
  });
  const read = storage.read.bind(storage);
  const scanned = new Set();
  storage.read = async (path, ...args) => {
    if (path.endsWith('.parquet')) {scanned.add(path);}
    return read(path, ...args);
  };
  const progress = [];
  const options = { keys: ['id'], whenMatched: 'keep', maxRowsPerFile: 1, onProgress: event => progress.push(event) };
  const firstId = (await table.read({ limit: 2 }))[1].id;
  scanned.clear();
  assert.strictEqual(await table.merge([{ id: firstId, group: 'ignored' }], options), table);
  assert.equal(scanned.size, 1);
  assert.deepEqual(progress, []);
  scanned.clear();
  assert.strictEqual(await table.merge([{ id: 4 }], { ...options, whenNotMatched: 'ignore' }), table);
  assert.equal(scanned.size, 0);
  await assert.rejects(table.merge([{ id: 3 }, { id: 3 }], options), /multiple source rows/);

  const merged = await table.merge([{ id: 4, group: 'ignored' }, { id: 6, group: 'new' }], options);
  assert.equal(progress.at(-1).rowsProcessed, 1);
  assert.equal((await merged.operationMetrics()).insertedRows, 1);
  assert.equal((await merged.operationMetrics()).removedFiles, 0);
  assert.deepEqual(await merged.read({ where: 'id = 4 OR id = 6' }).then(rows => rows.sort((a, b) => a.id - b.id)),
    [{ id: 4, group: 'old' }, { id: 6, group: 'new' }]);
});

test('insert-only merges check visible composite keys in mapped partitioned files', async (t) => {
  const path = await tempDirectory(t, 'delta-merge-key-columns-');
  const target = { type: 'struct', fields: [...schema.fields, field('value', 'string')] };
  let table = await createTable(path, target, {
    partitionBy: ['group'], columnMapping: 'name', changeDataFeed: true, deletionVectors: true,
    rows: [1, 2, 3, null].map(id => ({ id, group: 'a', value: 'old' })),
  });
  table = await table.delete({ where: 'id = 2' });
  const merged = await table.merge([
    { group: 'a', id: 2, value: 'restored' }, { group: 'a', id: 3, value: 'ignored' },
    { group: 'a', id: null, value: 'new' }, { group: 'b', id: 1, value: 'other' },
  ], { keys: ['group', 'id'], whenMatched: 'keep' });
  const rows = await (await openTable(path)).read();
  assert.deepEqual(rows.map(({ id, group, value }) => [id, group, value]).sort(), [
    [1, 'a', 'old'], [3, 'a', 'old'], [null, 'a', 'old'], [2, 'a', 'restored'],
    [null, 'a', 'new'], [1, 'b', 'other'],
  ].sort());
  const changes = await Array.fromAsync(merged.changes(2, 2));
  assert.deepEqual(changes.map(row => row._change_type), ['insert', 'insert', 'insert']);
  assert.equal((await merged.operationMetrics()).insertedRows, 3);
});

test('copy-on-write skips in-range misses and retains groups before and after a match', async (t) => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-merge-groups-'), { syncWrites: false });
  const rows = Array.from({ length: 100 }, (_, i) => ({ id: i * 2, group: `row-${i}` }));
  const original = await createTable(storage, schema, { rows });
  const progress = [];
  const unchanged = await original.merge([{ id: 41 }], {
    keys: ['id'], whenNotMatched: 'ignore', maxRowsPerFile: 5, onProgress: event => progress.push(event),
  });
  assert.strictEqual(unchanged, original);
  assert.deepEqual(progress, []);
  let table = await original.setProperties({ 'delta.parquet.row-group-size-bytes': '300' });
  table = await table.overwrite(rows);
  assert.ok(parquetMetadata(await storage.read(table.files()[0].path)).row_groups.length > 2);
  const patch = { id: 100, group: 'updated' };
  const merged = await table.merge([patch], { keys: ['id'] });
  assert.deepEqual(await merged.read(), rows.with(50, patch));
});

test('vector rewrites reuse the footer and preserve masked positions, row IDs and change data', async (t) => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-merge-positions-'), { syncWrites: false });
  const rows = Array.from({ length: 8200 }, (_, id) => ({ id, group: 'old' }));
  let table = await createTable(storage, schema, {
    rows, deletionVectors: true, rowTracking: true, changeDataFeed: true, columnMapping: 'name',
  });
  const path = table.files()[0].path;
  table = await table.delete({ where: 'id = 4096' });
  let reads = 0;
  const read = storage.read.bind(storage);
  storage.read = async (key, ...args) => {
    if (key === path) {reads++;}
    return read(key, ...args);
  };
  table = await table.merge([1, 4096, 8198].map(id => ({ id, group: 'new' })), {
    on: 'source.id = target.id', whenMatched: [{ action: 'update' }], whenNotMatched: [{ action: 'insert' }],
  });
  assert.equal(reads, 1);
  assert.equal(Number(table.files().find(file => file.path === path).deletionVector.cardinality), 3);
  const result = await (await openTable(storage)).read({ includeRowTracking: true });
  assert.equal(result.length, rows.length);
  assert.equal(new Set(result.map(row => row._metadata.row_id)).size, rows.length);
  const updated = result.filter(row => row.group === 'new').sort((a, b) => a.id - b.id);
  assert.deepEqual(updated.map(row => row.id), [1, 4096, 8198]);
  assert.equal(updated[0]._metadata.row_id, 1n);
  assert.equal(updated[2]._metadata.row_id, 8198n);
  assert.notEqual(updated[1]._metadata.row_id, 4096n);
  assert.deepEqual((await Array.fromAsync(table.changes(2, 2))).map(row => row._change_type).sort(),
    ['insert', 'update_postimage', 'update_postimage', 'update_preimage', 'update_preimage']);
  table = await table.delete({ where: "group = 'old'" });
  assert.ok(table.files().every(file => file.path !== path));
  assert.deepEqual((await table.read()).map(row => row.id).sort((a, b) => a - b), [1, 4096, 8198]);
});
