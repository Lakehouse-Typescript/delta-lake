import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { compile } from '../dist/expression-parser.js';
import { planMergeJoin } from '../dist/merge-join.js';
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

test('builds conservative SQL merge predicates from required keys', () => {
  const source = [{ id: 1, group: null }, { id: 2, group: 'a' }, { id: null, group: 'z' }];
  const sql = 'target.id = source.id AND source.group <=> target.group';
  const predicate = bindPredicate(planMergeJoin(sql, schema, schema, source).filePredicate, schema);
  assert.notEqual(predicate.forFile({ ...file('match', { id: 1 }), partitionValues: { group: null } },
    new Set(['group']), 'none'), false);
  assert.equal(predicate.forFile(file('other', { id: 9 }), new Set(), 'none'), false);
  const literal = bindPredicate(planMergeJoin("target.id = source.id AND 'a' = target.group", schema, schema,
    [{ id: 1 }, { id: 2 }]).filePredicate, schema);
  assert.equal(literal.forFile({ ...file('other', { id: 2 }), partitionValues: { group: 'b' } }, new Set(['group']), 'none'), false);
  assert.equal(planMergeJoin('target.id = source.id OR target.group = source.group', schema, schema, source).filePredicate, undefined);
  assert.equal(planMergeJoin(sql, schema, schema, [{ id: Symbol(), group: 'a' }]).filePredicate, undefined);
});

test('grouped SQL joins index only matching source rows and retain target filters', () => {
  const source = [
    { id: 1, group: null }, { id: 1, group: ')' }, { id: 2, group: null }, { id: 1, group: null },
  ];
  const flat = "target.id = source.id AND source.group <=> target.group AND target.group != '('";
  const grouped = "((target.id = source.id) AND ((source.group <=> target.group) AND (target.group != '(')))";
  const { candidates, filePredicate } = planMergeJoin(grouped, schema, schema, source);
  assert.deepEqual(candidates({ id: 1, group: null }).map(([index]) => index), [0, 3]);
  assert.deepEqual(candidates({ id: 1, group: ')' }).map(([index]) => index), [1]);
  assert.deepEqual(candidates({ id: null, group: null }), []);
  const predicate = planMergeJoin(flat, schema, schema, source).filePredicate;
  assert.ok(predicate);
  assert.deepEqual(filePredicate, predicate);
});

test('version checks and source filters keep the equality index without filtering out unmatched sources', () => {
  const fields = { type: 'struct', fields: [...schema.fields, field('seq', 'long')] };
  const source = Array.from({ length: 10000 }, (_, id) => ({ id, group: 'skip', seq: 1n }));
  const sql = "source.seq > target.seq AND (target.id = source.id AND 'skip' <> source.group) AND source.seq IS NOT NULL";
  const { candidates, filePredicate } = planMergeJoin(sql, fields, fields, source);
  assert.equal(source.reduce((count, row) => count + candidates(row).length, 0), source.length);
  assert.deepEqual(candidates({ id: 17, seq: 2n }), [[17, source[17]]]);
  const predicate = bindPredicate(filePredicate, fields);
  assert.equal(predicate.forFile(file('outside', { id: 10000 }), new Set(), 'none'), false);
  assert.notEqual(predicate.forFile(file('inside', { id: 17, group: 'skip' }), new Set(), 'none'), false);
});

test('target null checks prune partitions alongside null-safe keys', () => {
  const source = [{ id: null, group: 'a' }];
  for (const [check, match, miss] of [['IS NULL', null, 'a'], ['IS NOT NULL', 'a', null]]) {
    const sql = `target.id <=> source.id AND target.group ${check}`;
    const { candidates, filePredicate } = planMergeJoin(sql, schema, schema, source);
    assert.deepEqual(candidates({ id: 1 }), []);
    assert.deepEqual(candidates({ id: null }), [[0, source[0]]]);
    const predicate = bindPredicate(filePredicate, schema);
    const partition = group => ({ ...file('part'), partitionValues: { group } });
    assert.notEqual(predicate.forFile(partition(match), new Set(['group']), 'none'), false);
    assert.equal(predicate.forFile(partition(miss), new Set(['group']), 'none'), false);
  }
});

test('grouping never turns OR, NOT or computed comparisons into merge keys', () => {
  const source = [{ id: 1, group: 'a' }, { id: 2, group: 'b' }];
  for (const sql of [
    '(target.id = source.id OR target.group = source.group)',
    'NOT (target.id = source.id)',
    '(target.id + 1) = source.id',
    '(target.id = source.id) = false',
    '(target.id = source.id) IS NULL',
    'coalesce(target.id = source.id, true)',
    'CAST(target.id AS INT) = source.id',
    'source.id > target.id AND source.group IS NOT NULL',
    'source.id = target.id AND source.group IS NULL OR target.group IS NULL',
  ]) {
    const { candidates, filePredicate } = planMergeJoin(sql, schema, schema, source);
    assert.equal(filePredicate, undefined, sql);
    assert.equal(candidates(source[0]).length, source.length, sql);
  }
});

test('mixed integer equality uses the target representation for indexing and pruning', () => {
  const incoming = { type: 'struct', fields: [field('id', 'long'), field('group', 'string')] };
  const source = Array.from({ length: 10000 }, (_, id) => ({ id: BigInt(id), group: 'a' }));
  source.push({ id: 9007199254740993n, group: 'a' });
  const sql = 'source.id = target.id';
  const plan = planMergeJoin(sql, incoming, schema, source);
  let pairs = 0;
  for (let id = 0; id < 10000; id++) {pairs += plan.candidates({ id }).length;}
  assert.equal(pairs, 10000);
  const predicate = bindPredicate(plan.filePredicate, schema);
  assert.equal(predicate.forFile(file('outside', { id: 10000 }), new Set(), 'none'), false);
  const target = { id: 1, group: 'a' };
  const composite = planMergeJoin(sql + ' AND source.group = target.group', incoming, schema, source);
  assert.deepEqual(composite.candidates(target), [[1, source[1]]]);
  assert.equal(bindPredicate(composite.filePredicate, schema).evaluate(f => target[f.name]), true);
  assert.ok(composite.matches({ target, source: source[1] }));
});

test('mixed integer candidates agree with full SQL evaluation across widths and null semantics', () => {
  const types = ['byte', 'short', 'integer', 'long'];
  const integers = [-128, 0, 0, 127, -129, 128, -32768, 32767, -32769, 32768, -2147483648, 2147483647];
  const values = [integers.slice(0, 4), integers.slice(0, 8), integers,
    [...integers.map(BigInt), -2147483649n, 2147483648n, -9223372036854775808n, 9223372036854775807n]];
  for (const [i, sourceType] of types.entries()) {
    const sourceSchema = { type: 'struct', fields: [field('key', sourceType)] };
    const source = [null, ...values[i]].map(key => ({ key }));
    for (const [j, targetType] of types.entries()) {
      const targetSchema = { type: 'struct', fields: [field('id', targetType)] };
      for (const sql of ['target.id = source.key', 'source.key <=> target.id']) {
        const plan = planMergeJoin(sql, sourceSchema, targetSchema, source);
        const filter = bindPredicate(plan.filePredicate, targetSchema);
        const full = compile(sql, plan.scope, 'full scan').expression;
        for (const id of [null, ...values[j]]) {
          const target = { id };
          const expected = source.flatMap((row, k) => full.read({ target, source: row }) === true ? [k] : []);
          assert.deepEqual(plan.candidates(target).map(([k]) => k), expected);
          assert.equal(filter.evaluate(() => id) === true, expected.length > 0);
        }
      }
    }
  }
});

test('mixed floating-point and decimal equality still uses the full SQL comparator', () => {
  for (const [type, value] of [['double', 1], ['decimal(6,2)', '1.00']]) {
    const incoming = { type: 'struct', fields: [field('id', type)] };
    const source = [{ id: value }, { id: null }];
    const plan = planMergeJoin('source.id = target.id', incoming, schema, source);
    assert.equal(plan.filePredicate, undefined);
    assert.equal(plan.candidates({ id: 1 }).length, 2);
    assert.ok(plan.matches({ target: { id: 1 }, source: source[0] }));
  }
});

test('mixed integer MERGE skips unrelated files and retains out-of-range sources for inserts', async t => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-merge-integer-'), { syncWrites: false });
  const table = await createTable(storage, schema, {
    rows: [1, 2, 3].map(id => ({ id, group: 'old' })), maxRowsPerFile: 1, columnMapping: 'name',
  });
  const scanned = new Set();
  const read = storage.read.bind(storage);
  storage.read = async (key, ...args) => {
    if (key.endsWith('.parquet')) {scanned.add(key);}
    return read(key, ...args);
  };
  const options = {
    on: 'target.id = source.key',
    sourceSchema: { type: 'struct', fields: [field('key', 'long'), field('group', 'string')] },
    whenMatched: [{ action: 'update', set: { group: 'source.group' } }],
  };
  const merged = await table.merge([{ key: 2n, group: 'new' }, { key: 9223372036854775807n, group: 'large' }], {
    ...options, whenNotMatched: [{ action: 'insert', values: { id: '4', group: 'source.group' } }],
  });
  assert.equal(scanned.size, 1);
  assert.deepEqual((await merged.read()).sort((a, b) => a.id - b.id), [
    { id: 1, group: 'old' }, { id: 2, group: 'new' }, { id: 3, group: 'old' }, { id: 4, group: 'large' },
  ]);
  const removed = await merged.merge([{ key: 2n, group: 'kept' }], {
    ...options, whenNotMatchedBySource: [{ action: 'delete' }],
  });
  assert.deepEqual(await removed.read(), [{ id: 2, group: 'kept' }]);
});

test('a required equality stays indexed alongside compound SQL conditions', () => {
  const source = Array.from({ length: 10000 }, (_, id) => ({ id, group: 'a' }));
  for (const residual of [
    '(target.group = source.group OR target.group IS NULL)',
    "target.group IN ('a', 'b')",
    'target.id BETWEEN 0 AND 9999',
    'NOT (source.group = target.group)',
    '(target.id + 1) > source.id',
    'CAST(source.id AS LONG) > 0',
    "coalesce(target.group, 'and') = source.group",
    'source.group = source.group',
  ]) {
    const sql = `target.id = source.id AND ${residual}`;
    const { candidates, filePredicate } = planMergeJoin(sql, schema, schema, source);
    assert.equal(source.reduce((n, row) => n + candidates(row).length, 0), source.length, sql);
    assert.deepEqual(candidates({ id: 4, group: 'b' }), [[4, source[4]]], sql);
    const predicate = bindPredicate(filePredicate, schema);
    assert.equal(predicate.forFile(file('outside', { id: 10000 }), new Set(), 'none'), false, sql);
  }
});

test('indexed matches agree with a full scan for nulls, duplicate keys and nested logic', () => {
  const fields = { type: 'struct', fields: [...schema.fields, field('score', 'double')] };
  const rows = [null, 0, 1].flatMap(id => [null, 'null', 'a', 'a,b', '🐳'].flatMap(group =>
    [null, -0, 0, NaN, Infinity, -Infinity].map(score => ({ id, group, score }))));
  for (const sql of [
    '(target.id) = (source.id) AND (source.group = target.group OR target.group IS NULL)',
    "target.id <=> source.id AND NOT (target.group IN ('a', 'null'))",
    'source.group <=> target.group AND target.score <=> source.score AND source.id BETWEEN 0 AND 1',
    'target.score = source.score AND (target.id IS NULL OR source.id > target.id)',
    'target.group = source.group AND ((source.id = target.id) = false OR source.score IS NULL)',
    'target.id = source.id AND target.group IS NULL OR target.score = source.score',
  ]) {
    const plan = planMergeJoin(sql, fields, fields, rows);
    const full = compile(sql, plan.scope, 'full scan').expression;
    const filter = plan.filePredicate && bindPredicate(plan.filePredicate, fields);
    for (const target of rows) {
      const expected = rows.flatMap((source, i) => full.read({ source, target }) === true ? [i] : []);
      const pruned = filter && filter.evaluate(field => target[field.name]) !== true;
      const actual = pruned ? [] : plan.candidates(target).flatMap(([i, source]) => plan.matches({ source, target }) ? [i] : []);
      assert.deepEqual(actual, expected, sql);
    }
  }
});

test('MERGE prunes target partitions without losing unmatched sources or by-source deletes', async (t) => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-merge-filters-'), { syncWrites: false });
  const target = { type: 'struct', fields: [...schema.fields, field('seq', 'integer')] };
  const rows = [
    { id: 1, group: 'a', seq: null }, { id: 2, group: 'b', seq: 2 }, { id: 3, group: 'c', seq: 3 },
  ];
  const table = await createTable(storage, target, { partitionBy: ['group'], rows, columnMapping: 'name' });
  const scanned = new Set();
  const read = storage.read.bind(storage);
  storage.read = async (key, ...args) => {
    if (key.endsWith('.parquet')) {scanned.add(key);}
    return read(key, ...args);
  };
  const on = "target.id = source.id AND target.group IN ('a', 'b') AND (target.seq IS NULL OR source.seq > target.seq)";
  const incoming = [{ id: 1, group: 'a', seq: 1 }, { id: 2, group: 'b', seq: 1 }, { id: 3, group: 'c', seq: 4 }];
  const merged = await table.merge(incoming, {
    on, whenMatched: [{ action: 'update' }], whenNotMatched: [{ action: 'insert' }],
  });
  assert.equal(scanned.size, 2);
  const order = (a, b) => a.id - b.id || a.seq - b.seq;
  assert.deepEqual((await merged.read()).sort(order), [...incoming, rows[1], rows[2]].sort(order));
  const removed = await merged.merge([incoming[0]], {
    on: "target.id = source.id AND target.group IN ('a', 'b')",
    whenNotMatchedBySource: [{ action: 'delete' }],
  });
  assert.deepEqual(await removed.read(), [incoming[0]]);
});

test('MERGE evaluates conversions on candidate pairs and propagates their errors', async (t) => {
  const table = await createTable(await tempDirectory(t, 'delta-merge-casts-'), schema, {
    rows: [{ id: 1, group: 'old' }],
  });
  const options = {
    on: 'CAST(source.group AS INT) > 0 AND target.id = source.id',
    whenMatched: [{ action: 'update' }],
  };
  const merged = await table.merge([{ id: 2, group: 'invalid' }, { id: 1, group: '7' }], options);
  assert.deepEqual(await merged.read(), [{ id: 1, group: '7' }]);
  await assert.rejects(merged.merge([{ id: 1, group: 'invalid' }], options), { deltaCode: 'INVALID_ARGUMENT' });
  assert.equal((await merged.latest()).version, merged.version);
});

test('a Variant IN (NULL) filter stays in SQL evaluation alongside an indexed key', () => {
  const fields = { type: 'struct', fields: [...schema.fields, field('payload', 'variant')] };
  const source = [{ id: 1 }, { id: 2 }];
  const sql = 'source.id = target.id AND (target.payload IN (NULL) OR target.id = 2)';
  const plan = planMergeJoin(sql, fields, fields, source);
  const filter = bindPredicate(plan.filePredicate, fields);
  for (const row of source) {
    const target = { ...row, payload: null };
    assert.equal(filter.evaluate(field => target[field.name]), true);
    assert.equal(plan.matches({ source: row, target }), row.id === 2);
  }
});

test('SQL IN and MERGE use the same UTF-8 string equality as reads', async (t) => {
  const rows = [{ id: 1, group: '\ufffd' }];
  const table = await createTable(await tempDirectory(t, 'delta-merge-utf8-'), schema, { rows });
  const filter = "group IN ('\\uD800')";
  assert.deepEqual(await table.read({ where: filter }), rows);
  const source = [{ id: 1, group: 'matched' }];
  const merged = await table.merge(source, {
    on: `target.id = source.id AND target.${filter}`,
    whenMatched: [{ action: 'update' }], whenNotMatched: [{ action: 'insert' }],
  });
  assert.deepEqual(await merged.read(), source);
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
