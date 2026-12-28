import assert from 'node:assert/strict';
import { mkdir, readdir, readFile, rename, rm, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { parquetMetadata } from './parquet-utils.mjs';
import { createTable, DeltaCommitConflictError, FileStorage, openTable, UnsupportedDeltaFeatureError } from 'delta-typescript';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const schema = (...fields) => ({ type: 'struct', fields });
const sales = schema(field('id', 'long', false), field('region', 'string'), field('amount', 'decimal(38,10)'));

class CountingStorage extends FileStorage {
  dataReads = new Set();
  read(path, range) {
    if (path.endsWith('.parquet')) {this.dataReads.add(path);}
    return super.read(path, range);
  }
}

const directory = (t) => tempDirectory(t, 'delta # table ');

function flatPageEncodings(metadata, pageType) {
  const { columns } = metadata.row_groups[0];
  return columns.map(({ meta_data }) => {
    // V1 and V2 pages can both carry delta-encoded integers.
    const pages = meta_data.encoding_stats.filter(({ page_type }) => page_type !== 'DICTIONARY_PAGE');
    assert.ok(pages.length > 0);
    assert.ok(pages.every(({ page_type, count }) => page_type === pageType && count > 0));
    return pages.map(({ encoding }) => encoding);
  });
}

test('buffered storage keeps exclusive publication and reports its mode', async (t) => {
  const path = await directory(t);
  assert.equal(new FileStorage(path).syncWrites, true);
  const store = new FileStorage(path, { syncWrites: false });
  assert.equal(store.syncWrites, false);
  const bytes = [Buffer.from('first'), Buffer.from('second')];
  const receipts = await Promise.all(bytes.map((value) => store.create('proof', value)));
  assert.deepEqual(receipts.toSorted(), [false, true]);
  assert.deepEqual([...await store.read('proof')], [...bytes[receipts.indexOf(true)]]);
  assert.deepEqual(await readdir(path), ['proof']);
});

test('columnar overwrite replaces the pinned snapshot and validates input before publishing', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema(field('id', 'long', false), field('text', 'string')), { rows: [{ id: 4 }] });
  const columns = { id: new Int32Array([1, 2, 3]), text: ['a', null, 'c'] };
  const updated = await table.overwrite({ rowCount: 3, columns }, { maxRowsPerFile: 2 });
  assert.equal(updated.version, 1n);
  assert.equal(updated.files().length, 2);
  assert.deepEqual(await table.read(), [{ id: 4n, text: null }]);
  assert.deepEqual(await updated.read(), [{ id: 1n, text: 'a' }, { id: 2n, text: null }, { id: 3n, text: 'c' }]);
  await assert.rejects(updated.overwrite({ rowCount: 1, columns }), /invalid vector length/);
  assert.equal((await updated.latest()).version, 1n);
});

test('creates a table with validated column vectors in version zero', async (t) => {
  const path = await directory(t);
  const layout = schema(field('id', 'long', false), field('label', 'string'));
  const columnar = { rowCount: 2, columns: { id: new BigInt64Array([9_007_199_254_740_993n, 5n]), label: ['雪', null] } };
  await assert.rejects(createTable(path, layout, { rows: [], columnar }), /either rows or column vectors/);
  await assert.rejects(createTable(path, layout, { columnar: { ...columnar, rowCount: 1 } }), /invalid vector length/);
  const table = await createTable(path, layout, { columnar, maxRowsPerFile: 1 });
  assert.equal(table.version, 0n);
  assert.equal(table.files().length, 2);
  assert.deepEqual(await (await openTable(path)).read(), [{ id: 9_007_199_254_740_993n, label: '雪' }, { id: 5n, label: null }]);
});

test('compaction still fills newly added columns for older files', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema(field('id', 'integer', false)), { rows: [{ id: 1 }] });
  const extended = await table.addColumns([field('label', 'string')]);
  const before = await extended.append([{ id: 2, label: 'new' }]);
  const updated = await before.optimize({ maxRowsPerFile: 2, copyRowGroups: true });
  assert.equal(updated.files().length, 1);
  assert.deepEqual(await updated.read(), [{ id: 1, label: null }, { id: 2, label: 'new' }]);
  assert.ok(updated.files().every((file) => !file.dataChange));
});

test('compaction can concatenate compatible Parquet row groups under the row limit', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema(field('id', 'long', false), field('label', 'string')), {
    rows: [{ id: 3, label: 'a' }, { id: 4, label: null }],
    maxRowsPerFile: 1,
  });
  const compacted = await table.optimize({ copyRowGroups: true });
  const [file] = compacted.files();
  assert.equal(compacted.files().length, 1);
  assert.equal(file.dataChange, false);
  const footer = parquetMetadata(await readFile(join(path, file.path)));
  assert.deepEqual(footer.row_groups.map(({ num_rows }) => num_rows), [1n, 1n]);
  assert.deepEqual(await compacted.read(), await table.read());

  const pathWithLimit = await directory(t);
  const limited = await createTable(pathWithLimit, table.schema, { rows: await table.read(), maxRowsPerFile: 1 });
  const rewritten = await limited.optimize({ maxRowsPerFile: 1, copyRowGroups: true });
  assert.equal(rewritten.files().length, 2);
  assert.deepEqual(await rewritten.read(), await limited.read());
});

test('creates and updates an interoperable partitioned table with exact numeric types', async (t) => {
  const path = await directory(t);
  const id = 9_007_199_254_740_993n;
  const amount = '-9876543210123456789012345678.1234567890';
  const original = await createTable(pathToFileURL(path), sales, {
    partitionBy: ['region'], rows: [{ id, amount, region: 'East' }, { id: 2n, amount: '0', region: null }],
    changeDataFeed: true, maxRowsPerFile: 1,
  });
  assert.equal(original.version, 0n);
  assert.deepEqual(await original.read({ columns: ['id', 'region'], where: (row) => row.amount === amount }), [
    { id, region: 'East' },
  ]);
  assert.deepEqual(await original.read({ columns: ['region'] }), [{ region: 'East' }, { region: null }]);

  const updated = await original.update({ where: (row) => row.id === id, values: { amount: '100.50' } });
  assert.equal(updated.version, 1n);
  assert.equal((await original.read())[0].amount, amount);
  assert.equal((await updated.read()).find((row) => row.id === id).amount, '100.5000000000');
  const cdf = await Array.fromAsync(updated.changes(1n));
  assert.deepEqual(cdf.map((row) => [row._change_type, row.amount]), [
    ['update_preimage', amount], ['update_postimage', '100.5000000000'],
  ]);
  assert.ok(cdf.every((row) => row._commit_version === 1n && row._commit_timestamp instanceof Date));

  const merged = await updated.merge([
    { id, amount: '20', region: 'East' }, { id: 3n, amount: '0', region: 'Other' },
  ], { keys: ['id'] });
  const deleted = await merged.delete({ where: (row) => row.region === null });
  const widened = await deleted.addColumns([field('note', 'string')]);
  const singleton = widened.files().find((file) => file.partitionValues.region === 'Other');
  const withSmallFiles = await widened.append([{ id: 4n, region: 'East', amount: '2' }]);
  const compacted = await withSmallFiles.optimize();
  const records = await compacted.read();
  assert.deepEqual(new Map(records.map((row) => [row.id, row.note])), new Map([[3n, null], [id, null], [4n, null]]));
  assert.ok(compacted.files().some((file) => file.path === singleton.path));
  assert.ok(compacted.files().filter((file) => file.partitionValues.region === 'East').every((file) => file.dataChange === false));
  assert.deepEqual(await Array.fromAsync(compacted.changes(compacted.version)), []);
  const empty = await compacted.overwrite([]);
  assert.deepEqual(await empty.read(), []);
  assert.equal((await empty.atVersion(0n)).version, 0n);
  assert.equal((await empty.history({ limit: 2 })).length, 2);
});

test('retries concurrent appends and rejects a stale overwrite', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema(field('id', 'long', false)));
  await Promise.all([table.append([{ id: 1n }]), table.append([{ id: 2n }])]);
  const current = await table.latest();
  assert.equal(current.version, 2n);
  assert.deepEqual((await current.read()).map((row) => row.id).sort(), [1n, 2n]);
  await assert.rejects(table.overwrite([{ id: 3n }]), DeltaCommitConflictError);
  const transaction = { appId: 'loader', version: 9_007_199_254_740_993n };
  const result = await Promise.all([
    current.append([{ id: 3n }], { transaction }),
    current.append([{ id: 3n }], { transaction }),
  ]);
  assert.ok(result.every((snapshot) => snapshot.version === 3n));
  const latest = await current.latest();
  assert.equal(latest.transactionVersion('loader'), transaction.version);
  assert.deepEqual((await latest.read()).map((row) => row.id).sort(), [1n, 2n, 3n]);
  const files = await readdir(path);
  assert.equal(files.filter((name) => name.endsWith('.parquet')).length, 3);
  assert.ok((await readdir(join(path, '_delta_log'))).every((name) => name.endsWith('.json')));
});

test('cleans up files when another staged write in the batch fails', async (t) => {
  class FailingStorage extends FileStorage {
    writes = 0;
    async create(key, bytes) {
      if (key.endsWith('.parquet')) {
        if (++this.writes === 1) {throw new Error('Failed to stage data');}
      }
      return super.create(key, bytes);
    }
  }
  const path = await directory(t);
  const table = await createTable(new FailingStorage(path), sales, { partitionBy: ['region'] });
  await assert.rejects(table.append([
    { id: 1n, region: 'East', amount: '1' }, { id: 2n, region: 'West', amount: '2' },
  ]), /Failed to stage data/);
  assert.equal((await table.latest()).version, 0n);
  assert.equal((await readdir(path)).filter((name) => name.endsWith('.parquet')).length, 0);
});

test('discards the local commit and replacement files when staging change data fails', async (t) => {
  const path = await directory(t);
  const rows = [{ id: 1n, region: 'East', amount: '1' }];
  const table = await createTable(path, sales, { rows, changeDataFeed: true });
  await writeFile(join(path, '_change_data'), '');
  const initial = (await readdir(path)).sort();
  await assert.rejects(table.update({ where: (row) => row.id === 1n, values: { amount: '2' } }), { code: 'ENOTDIR' });
  assert.deepEqual((await readdir(path)).sort(), initial);
  assert.deepEqual(await readdir(join(path, '_delta_log')), ['00000000000000000000.json']);
  assert.equal((await table.latest()).version, 0n);
});

test('cleans grouped files after a staging failure or commit conflict', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema(field('id', 'integer'), field('region', 'string')), {
    partitionBy: ['region'],
  });
  const rows = Array.from({ length: 600 }, (_, id) => ({ id, region: String(id % 6) }));
  const log = join(path, '_delta_log');
  const savedLog = join(path, 'saved-log');
  await rename(log, savedLog);
  await writeFile(log, '');
  await assert.rejects(table.append(rows), { code: 'ENOTDIR' });
  assert.deepEqual((await readdir(path)).sort(), ['_delta_log', 'saved-log']);
  await rm(log);
  await rename(savedLog, log);
  const attempts = await Promise.allSettled([
    table.append(rows, { retries: 0 }), table.append(rows, { retries: 0 }),
  ]);
  assert.equal(attempts.filter(({ status }) => status === 'fulfilled').length, 1);
  assert.ok(attempts.find(({ status }) => status === 'rejected').reason instanceof DeltaCommitConflictError);
  const updated = await openTable(path);
  assert.equal(updated.version, 1n);
  assert.equal(updated.files().length, 6);
  const actual = await updated.read();
  const ordered = await Array.fromAsync(updated.scan());
  assert.deepEqual(actual, ordered);
  assert.deepEqual(actual.sort((left, right) => left.id - right.id), rows);
  assert.equal((await readdir(path)).length, 7);
});

test('validates and partitions a flat batch before staging its files', async (t) => {
  const root = await directory(t);
  const table = await createTable(root, schema(
    field('id', 'long', false), field('region', 'string', true), field('label', 'string', true),
  ), { partitionBy: ['region'], columnMapping: 'id' });
  const rows = Array.from({ length: 600 }, (_, id) => ({
    id: BigInt(id), region: id % 2 ? 'west' : null, label: id % 5 === 0 ? null : ['', '花束'][Number(id % 3 === 0)],
  }));
  const appended = await table.append(rows.map((row) => ({ ...row, id: Number(row.id) })), { maxRowsPerFile: 300 });
  assert.equal(appended.files().length, 2);
  const restored = (await appended.read()).sort((left, right) => Number(left.id - right.id));
  assert.deepEqual(restored, rows);
  const isNull = { op: 'is-null', column: 'label' };
  const projected = { columns: ['id'] };
  const nullRows = await appended.read({ ...projected, where: isNull });
  assert.deepEqual(await Array.fromAsync(appended.scan({ ...projected, where: isNull, limit: 7 })), nullRows.slice(0, 7));
  assert.deepEqual(
    nullRows.sort((left, right) => Number(left.id - right.id)),
    rows.filter(({ label }) => label === null).map(({ id }) => ({ id })),
  );
  const where = { op: 'or', predicates: [isNull, { op: 'eq', column: 'label', value: '' }] };
  assert.deepEqual(
    (await appended.read({ ...projected, where })).sort((left, right) => Number(left.id - right.id)),
    rows.filter(({ label }) => label === null || label === '').map(({ id }) => ({ id })),
  );

  const filesBefore = await readdir(root);
  const invalid = [...rows.slice(0, -1), { ...rows.at(-1), id: Number.MAX_SAFE_INTEGER + 1 }];
  await assert.rejects(appended.append(invalid, { maxRowsPerFile: 300 }), /Column id/);
  assert.deepEqual(await readdir(root), filesBefore);
  assert.equal((await openTable(root)).version, 1n);
});

test('packs flat pages and preserves full signed long values', async (t) => {
  const path = await directory(t);
  const rows = Array.from({ length: 1251 }, (_, index) => ({
    id: index - 512,
    descending: index % 7 ? 10_000 - index : null,
    wide: index % 2 ? -9_223_372_036_854_775_808n : Number.MAX_SAFE_INTEGER - index,
    label: index % 7 ? `label-${index % 112}` : null,
    note: index % 11 ? `note-${index % 7}` : null,
    region: 'west',
  }));
  const table = await createTable(path, schema(field('id', 'long'), field('descending', 'integer'), field('wide', 'long'),
    field('label', 'string'), field('note', 'string'), field('region', 'string')), { rows });
  const file = await readFile(join(path, table.files()[0].path));
  const metadata = parquetMetadata(file.buffer.slice(file.byteOffset, file.byteOffset + file.byteLength));
  const encodings = flatPageEncodings(metadata, 'DATA_PAGE');
  for (const column of encodings.slice(0, 2)) {
    assert.ok(column.every((encoding) => encoding === 'PLAIN' || encoding === 'DELTA_BINARY_PACKED'));
  }
  assert.ok(encodings[2].includes('PLAIN'));
  assert.ok(!encodings[3].includes('DELTA_LENGTH_BYTE_ARRAY'));
  assert.ok(encodings[4].includes('RLE_DICTIONARY'));
  assert.ok(encodings[5].includes('RLE_DICTIONARY'));
  assert.equal(JSON.parse(table.files()[0].stats).maxValues.id, rows.at(-1).id);
  assert.deepEqual(await table.read(), rows.map((row) => ({ ...row, id: BigInt(row.id), wide: BigInt(row.wide) })));

  const before = await readdir(path);
  const invalid = [...rows.slice(0, 300), {
    ...rows[300],
    get id() { throw new Error('cannot read id'); },
  }];
  await assert.rejects(table.append(invalid, { maxRowsPerFile: 128 }), /Column id: cannot read id/);
  assert.deepEqual(await readdir(path), before);
  assert.equal((await table.latest()).version, 0n);
});

test('uses delta encodings for flat data page v2 columns', async (t) => {
  const path = await directory(t);
  let table = await createTable(path, schema(field('id', 'long', false), field('label', 'string')));
  table = await table.setProperties({ 'delta.parquet.format.version': '2.0.0' });
  const rows = Array.from({ length: 512 }, (_, id) => ({
    id,
    label: `common-prefix-${String(id).padStart(4, '0')}`,
  }));
  table = await table.append(rows);
  const file = await readFile(join(path, table.files()[0].path));
  const metadata = parquetMetadata(file.buffer.slice(file.byteOffset, file.byteOffset + file.byteLength));
  const encodings = flatPageEncodings(metadata, 'DATA_PAGE_V2');
  assert.ok(encodings[0].includes('DELTA_BINARY_PACKED'));
  assert.ok(encodings[1].includes('DELTA_BYTE_ARRAY') || encodings[1].includes('DELTA_LENGTH_BYTE_ARRAY'));
  assert.deepEqual(await table.read(), rows.map((row) => ({ ...row, id: BigInt(row.id) })));
});

test('writes only the rows yielded by an array with a custom iterator', async (t) => {
  const path = await directory(t);
  const base = await createTable(path, schema(field('id', 'long', false), field('label', 'string')));
  const rows = Array.from({ length: 306 }, (_, id) => ({ id, label: `値-${id}` }));
  const input = new Array(900);
  input[Symbol.iterator] = () => rows.values();
  const appended = await base.append(input, { maxRowsPerFile: 211 });
  assert.equal(appended.files().length, 2);
  assert.deepEqual(await appended.read(), rows.map((row) => ({ ...row, id: BigInt(row.id) })));
});

test('columnar append captures typed vectors, splits files and rejects invalid input', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema(field('id', 'long', false), field('label', 'string')));
  const id = new BigInt64Array([1n, 2n, 9_007_199_254_740_993n]);
  const label = ['x', null, '花束'];
  const writing = table.append({ rowCount: 3, columns: { id, label } }, { maxRowsPerFile: 2 });
  id[0] = -1n;
  label[1] = 'changed';
  const updated = await writing;
  assert.equal(updated.files().length, 2);
  assert.deepEqual(await (await openTable(path)).read(), [
    { id: 1n, label: 'x' }, { id: 2n, label: null }, { id: 9_007_199_254_740_993n, label: '花束' },
  ]);
  await assert.rejects(updated.append({ rowCount: 2, columns: { id } }), /invalid vector length/);
  await assert.rejects(updated.append({ rowCount: 1, columns: { id: [null] } }), /non-nullable/);
  class MisreportedLength extends Int32Array {
    get length() { return 3; }
  }
  await assert.rejects(updated.append({ rowCount: 3, columns: { id: new MisreportedLength([1, 2]) } }), /invalid vector length/);
  assert.equal((await updated.latest()).version, 1n);
  const extremes = new Int32Array([-2_147_483_648, -1, 0, 2_147_483_647]);
  const appended = await updated.append({ rowCount: extremes.length, columns: { id: extremes } });
  assert.deepEqual((await appended.read()).slice(3), Array.from(extremes, (value) => ({ id: BigInt(value), label: null })));
});

test('columnar append routes mapped composite partitions and splits each partition', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema(field('id', 'long', false), field('region', 'string'), field('bucket', 'integer')), {
    partitionBy: ['region', 'bucket'], columnMapping: 'id',
  });
  const id = new Int32Array([0, 1, 2, 3, 4, 5]);
  const region = ['west', null, 'west', 'west', null, 'west'];
  const bucket = new Int32Array([1, 2, 1, 9, 2, 1]);
  const result = await table.append({ rowCount: id.length, columns: { id, region, bucket } }, { maxRowsPerFile: 2 });
  assert.equal(result.files().length, 4);
  const read = await (await openTable(path)).read();
  assert.deepEqual(read.sort((a, b) => Number(a.id - b.id)), Array.from(id, (value, index) => ({
    id: BigInt(value), region: region[index], bucket: bucket[index],
  })));
});

test('prunes mapped partitions and evaluates remaining predicates before projecting rows', async (t) => {
  const storage = new CountingStorage(await directory(t));
  const table = await createTable(storage, sales, {
    partitionBy: ['region'], columnMapping: 'id',
    rows: [
      { id: 1n, region: 'West', amount: '-100' },
      { id: 2n, region: 'West', amount: '-2' },
      { id: 3n, region: 'East', amount: '1000' },
      { id: 4n, region: null, amount: '1000' },
    ],
  });
  const west = { op: 'eq', column: 'region', value: 'West' };
  const greater = { op: 'gt', column: 'amount', value: '-10' };
  const westFile = table.files().find((file) => Object.values(file.partitionValues).includes('West')).path;
  const selected = await table.read({ columns: ['id'], where: { op: 'and', predicates: [greater, west] } });
  assert.deepEqual(selected, [{ id: 2n }]);
  assert.deepEqual([...storage.dataReads], [westFile]);

  assert.deepEqual(await table.read({ columns: ['id'], where: { op: 'not', predicate: west } }), [{ id: 3n }]);
  const either = { op: 'or', predicates: [west, { op: 'is-null', column: 'region' }] };
  assert.deepEqual(await Array.fromAsync(table.scan({ columns: ['id'], where: either, limit: 1 })), [{ id: 1n }]);
  await assert.rejects(table.read({ where: { op: 'eq', column: 'missing', value: 1 } }), /Unknown Delta column/);
});

test('uses exact integer file bounds for scans and rewrites', async (t) => {
  const path = await directory(t);
  const storage = new CountingStorage(path);
  const first = 9_007_199_254_740_992n;
  const rows = Array.from({ length: 6 }, (_, index) => ({ id: first + BigInt(index), note: `row-${index}` }));
  const original = await createTable(storage, schema(field('id', 'long', false), field('note', 'string')), {
    rows, maxRowsPerFile: 2, columnMapping: 'id',
  });
  const files = original.files();
  const physical = original.schema.fields[0].metadata['delta.columnMapping.physicalName'];
  assert.ok(files[1].stats.includes(JSON.stringify(physical) + ':' + (first + 2n)));
  const table = await original.latest();
  const where = { op: 'eq', column: 'id', value: first + 3n };
  assert.deepEqual(await table.read({ where }), [rows[3]]);
  assert.deepEqual([...storage.dataReads], [files[1].path]);
  storage.dataReads.clear();
  const membership = { op: 'in', column: 'id', values: [
    ...Array.from({ length: 30 }, (_, index) => first + 150n - BigInt(index)), first + 3n, null, first + 3n,
  ] };
  assert.deepEqual(await table.read({ where: membership }), [rows[3]]);
  assert.deepEqual([...storage.dataReads], [files[1].path]);
  storage.dataReads.clear();
  assert.deepEqual(await table.read({ where: { op: 'not', predicate: membership } }), []);
  assert.deepEqual([...storage.dataReads], []);
  const updated = await table.update({ where, values: { note: 'updated' } });
  assert.deepEqual([...storage.dataReads], [files[1].path]);
  assert.deepEqual(await updated.read({ where }), [{ ...rows[3], note: 'updated' }]);
  const deleted = await updated.delete({ where });
  assert.deepEqual(await deleted.read({ where }), []);
  assert.equal((await deleted.read()).length, rows.length - 1);
});

test('runs scan callbacks as rows are requested', async (t) => {
  const table = await createTable(await directory(t), schema(field('id', 'long')), {
    rows: [{ id: 1n }, { id: 2n }, { id: 3n }],
  });
  const seen = [];
  for await (const row of table.scan({ where: ({ id }) => {
    seen.push(id);
    return id > 1n;
  } })) {
    assert.equal(row.id, 2n);
    break;
  }
  assert.deepEqual(seen, [1n, 2n]);
});

test('keeps deletion vector positions across row groups and output batches', async (t) => {
  const path = await directory(t);
  const rows = Array.from({ length: 6_000 }, (_, id) => ({ id }));
  await createTable(path, schema(field('id', 'integer', false)), { rows });
  const commit = join(path, '_delta_log', '00000000000000000000.json');
  const actions = (await readFile(commit, 'utf8')).trimEnd().split('\n').map((line) => JSON.parse(line));
  actions.find((action) => action.protocol).protocol = {
    minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['deletionVectors'], writerFeatures: ['deletionVectors'],
  };
  const deleted = new Set([999, 1_000, 4_095, 4_096, 5_100]);
  // Portable Roaring array container for the five physical row positions above.
  actions.find((action) => action.add).add.deletionVector = {
    storageType: 'i', pathOrInlineDv: '^Bg9^0rr910000000000iXQKl0rr91000c45c8Xg>l6]I@%]8v(>ov0',
    sizeInBytes: 42, cardinality: deleted.size,
  };
  await writeFile(commit, actions.map((action) => JSON.stringify(action)).join('\n') + '\n');
  const table = await openTable(path);
  assert.deepEqual(await table.read(), rows.filter(({ id }) => !deleted.has(id)));
  assert.equal((await table.read({ columns: [] })).length, rows.length - deleted.size);
  const where = { op: 'gte', column: 'id', value: 999 };
  assert.deepEqual(await table.read({ where, limit: 2 }), [{ id: 1_001 }, { id: 1_002 }]);
  await table.checkpoint();
  await rm(commit);
  assert.deepEqual(await (await openTable(path)).read(), rows.filter(({ id }) => !deleted.has(id)));
});

test('round-trips ID mapping, nested values, and microsecond timestamps', async (t) => {
  const path = await directory(t);
  const structure = schema(
    field('item id', 'long', false),
    field('created at', 'timestamp_ntz'),
    field('event', schema(field('tags', { type: 'array', elementType: 'long', containsNull: true }))),
    field('labels', { type: 'map', keyType: 'string', valueType: 'long', valueContainsNull: true }),
    field('payload', 'binary'),
  );
  const table = await createTable(path, structure, {
    columnMapping: 'id', partitionBy: ['created at'],
    rows: [{ 'item id': 1n, 'created at': '1969-12-31 23:59:59.999999',
      event: { tags: [12n, null] }, labels: new Map([['a', 5n], ['b', null]]), payload: Uint8Array.of(0xff, 0x01) }],
  });
  const [row] = await table.read();
  assert.equal(row['item id'], 1n);
  assert.equal(row['created at'], -1n);
  assert.deepEqual(row.event, { tags: [12n, null] });
  assert.deepEqual(row.labels, new Map([['a', 5n], ['b', null]]));
  assert.deepEqual(row.payload, Uint8Array.of(0xff, 0x01));
  assert.deepEqual(table.protocol.readerFeatures, ['columnMapping', 'timestampNtz']);
});

test('reads null parents, empty lists, and null elements across row groups', async (t) => {
  const list = { type: 'array', elementType: 'integer', containsNull: true };
  const fields = schema(field('id', 'integer', false), field('values', list),
    field('event', schema(field('kind', 'string'), field('weights', list))));
  const variants = [null, [], [null], [17, null, -3]];
  const rows = Array.from({ length: 2005 }, (_, id) => ({
    id, values: variants[id % 4],
    event: id % 5 ? { kind: id % 3 ? 'type' : null, weights: variants[(id + 1) % 4] } : null,
  }));
  const table = await createTable(await directory(t), fields, { rows, columnMapping: 'id' });
  assert.deepEqual(await table.read(), rows);
  const where = { op: 'gte', column: 'id', value: 999 };
  assert.deepEqual(await table.read({ columns: ['event'], where, limit: 4 }),
    rows.slice(999, 1003).map(({ event }) => ({ event })));
});

test('projects quoted mapped names as own row properties', async (t) => {
  const table = await createTable(await directory(t), schema(
    field('__proto__', 'long'), field('column\u2028" punctuation', 'string'),
  ), {
    columnMapping: 'id', rows: [{ ['__proto__']: 1n, ['column\u2028" punctuation']: 'value' }],
  });
  const [row] = await table.read({ columns: ['column\u2028" punctuation', '__proto__'] });
  assert.equal(Object.getPrototypeOf(row), Object.prototype);
  assert.deepEqual(Object.keys(row), ['column\u2028" punctuation', '__proto__']);
  assert.equal(row.__proto__, 1n);
});

test('rejects unknown required reader features and non-contiguous logs', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema(field('id', 'long')));
  const file = (version) => join(path, '_delta_log', `${String(version).padStart(20, '0')}.json`);
  await writeFile(file(2), '{"commitInfo":{"operation":"TEST"}}\n');
  await assert.rejects(openTable(path), /cannot be reconstructed/);
  assert.equal((await table.atVersion(0n)).version, 0n);
  await rm(file(2));
  const protocol = { minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['futureFeature'], writerFeatures: ['futureFeature'] };
  await writeFile(file(1), `${JSON.stringify({ protocol })}\n`);
  await assert.rejects(openTable(path), UnsupportedDeltaFeatureError);
  await assert.rejects(openTable(path, { timestamp: Date.now() }), (error) =>
    error instanceof UnsupportedDeltaFeatureError || /Timestamp is outside the available Delta commit history/.test(error.message));
});

test('recovers from classic and V2 checkpoints after older commits are removed', async (t) => {
  for (const format of ['classic', 'v2']) {
    const path = await directory(t);
    let table = await createTable(path, sales, {
      checkpointPolicy: format, partitionBy: ['region'], rows: [{ id: 0n, region: 'West', amount: '1' }],
    });
    const [removed] = table.files();
    await utimes(join(path, removed.path), 0, 0);
    table = await table.append([{ id: 1n, region: 'North', amount: '1' }], {
      transaction: { appId: 'batch', version: 9_007_199_254_740_993n },
    });
    table = await table.delete({ where: { op: 'eq', column: 'id', value: 0n } });
    await table.checkpoint();
    const log = join(path, '_delta_log');
    for (const name of await readdir(log)) {
      if (/^\d{20}\.json$/.test(name)) {await rm(join(log, name));}
    }
    const recovered = await openTable(path);
    assert.equal(recovered.version, 2n);
    assert.equal(recovered.transactionVersion('batch'), 9_007_199_254_740_993n);
    assert.deepEqual(await recovered.read(), [{ id: 1n, region: 'North', amount: '1.0000000000' }]);
    assert.deepEqual(await recovered.vacuumDryRun(), []);
    await assert.rejects(recovered.atVersion(0), /cannot be reconstructed/);
  }
});

test('reads legacy preview byte-to-decimal widening without losing precision', async (t) => {
  const path = await directory(t);
  const original = await createTable(path, schema(field('value', 'byte')), { rows: [{ value: -128 }] });
  const next = field('value', 'decimal(4,1)');
  next.metadata['delta.typeChanges'] = [{ fromType: 'byte', toType: next.type, tableVersion: 1 }];
  const metadata = { ...original.metadata, schemaString: JSON.stringify(schema(next)) };
  const protocol = { minReaderVersion: 3, minWriterVersion: 7,
    readerFeatures: ['typeWidening-preview'], writerFeatures: ['typeWidening-preview'] };
  await writeFile(join(path, '_delta_log', '00000000000000000001.json'),
    [JSON.stringify({ protocol }), JSON.stringify({ metaData: metadata }), ''].join('\n'));
  assert.deepEqual(await (await openTable(path)).read(), [{ value: '-128.0' }]);
});

test('a vacuum preview on an older handle protects files added by the latest commit', async (t) => {
  const path = await directory(t);
  const first = await createTable(path, schema(field('id', 'long')), { rows: [{ id: 1n }] });
  const next = await first.overwrite([{ id: 2n }]);
  const [active] = next.files();
  const historical = new Date(0);
  await utimes(join(path, active.path), historical, historical);
  await mkdir(join(path, '_change_data'));
  for (const file of ['_delta_log/extra.parquet', '_change_data/old.parquet', 'deletion_vector_old.bin']) {
    await writeFile(join(path, file), '');
    await utimes(join(path, file), historical, historical);
  }
  const candidates = await first.vacuumDryRun({ retentionHours: 0, enforceRetention: false });
  assert.ok(!candidates.includes(active.path));
  assert.ok(candidates.includes('_change_data/old.parquet'));
  assert.ok(!candidates.includes('_delta_log/extra.parquet'));
  assert.ok(!candidates.includes('deletion_vector_old.bin'));
  assert.deepEqual(await next.read(), [{ id: 2n }]);
});

test('restore checks every data file before publishing its version', async (t) => {
  const path = await directory(t);
  const first = await createTable(path, schema(field('id', 'long')), {
    rows: [{ id: 1n }, { id: 2n }], maxRowsPerFile: 1,
  });
  const current = await first.overwrite([{ id: 3n }]);
  await rm(join(path, first.files()[1].path));
  await assert.rejects(current.restore(0), { code: 'ENOENT' });
  assert.equal((await current.latest()).version, current.version);
});
