import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { variantScalar } from 'parquet-typescript/internal';
import { parquetMetadata, parquetSchema } from './parquet-utils.mjs';
import { FileStorage } from '../dist/fs-storage.js';
import { dataFileRowCount, readDataBatches, readDataRows, readFlatColumns, readParquetRecords, writeDataRows } from '../dist/parquet.js';
import { bindReadValue } from '../dist/parquet-read-schema.js';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const variantTimestamp = (value) => variantScalar.variantScalar({
  type: 'timestamp', value: BigInt(new Date(value).getTime()) * 1_000n,
});

async function storageFor(t) {
  const root = await mkdtemp(join(tmpdir(), 'delta-parquet-boundary-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return new FileStorage(root);
}

async function save(storage, key, bytes) {
  assert.equal(await storage.create(key, bytes), true);
  return { path: key, size: bytes.length, partitionValues: {} };
}

test('decodes wide decimal byte arrays and projects columns absent from the file', async (t) => {
  const storage = await storageFor(t);
  const fields = [field('d19', 'decimal(18,0)', false), field('d20', 'decimal(20,0)', false),
    field('d22', 'decimal(22,0)', false), field('d38', 'decimal(38,0)', false)];
  const row = {
    d19: '999999999999999999',
    d20: '9999999999999999999',
    d22: '9999999999999999999999',
    d38: '99999999999999999999999999999999999999',
  };
  const file = await save(storage, 'decimal-widths.parquet', writeDataRows([row], fields, 'none').bytes);
  assert.equal(await dataFileRowCount(storage, file), 1n);
  const requested = [...fields, field('missing', 'string')];
  assert.deepEqual(await Array.fromAsync(readDataRows(storage, file, requested, [], 'none')), [{ ...row, missing: null }]);
  assert.deepEqual(await readParquetRecords(storage, file.path), [row]);

  const empty = await save(storage, 'empty.parquet', writeDataRows([], [field('id', 'integer', false)], 'none').bytes);
  assert.deepEqual(await readFlatColumns(storage, empty, [field('id', 'integer', false)]), []);
});

test('normalizes nested nulls when the physical schema exactly matches', () => {
  const record = { type: 'struct', fields: [field('value', 'integer')] };
  const bytes = writeDataRows([{ record: { value: null } }], [field('record', record)], 'none').bytes;
  const buffer = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
  const tree = parquetSchema(parquetMetadata(buffer));
  const read = bindReadValue(record, tree.children[0], 'none');
  assert.deepEqual(read({ value: undefined }), { value: null });
});

test('reads shared-memory Parquet bytes and obtains file size from storage metadata', async (t) => {
  const storage = await storageFor(t);
  const fields = [field('id', 'integer', false), field('amount', 'decimal(8,2)')];
  const rows = [{ id: 1, amount: '12.30' }];
  const bytes = writeDataRows(rows, fields, 'none').bytes;
  const shared = new Uint8Array(new SharedArrayBuffer(bytes.byteLength));
  shared.set(bytes);
  const memory = {
    async stat() { return { size: shared.byteLength }; },
    async read(_key, range) { return range ? shared.subarray(range.start, range.end) : shared; },
  };
  const file = { path: 'memory.parquet', partitionValues: {} };
  assert.equal(await dataFileRowCount(memory, file), 1n);
  assert.deepEqual(await Array.fromAsync(readDataRows(memory, file, fields, [], 'none')), rows);

  const local = await save(storage, 'decimal-scale.parquet', bytes);
  await assert.rejects(Array.fromAsync(readDataRows(storage, local, [field('amount', 'decimal(8,1)')], [], 'none')),
    /Invalid Parquet decimal scale/);
});

test('uses Parquet presence flags to scan nulls and honors physical row selection', async (t) => {
  const storage = await storageFor(t);
  const id = field('id', 'integer', false);
  const label = field('label', 'string');
  const fields = [id, label];
  const rows = [{ id: 1, label: null }, { id: 2, label: 'two' }, { id: 3, label: null }, { id: 4, label: 'four' }];
  const file = await save(storage, 'presence.parquet', writeDataRows(rows, fields, 'none').bytes);
  const positions = [];
  const nullOnly = {
    projection: new Set([id]),
    nullOnly: new Set([label]),
    nullColumn: 'label',
    bindColumns: () => () => true,
  };
  const selected = await Array.fromAsync(readDataBatches(storage, file, fields, [], 'none', undefined, {
    filter: nullOnly, onPhysicalRow: (position) => positions.push(position), limit: 1,
  }));
  assert.deepEqual(selected.flat(), [{ id: 1 }]);
  assert.deepEqual(positions, [0]);

  const physical = await Array.fromAsync(readDataRows(storage, file, fields, [], 'none', undefined, {
    physicalFilter: (position) => position % 2 === 1,
  }));
  assert.deepEqual(physical, [rows[1], rows[3]]);
  const projected = await Array.fromAsync(readDataRows(storage, file, [], [], 'none'));
  assert.deepEqual(projected, [{}, {}, {}, {}]);
});

test('uses ranged reads and cached local Parquet footers for larger files', async (t) => {
  const storage = await storageFor(t);
  const fields = [field('id', 'integer', false), field('payload', 'string')];
  const cachedRows = Array.from({ length: 3 }, (_, id) => ({ id, payload: `${id}:` + 'x'.repeat(70_000) }));
  const cachedBytes = writeDataRows(cachedRows, fields, 'none', undefined, { codec: 'UNCOMPRESSED' }).bytes;
  assert.ok(cachedBytes.length > 128 * 1024 && cachedBytes.length <= 512 * 1024);
  const cachedFile = await save(storage, 'cached.parquet', cachedBytes);
  const cachedCalls = [];
  const originalRead = storage.read.bind(storage);
  storage.read = async (key, range) => {
    cachedCalls.push(range);
    return originalRead(key, range);
  };
  assert.deepEqual(await Array.fromAsync(readDataRows(storage, cachedFile, fields, [], 'none')), cachedRows);
  assert.equal(cachedCalls.length, 1);

  const rows = Array.from({ length: 4 }, (_, id) => ({ id, payload: `${id}:` + 'x'.repeat(300_000) }));
  const bytes = writeDataRows(rows, fields, 'none', undefined, { codec: 'UNCOMPRESSED' }).bytes;
  assert.ok(bytes.length > 1024 * 1024);
  const file = await save(storage, 'large.parquet', bytes);
  const calls = [];
  const read = storage.read.bind(storage);
  storage.read = async (key, range) => {
    calls.push(range);
    return read(key, range);
  };
  assert.equal(await dataFileRowCount(storage, file), 4n);
  assert.equal(await dataFileRowCount(storage, file), 4n);
  assert.deepEqual(await readParquetRecords(storage, file.path), rows);
  assert.ok(calls.some((range) => range && range.start > 0));

  const broken = new FileStorage(storage.root);
  await broken.create('short.parquet', bytes);
  broken.read = async (key, range) => {
    const contents = await read(key, range);
    return contents.subarray(0, Math.max(0, contents.length - 1));
  };
  await assert.rejects(dataFileRowCount(broken, { ...file, path: 'short.parquet' }), /Incomplete Parquet read/);
});

test('round trips shredded Variant values and raw LZ4 pages', async (t) => {
  const storage = await storageFor(t);
  const variantField = field('payload', 'variant');
  const variantRows = [
    { payload: { kind: 'plain', score: 1 } },
    { payload: { kind: 'plain', score: 2 } },
    { payload: 'text' },
    { payload: 123 },
    { payload: null },
  ];
  for (const pageVersion of [1, 2]) {
    const bytes = writeDataRows(variantRows, [variantField], 'none', undefined, {
      variantShredding: true, codec: 'UNCOMPRESSED', pageVersion,
    }).bytes;
    const file = await save(storage, `variant-${pageVersion}.parquet`, bytes);
    assert.deepEqual(await Array.fromAsync(readDataRows(storage, file, [variantField], [], 'none')), variantRows);
  }

  const textField = field('text', 'string');
  const repeatedRows = Array.from({ length: 256 }, () => ({ text: 'repeated payload '.repeat(80) }));
  const compressed = writeDataRows(repeatedRows, [textField], 'none', undefined, { codec: 'LZ4_RAW' }).bytes;
  const compressedFile = await save(storage, 'lz4-raw.parquet', compressed);
  assert.deepEqual(await Array.fromAsync(readDataRows(storage, compressedFile, [textField], [], 'none')), repeatedRows);
});

test('collects Variant path bounds only for stable scalar types', () => {
  const rows = [
    { payload: {
      text: 'zebra', flag: true, counter: 2n,
      small: -100, medium: -1_000, large: -40_000, ratio: -2.5,
      when: variantTimestamp('2024-01-02T00:00:00Z'),
      inconsistent: 1, items: [1, 2], nested: { label: 'z' },
      'not-valid': 'ignored', mixed: 'string', empty: null,
    } },
    { payload: {
      text: 'apple', flag: false, counter: 1n,
      small: 100, medium: 1_000, large: 40_000, ratio: 1.25,
      when: variantTimestamp('2020-01-02T00:00:00Z'),
      inconsistent: 200, items: [], nested: { label: 'a' },
      'not-valid': 'ignored', mixed: false, empty: null,
    } },
  ];
  const encoded = writeDataRows(rows, [field('payload', 'variant')], 'none', undefined, { variantShredding: true });
  const stats = encoded.bounds.get('payload');
  assert.equal(stats.nullCount, 0);
  assert.equal(typeof stats.minimum, 'string');
  assert.equal(typeof stats.maximum, 'string');

  const scalars = writeDataRows([{ payload: 'one' }, { payload: 'two' }],
    [field('payload', 'variant')], 'none', undefined, { variantShredding: true });
  assert.deepEqual(scalars.bounds.get('payload'), { nullCount: 0 });
});

test('rejects mismatched physical collections, Variant schemas, and decimal precision', async (t) => {
  const storage = await storageFor(t);
  const storedFields = [
    field('text', 'string'),
    field('amount', 'decimal(8,0)'),
    field('record', { type: 'struct', fields: [field('known', 'integer')] }),
  ];
  const rows = [{ text: 'value', amount: '12345', record: { known: 1 } }];
  const bytes = writeDataRows(rows, storedFields, 'none').bytes;
  const file = await save(storage, 'mismatched.parquet', bytes);
  await assert.rejects(Array.fromAsync(readDataRows(storage, file, [
    field('text', { type: 'array', elementType: 'integer', containsNull: true }),
  ], [], 'none')), /Invalid Parquet array value/);
  await assert.rejects(Array.fromAsync(readDataRows(storage, file, [
    field('text', { type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: true }),
  ], [], 'none')), /Invalid Parquet map schema/);
  await assert.rejects(Array.fromAsync(readDataRows(storage, file, [field('text', 'variant')], [], 'none')),
    /Unsupported Parquet Variant physical schema/);
  await assert.rejects(Array.fromAsync(readDataRows(storage, file, [field('amount', 'decimal(3,0)')], [], 'none')),
    /Delta decimal exceeds its precision/);
  const invalidDecimal = await save(storage, 'invalid-decimal.parquet',
    writeDataRows([{ amount: 1.5 }], [field('amount', 'double')], 'none').bytes);
  await assert.rejects(Array.fromAsync(readDataRows(storage, invalidDecimal, [field('amount', 'decimal(8,2)')], [], 'none')),
    /Invalid physical Parquet decimal value/);
  assert.deepEqual(await Array.fromAsync(readDataRows(storage, file, [
    field('missing', 'string'), field('record', { type: 'struct', fields: [field('absent', 'integer')] }), field('void', 'void'),
  ], [], 'none')), [{ missing: null, record: { absent: null }, void: null }]);
});
