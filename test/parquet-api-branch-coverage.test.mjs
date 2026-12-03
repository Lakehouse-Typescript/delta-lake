import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parquetWriteBuffer, rewriteParquetMetadata } from './parquet-utils.mjs';
import { FileStorage } from '../dist/fs-storage.js';
import { prepareDeletionVector } from '../dist/deletion-vector-write.js';
import { dataFileRowCount, prepareDataWriter, readDataBatches, readDataRows, readFlatColumns, readParquetRecords, writeDataRows } from '../dist/parquet.js';
import { writeCheckpointParquet } from '../dist/parquet-sparse-write.js';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });

async function storageFor(t) {
  const root = await mkdtemp(join(tmpdir(), 'delta-parquet-api-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return new FileStorage(root);
}

async function save(storage, key, bytes) {
  assert.equal(await storage.create(key, bytes), true);
  return { path: key, size: bytes.length, partitionValues: {} };
}

test('reads flat files through column, row, partition, filter, limit, and deletion paths', async (t) => {
  const storage = await storageFor(t);
  const fields = [field('id', 'integer', false), field('label', 'string')];
  const rows = [{ id: 1, label: 'a' }, { id: 2, label: null }, { id: 3, label: 'c' }];
  const file = await save(storage, 'flat.parquet', writeDataRows(rows, fields, 'none').bytes);

  assert.equal(await dataFileRowCount(storage, file), 3n);
  assert.deepEqual(await readParquetRecords(storage, file.path), rows);
  const groups = await readFlatColumns(storage, file, fields);
  assert.deepEqual(groups[0].map((column) => Array.from(column)), [[1, 2, 3], ['a', null, 'c']]);
  assert.equal(await readFlatColumns(storage, file, [field('nested', { type: 'struct', fields: [field('x', 'integer')] })]), undefined);

  const filter = {
    projection: new Set(fields), nullOnly: new Set(),
    bindColumns(readers) {
      const id = readers(fields[0]);
      return (index) => id(index) > 1;
    },
  };
  const filtered = await Array.fromAsync(readDataBatches(storage, file, fields, [], 'none', undefined, { filter }));
  assert.deepEqual(filtered.flat(), rows.slice(1));
  const limited = await Array.fromAsync(readDataRows(storage, file, fields, [], 'none', undefined, { limit: 1 }));
  assert.deepEqual(limited, rows.slice(0, 1));

  const partitionedFile = { ...file, partitionValues: { region: 'west' } };
  const partitioned = await Array.fromAsync(readDataRows(storage, partitionedFile,
    [fields[0], field('region', 'string', false)], ['region'], 'none'));
  assert.deepEqual(partitioned, [{ id: 1, region: 'west' }, { id: 2, region: 'west' }, { id: 3, region: 'west' }]);
  await assert.rejects(Array.fromAsync(readDataRows(storage, file,
    [field('region', 'string', false)], ['region'], 'none')), /Missing Delta partition value/);

  const vector = prepareDeletionVector([1]);
  const seen = [];
  const unmasked = await Array.fromAsync(readDataBatches(storage, { ...file, deletionVector: vector.descriptor }, fields, [], 'none', undefined, {
    onPhysicalRow: (position) => seen.push(['row', position]),
    onMaskedRow: (position) => seen.push(['masked', position]),
  }));
  assert.deepEqual(unmasked.flat(), [rows[0], rows[2]]);
  assert.deepEqual(seen, [['row', 0], ['masked', 1], ['row', 2]]);
});

test('reads nested struct and list columns with null parents and null elements', async (t) => {
  const storage = await storageFor(t);
  const fields = [
    field('record', { type: 'struct', fields: [field('count', 'integer', false), field('label', 'string')] }),
    field('items', { type: 'array', elementType: 'integer', containsNull: true }),
    field('required', { type: 'struct', fields: [field('value', 'integer', false)] }, false),
    field('requiredItems', { type: 'array', elementType: 'string', containsNull: false }, false),
  ];
  const rows = [
    { record: null, items: null, required: { value: 1 }, requiredItems: ['one', 'two'] },
    { record: { count: 2, label: null }, items: [], required: { value: 2 }, requiredItems: [] },
    { record: { count: 3, label: 'three' }, items: [null, 4], required: { value: 3 }, requiredItems: ['three'] },
  ];
  const file = await save(storage, 'nested.parquet', writeDataRows(rows, fields, 'none').bytes);
  assert.deepEqual((await Array.fromAsync(readDataRows(storage, file, fields, [], 'none'))), rows);
});

test('writes physical Parquet shapes for primitive and nested Delta values', () => {
  const fields = [
    field('byte', 'byte', false), field('short', 'short', false), field('id', 'integer', false),
    field('long', 'long', false), field('flag', 'boolean', false), field('float', 'float', false),
    field('double', 'double', false), field('text', 'string', false), field('binary', 'binary', false),
    field('date', 'date', false), field('ts', 'timestamp', false), field('local', 'timestamp_ntz', false),
    field('decimal', 'decimal(8,2)', false), field('variant', 'variant'), field('void', 'void'),
    field('struct', { type: 'struct', fields: [field('value', 'integer', false), field('ignored', 'void')] }),
    field('array', { type: 'array', elementType: 'integer', containsNull: true }),
    field('map', { type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: true }),
  ];
  const rows = [{
    byte: 1, short: 2, id: 3, long: 4n, flag: true, float: 1.5, double: 2.5, text: 'ok',
    binary: Uint8Array.of(1, 2), date: '2024-01-02', ts: 1_700_000_000_000_000n,
    local: 1_700_000_000_000_000n, decimal: '12.34', variant: { ok: true }, void: null,
    struct: { value: 9 }, array: [1, null], map: new Map([['one', 1], ['missing', null]]),
  }];
  const current = writeDataRows(rows, fields, 'none');
  const v1 = writeDataRows(rows, fields, 'none', undefined, { pageVersion: 1, codec: 'UNCOMPRESSED' });
  assert.ok(current.bytes.length > 0);
  assert.ok(v1.bytes.length > 0);
  assert.throws(() => writeDataRows([{ id: 1 }], [field('only', 'void')], 'none'), /no stored columns/);
  assert.throws(() => writeDataRows([{ id: 1 }], [field('bad', { type: 'struct', fields: [] })], 'none'), /empty Parquet struct/);
  assert.throws(() => writeDataRows([{ id: 1 }], [field('bad', { type: 'array', elementType: 'void', containsNull: true })], 'none'), /array of void/);
  assert.throws(() => writeDataRows([{ id: 1 }], [field('bad', { type: 'map', keyType: 'void', valueType: 'integer', valueContainsNull: false })], 'none'), /map of void/);
});

test('writes sparse checkpoint rows through direct, generic, and legacy paths', async () => {
  const fields = [field('add', { type: 'struct', fields: [
    field('path', 'string'), field('size', 'long'), field('dataChange', 'boolean'),
    field('details', { type: 'struct', fields: [field('note', 'string')] }),
  ] })];
  const { schema } = prepareDataWriter(fields, 'none');
  const columns = [{ name: 'add', data: [
    null,
    { path: 'z', size: 2n, dataChange: true, details: { note: 'hello' } },
    { path: null, size: null, dataChange: false, details: null },
  ] }];
  const storage = { read: async () => writeCheckpointParquet(schema, columns) };
  assert.deepEqual(await readParquetRecords(storage, 'checkpoint.parquet'), [
    { add: null },
    { add: { path: 'z', size: 2n, dataChange: true, details: { note: 'hello' } } },
    { add: { path: null, size: null, dataChange: false, details: null } },
  ]);

  for (const options of [{ codec: 'UNCOMPRESSED' }, { pageVersion: 1 }]) {
    const bytes = writeCheckpointParquet(schema, columns, options);
    assert.equal((await readParquetRecords({ read: async () => bytes }, 'checkpoint.parquet')).length, 3);
  }
  const empty = writeCheckpointParquet(schema, [{ name: 'add', data: [null, null] }]);
  assert.deepEqual(await readParquetRecords({ read: async () => empty }, 'checkpoint.parquet'), [{ add: null }, { add: null }]);

  const allNull = writeCheckpointParquet(schema, [{ name: 'add', data: [
    { path: null, size: null, dataChange: null, details: null },
  ] }]);
  assert.deepEqual(await readParquetRecords({ read: async () => allNull }, 'checkpoint.parquet'), [{
    add: { path: null, size: null, dataChange: null, details: null },
  }]);

  const arrayFields = [field('add', { type: 'struct', fields: [
    field('items', { type: 'array', elementType: 'string', containsNull: true }),
  ] })];
  const arraySchema = prepareDataWriter(arrayFields, 'none').schema;
  const emptyArrays = writeCheckpointParquet(arraySchema, [{ name: 'add', data: [{ items: [] }, { items: [] }] }]);
  assert.deepEqual(await readParquetRecords({ read: async () => emptyArrays }, 'checkpoint.parquet'), [
    { add: { items: [] } }, { add: { items: [] } },
  ]);
  const sparseArrays = writeCheckpointParquet(arraySchema, [{ name: 'add', data: [{}, { items: ['one'] }] }]);
  assert.ok(sparseArrays.byteLength > 0);

  const nestedArraySchema = prepareDataWriter([field('add', { type: 'struct', fields: [
    field('details', { type: 'struct', fields: [field('items', { type: 'array', elementType: 'integer' })] }),
  ] })], 'none').schema;
  assert.throws(() => writeCheckpointParquet(nestedArraySchema, [{ name: 'add', data: [{ details: 7 }] }]),
    /Expected object for Parquet struct/);

  const requiredArraySchema = prepareDataWriter([field('add', { type: 'struct', fields: [
    field('items', { type: 'array', elementType: 'integer' }, false),
  ] })], 'none').schema;
  const requiredArray = writeCheckpointParquet(requiredArraySchema, [{ name: 'add', data: [{ items: [] }] }]);
  assert.ok(requiredArray.byteLength > 0);

  const manySparseRows = writeCheckpointParquet(schema, [{ name: 'add', data: Array(1_001).fill(null) }]);
  assert.ok(manySparseRows.byteLength > 0);

  const integerSchema = prepareDataWriter([field('add', { type: 'struct', fields: [field('size', 'integer')] })], 'none').schema;
  const integer = writeCheckpointParquet(integerSchema, [{ name: 'add', data: [{ size: 5 }] }]);
  assert.deepEqual(await readParquetRecords({ read: async () => integer }, 'checkpoint.parquet'), [{ add: { size: 5 } }]);

  const pathSchema = prepareDataWriter([field('add', { type: 'struct', fields: [field('path', 'string')] })], 'none').schema;
  for (const value of ['x'.repeat(1_100), 'y'.repeat(700_000)]) {
    const encoded = writeCheckpointParquet(pathSchema, [{ name: 'add', data: [{ path: value }] }]);
    const decoded = await readParquetRecords({ read: async () => encoded }, 'checkpoint.parquet');
    assert.equal(decoded[0].add.path, value);
  }
});

test('reads multi-page integer ranges and nested dictionaries from Parquet', async () => {
  const count = 10_000;
  const schema = [
    { name: 'schema', num_children: 1 },
    { name: 'id', type: 'INT64', repetition_type: 'REQUIRED' },
  ];
  const values = BigInt64Array.from({ length: count }, (_, index) => BigInt(index) * 123_456_789n + 987_654_321n);
  const bytes = new Uint8Array(parquetWriteBuffer({ schema, columnData: [{ name: 'id', data: values }],
    codec: 'UNCOMPRESSED', rowGroupSize: count, pageSize: 1_000 }));
  const storage = { read: async (_key, range) => range ? bytes.subarray(range.start, range.end) : bytes };
  const [group] = await readFlatColumns(storage, { path: 'multi-page.parquet', size: bytes.length }, [field('id', 'long', false)]);
  assert.ok(group[0] instanceof BigInt64Array);
  assert.equal(group[0].length, count);
  assert.equal(group[0][9_999], values[9_999]);

  const stringSchema = [
    { name: 'schema', num_children: 1 },
    { name: 'label', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED', converted_type: 'UTF8', logical_type: { type: 'STRING' } },
  ];
  const strings = Array.from({ length: 500 }, (_, index) => `row-${String(index).padStart(5, '0')}`);
  const stringBytes = new Uint8Array(parquetWriteBuffer({ schema: stringSchema,
    columnData: [{ name: 'label', data: strings }], codec: 'UNCOMPRESSED', rowGroupSize: strings.length, pageSize: 100 }));
  const stringStorage = { read: async (_key, range) => range
    ? stringBytes.subarray(range.start, range.end) : stringBytes };
  const [stringGroup] = await readFlatColumns(stringStorage,
    { path: 'multi-page-strings.parquet', size: stringBytes.length }, [field('label', 'string', false)]);
  assert.deepEqual(stringGroup[0], strings);

  const nestedSchema = [
    { name: 'schema', num_children: 1 },
    { name: 'items', repetition_type: 'OPTIONAL', converted_type: 'LIST', logical_type: { type: 'LIST' }, num_children: 1 },
    { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
    { name: 'element', type: 'BYTE_ARRAY', repetition_type: 'OPTIONAL', converted_type: 'UTF8', logical_type: { type: 'STRING' } },
  ];
  const nestedBytes = new Uint8Array(parquetWriteBuffer({ schema: nestedSchema, codec: 'UNCOMPRESSED', columnData: [
    { name: 'items', data: [['same', 'same', null], ['same', 'other'], []], encoding: 'RLE_DICTIONARY' },
  ] }));
  const nestedStorage = { read: async (_key, range) => range
    ? nestedBytes.subarray(range.start, range.end) : nestedBytes };
  const rows = await Array.fromAsync(readDataRows(nestedStorage, { path: 'nested-dictionary.parquet', size: nestedBytes.length, partitionValues: {} }, [
    field('items', { type: 'array', elementType: 'string', containsNull: true }),
  ], [], 'none'));
  assert.deepEqual(rows, [{ items: ['same', 'same', null] }, { items: ['same', 'other'] }, { items: [] }]);
});

test('reads LZ4 pages written by parquet-typescript', async () => {
  const schema = [{ name: 'schema', num_children: 1 }, { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' }];
  const values = Int32Array.from({ length: 128 }, (_, index) => index * 3);
  const bytes = parquetWriteBuffer({ schema, columnData: [{ name: 'id', data: values }], codec: 'LZ4' });
  const storage = { read: async (_key, range) => range ? bytes.subarray(range.start, range.end) : bytes };
  assert.deepEqual(await readParquetRecords(storage, 'hadoop-lz4.parquet'), Array.from(values, (id) => ({ id })));
});

test('reconstructs logical-only lists and reads oversized local footers', async (t) => {
  const fields = [field('items', { type: 'array', elementType: 'integer', containsNull: true })];
  const sourceRows = [{ items: [1, null] }, { items: [] }, { items: null }];
  const original = writeDataRows(sourceRows, fields, 'none').bytes;
  const listBytes = rewriteParquetMetadata(original, (metadata) => {
    metadata.schema.find(({ name }) => name === 'items').converted_type = undefined;
  });
  const memory = { read: async (_key, range) => range ? listBytes.subarray(range.start, range.end) : listBytes };
  assert.deepEqual(await Array.fromAsync(readDataRows(memory, { path: 'logical-list.parquet', size: listBytes.length, partitionValues: {} }, fields, [], 'none')),
    sourceRows);

  const local = await storageFor(t);
  const footerSchema = [{ name: 'schema', num_children: 1 }, { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' }];
  const footerBytes = new Uint8Array(parquetWriteBuffer({
    schema: footerSchema,
    columnData: [{ name: 'id', data: Int32Array.of(42) }],
    codec: 'UNCOMPRESSED',
    kvMetadata: [{ key: 'large-value', value: 'f'.repeat(70_000) }],
  }));
  const file = await save(local, 'large-footer.parquet', footerBytes);
  assert.equal(await dataFileRowCount(local, file), 1n);
});
