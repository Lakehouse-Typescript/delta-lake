import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parquetThrift, parquetThriftFields } from 'parquet-typescript/internal';
import { dataFileRowCount, parquetFile, readParquetRecords, unscaled } from '../dist/parquet-file.js';
import { dataFooter as parquetEngineFooter, metadataForRead, parquetFileForRead, projectedFooter, readGroupColumnChunks } from '../dist/parquet-engine.js';
import { maxParquetPageBytes, maxParquetPageValues } from '../dist/parquet-limits.js';
import { writeDataRows } from '../dist/parquet.js';
import { parquetMetadata, parquetWriteBuffer, rewriteParquetMetadata } from './parquet-utils.mjs';

const field = { name: 'id', type: 'integer', nullable: false, metadata: {} };
const parquet = writeDataRows([{ id: 1 }], [field], 'none').bytes;

function memoryStorage(bytes, { size = bytes.length, short = false } = {}) {
  const reads = [];
  return {
    reads,
    stat: async () => ({ size }),
    async read(_key, range) {
      reads.push(range);
      if (!range) {return short ? bytes.subarray(0, -1) : bytes;}
      return short ? bytes.subarray(range.start, range.end - 1) : bytes.subarray(range.start, range.end);
    },
  };
}

test('reads Parquet files with cached whole, tail, external, and fallback paths', async () => {
  const smallStorage = memoryStorage(parquet);
  const small = await parquetFile(smallStorage, 'small.parquet');
  assert.equal(small.byteLength, parquet.length);
  assert.deepEqual(new Uint8Array(await small.slice(0, 4)), parquet.subarray(0, 4));
  assert.deepEqual(new Uint8Array(await small.slice(4, 8)), parquet.subarray(4, 8));
  assert.equal(smallStorage.reads.length, 1);

  const largeBytes = new Uint8Array(600 * 1024);
  largeBytes.forEach((_, index) => { largeBytes[index] = index % 251; });
  const largeStorage = memoryStorage(largeBytes);
  const large = await parquetFile(largeStorage, 'large.parquet', largeBytes.length);
  assert.deepEqual(new Uint8Array(await large.slice(0, 8)), largeBytes.subarray(0, 8));
  assert.deepEqual(new Uint8Array(await large.slice(largeBytes.length - 1_000, largeBytes.length)),
    largeBytes.subarray(largeBytes.length - 1_000));
  assert.deepEqual(new Uint8Array(await large.slice(largeBytes.length - 500, largeBytes.length - 400)),
    largeBytes.subarray(largeBytes.length - 500, largeBytes.length - 400));
  assert.equal(largeStorage.reads.length, 2);

  const largeShort = await parquetFile(memoryStorage(largeBytes, { short: true }), 'large-short.parquet', largeBytes.length);
  await assert.rejects(largeShort.slice(0, 8), { deltaCode: 'IO_FAILURE' });

  const shared = new Uint8Array(new SharedArrayBuffer(4));
  shared.set([1, 2, 3, 4]);
  const sharedFile = await parquetFile({ read: async () => shared }, 'shared.parquet');
  assert.deepEqual(new Uint8Array(await sharedFile.slice(0, 4)), shared);

  const fallback = await parquetFile(memoryStorage(parquet), 'unknown-size.parquet', Number.MAX_SAFE_INTEGER + 1);
  assert.equal(fallback.byteLength, parquet.length);
  assert.deepEqual(new Uint8Array(await fallback.slice(0, 4)), parquet.subarray(0, 4));
  await assert.rejects(parquetFile(memoryStorage(parquet, { short: true }), 'bad-size.parquet', parquet.length).then((file) => file.slice(0, 1)),
    { deltaCode: 'IO_FAILURE' });
  await assert.rejects(parquetFile(memoryStorage(parquet, { short: true }), 'short.parquet', parquet.length).then((file) => file.slice(0, 1)),
    { deltaCode: 'IO_FAILURE' });
});

test('decodes Parquet decimal integers across physical widths', () => {
  assert.equal(unscaled(Uint8Array.of(0xff)), -1n);
  assert.equal(unscaled(Uint8Array.of(0x01, 0x02)), 258n);
  const eight = new Uint8Array(8);
  new DataView(eight.buffer).setBigInt64(0, -2n);
  assert.equal(unscaled(eight), -2n);
  const nine = new Uint8Array(9);
  nine[0] = 1;
  new DataView(nine.buffer).setBigUint64(1, 5n);
  assert.equal(unscaled(nine), (1n << 64n) + 5n);
  const ten = new Uint8Array(10);
  ten[0] = 1;
  new DataView(ten.buffer).setBigUint64(2, 7n);
  assert.equal(unscaled(ten), (1n << 72n) + 7n);
  const sixteen = new Uint8Array(16);
  new DataView(sixteen.buffer).setBigInt64(0, -1n);
  new DataView(sixteen.buffer).setBigUint64(8, 9n);
  assert.equal(unscaled(sixteen), -((1n << 64n) - 9n));
  assert.equal(unscaled(7), 7n);
  assert.equal(unscaled(7n), 7n);
  assert.throws(() => unscaled('bad'), { deltaCode: 'CORRUPT_DATA' });
});

test('projects Parquet metadata and checks async reads for aborts and truncation', async () => {
  const metadata = { schema: [
    { name: 'decimal', converted_type: 'DECIMAL', logical_type: { type: 'DECIMAL' } },
    { name: 'map', logical_type: { type: 'MAP' } },
    { name: 'variant', logical_type: { type: 'VARIANT' } },
    { name: 'list', logical_type: { type: 'LIST' } },
    { name: 'plain', type: 'INT32' },
  ] };
  const projected = metadataForRead(metadata);
  assert.equal(projected.schema[0].converted_type, undefined);
  assert.equal(projected.schema[0].logical_type, undefined);
  assert.equal(projected.schema[1].logical_type, undefined);
  assert.equal(projected.schema[2].logical_type, undefined);
  assert.equal(projected.schema[3].converted_type, 'LIST');
  assert.equal(projected.schema[4], metadata.schema[4]);

  const footer = { metadata: parquetMetadata(parquet), tree: {} };
  assert.equal(projectedFooter(footer), projectedFooter(footer));
  assert.equal(footer.projected.tree.children.length, 1);
  const alreadyProjected = { metadata, tree: {}, projected: { metadata: {}, tree: {} } };
  assert.equal(projectedFooter(alreadyProjected), alreadyProjected.projected);

  const controller = new AbortController();
  const reader = parquetFileForRead({ byteLength: 4, slice: async () => Uint8Array.of(1, 2, 3) });
  await assert.rejects(reader.read(0, 4), /Incomplete Parquet read/);
  controller.abort();
  const cancelled = parquetFileForRead({ byteLength: 4, slice: async () => Uint8Array.of(1, 2, 3, 4) });
  await assert.rejects(cancelled.read(0, 4, controller.signal), { name: 'AbortError' });
});

test('reads column chunks from later row groups and validates group offsets', async () => {
  const file = await parquetFile(memoryStorage(parquet), 'grouped.parquet', parquet.length);
  const metadata = parquetMetadata(parquet);
  const group = metadata.row_groups[0];
  const initial = await readGroupColumnChunks(file, metadata, 0, ['id']);
  assert.equal(initial.get('id')[0].rowStart, 0);
  const signaled = await readGroupColumnChunks(file, metadata, 0, ['id'], new AbortController().signal);
  assert.equal(signaled.get('id')[0].rowEnd, 1);
  const repeated = { ...metadata, row_groups: [group, group] };
  const shifted = await readGroupColumnChunks(file, repeated, 1, ['id']);
  assert.equal(shifted.get('id')[0].rowStart, 1);
  assert.equal(shifted.get('id')[0].rowEnd, 2);
  const skipped = {
    get columns() {throw new Error('projected a skipped group');},
    get num_rows() {throw new Error('recounted a skipped group');},
  };
  const projected = await readGroupColumnChunks(file, { ...metadata, row_groups: [skipped, group] }, 1, ['id'], undefined, 42);
  assert.equal(projected.get('id')[0].rowStart, 42);
  assert.equal(projected.get('id')[0].rowEnd, 43);
  await assert.rejects(readGroupColumnChunks(file, metadata, 1, ['id']), /Missing Parquet row group/);

  const overflowing = { ...metadata, row_groups: [{ ...group, num_rows: BigInt(Number.MAX_SAFE_INTEGER) + 1n }, group] };
  await assert.rejects(readGroupColumnChunks(file, overflowing, 1, ['id']), /row group offset exceeds/);

  const missingPriorCount = { ...metadata, row_groups: [{ ...group, num_rows: undefined }, group] };
  const defaulted = await readGroupColumnChunks(file, missingPriorCount, 1, ['id']);
  assert.equal(defaulted.get('id')[0].rowStart, 0);
});

test('enforces stored, decoded, and value Parquet page limits through the Delta reader', async () => {
  const limits = [
    ['stored bytes', (header) => {
      header[parquetThriftFields.PageHeaderField.compressedPageSize] = maxParquetPageBytes + 1;
    }, /Parquet stored page size limit exceeded/],
    ['decoded bytes', (header) => {
      header[parquetThriftFields.PageHeaderField.uncompressedPageSize] = maxParquetPageBytes + 1;
    }, /Parquet decoded page size limit exceeded/],
    ['value count', (header) => {
      const page = header[parquetThriftFields.PageHeaderField.dataPageHeaderV2]
        ?? header[parquetThriftFields.PageHeaderField.dataPageHeader];
      page[parquetThriftFields.DataPageHeaderField.numValues] = maxParquetPageValues + 1;
    }, /Parquet page value count limit exceeded/],
  ];

  for (const [name, editHeader, error] of limits) {
    const metadata = parquetMetadata(parquet);
    const column = metadata.row_groups[0].columns[0];
    const dataOffset = Number(column.meta_data.data_page_offset);
    const reader = { view: new DataView(parquet.buffer, parquet.byteOffset, parquet.byteLength), offset: dataOffset };
    const header = parquetThrift.readCompactStruct(reader);
    editHeader(header);
    const encodedHeader = parquetThrift.compactStruct(header);
    const headerEnd = reader.offset;
    const headerLength = headerEnd - dataOffset;
    const sizeDelta = encodedHeader.length - headerLength;
    const bytes = new Uint8Array(parquet.length + sizeDelta);
    bytes.set(parquet.subarray(0, dataOffset));
    bytes.set(encodedHeader, dataOffset);
    bytes.set(parquet.subarray(headerEnd), dataOffset + encodedHeader.length);

    const group = metadata.row_groups[0];
    const patchedMetadata = { ...metadata, row_groups: [{
      ...group,
      columns: [{ ...column, meta_data: {
        ...column.meta_data, total_compressed_size: column.meta_data.total_compressed_size + BigInt(sizeDelta),
      } }],
    }] };
    const file = { byteLength: bytes.length, async slice(start, end) { return bytes.slice(start, end); } };
    await assert.rejects(readGroupColumnChunks(file, patchedMetadata, 0, ['id']), error, name);
  }
});

test('handles incomplete schema metadata before reading a Parquet row group', async () => {
  const file = { byteLength: 0, slice: async () => new ArrayBuffer(0) };
  const invalidSchemas = [
    [],
    [{ name: 'root' }],
    [{ name: 'root', num_children: 1 }],
    [{ name: 'root', num_children: 1 }, { name: 'nested', num_children: 1 }],
    [{ name: 'root', num_children: 0 }, { name: 'unused' }],
  ];
  for (const schema of invalidSchemas) {
    await assert.rejects(readGroupColumnChunks(file, { schema, row_groups: [] }, 0, ['id']), /Missing Parquet row group/);
  }
});

test('rejects truncated footers and Parquet metadata row-count mismatches', async () => {
  await assert.rejects(parquetEngineFooter({ byteLength: 12, slice: async () => new ArrayBuffer(1) }), /Incomplete Parquet footer read/);
  const mismatch = rewriteParquetMetadata(parquet, (metadata) => {
    metadata.num_rows = 2n;
    metadata.row_groups[0].num_rows = 2n;
    metadata.row_groups[0].columns[0].meta_data.num_values = 2n;
  });
  await assert.rejects(readParquetRecords({ read: async () => mismatch }, 'mismatch.parquet'), /Unexpected Parquet column row coverage/);
});

test('rejects invalid Parquet row counts before returning decoded rows', async () => {
  assert.equal(await dataFileRowCount(memoryStorage(parquet), { path: 'valid.parquet', size: parquet.length }), 1n);
  const negative = rewriteParquetMetadata(parquet, (metadata) => { metadata.num_rows = -1n; });
  const storage = { read: async () => negative };
  await assert.rejects(dataFileRowCount(storage, { path: 'negative.parquet' }),
    { deltaCode: 'CORRUPT_DATA' });
  const excessive = rewriteParquetMetadata(parquet, (metadata) => { metadata.num_rows = BigInt(Number.MAX_SAFE_INTEGER) + 1n; });
  await assert.rejects(readParquetRecords({ read: async () => excessive }, 'excessive.parquet'),
    { deltaCode: 'CORRUPT_DATA' });
  await assert.rejects(readParquetRecords({ read: async () => Uint8Array.of(1, 2, 3, 4) }, 'bad-footer.parquet'));
});

test('normalizes legacy millisecond and nanosecond timestamp encodings', async () => {
  const schema = [
    { name: 'schema', num_children: 4 },
    { name: 'millis', type: 'INT64', repetition_type: 'REQUIRED', logical_type: { type: 'TIMESTAMP', unit: 'MILLIS', isAdjustedToUTC: true } },
    { name: 'nanos', type: 'INT64', repetition_type: 'REQUIRED', logical_type: { type: 'TIMESTAMP', unit: 'NANOS', isAdjustedToUTC: true } },
    { name: 'legacyMillis', type: 'INT64', repetition_type: 'REQUIRED', converted_type: 'TIMESTAMP_MILLIS' },
    { name: 'legacyMicros', type: 'INT64', repetition_type: 'REQUIRED', converted_type: 'TIMESTAMP_MICROS' },
  ];
  const bytes = parquetWriteBuffer({ schema, columnData: [
    { name: 'millis', data: [123n] }, { name: 'nanos', data: [-1001n] },
    { name: 'legacyMillis', data: [5n] }, { name: 'legacyMicros', data: [7n] },
  ] });
  const [row] = await readParquetRecords({ read: async () => bytes }, 'legacy-timestamps.parquet');
  assert.equal(row.millis, 123_000n);
  assert.equal(row.nanos, -2n);
  assert.equal(row.legacyMillis, 5_000n);
  assert.equal(row.legacyMicros, 7n);
});

test('a storage reader can lower the whole-file threshold for projected scans', async () => {
  for (const limit of [0, parquet.length - 1, parquet.length, parquet.length + 1]) {
    const storage = { ...memoryStorage(parquet), maxWholeFileReadBytes: limit };
    const file = await parquetFile(storage, 'inventory.parquet');
    assert.deepEqual(new Uint8Array(await file.slice(0, 4)), parquet.subarray(0, 4));
    assert.deepEqual(new Uint8Array(await file.slice(parquet.length - 4)), parquet.subarray(-4));
    assert.deepEqual(storage.reads, limit >= parquet.length
      ? [undefined]
      : [{ start: 0, end: 4 }, { start: parquet.length - 4, end: parquet.length }]);
  }
  const large = { ...memoryStorage(new Uint8Array(512 * 1024 + 1)), maxWholeFileReadBytes: Number.MAX_SAFE_INTEGER };
  await (await parquetFile(large, 'orders.parquet')).slice(0, 4);
  assert.deepEqual(large.reads, [{ start: 0, end: 4 }]);
  for (const limit of [-1, 1.5, Infinity, NaN, Number.MAX_SAFE_INTEGER + 1]) {
    const storage = { ...memoryStorage(parquet), maxWholeFileReadBytes: limit };
    await assert.rejects(parquetFile(storage, 'orders.parquet'), { deltaCode: 'INVALID_ARGUMENT' });
    assert.deepEqual(storage.reads, []);
  }
});
