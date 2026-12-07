import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parquetMetadata, rewriteParquetMetadata } from './parquet-utils.mjs';
import { copyRowGroups } from '../dist/parquet-row-group-copy.js';
import { writeDataRows } from '../dist/parquet.js';

const fields = [
  { name: 'id', type: 'integer', nullable: false, metadata: {} },
  { name: 'label', type: 'string', nullable: true, metadata: {} },
];
const data = writeDataRows([{ id: 4, label: 'four' }], fields, 'none', undefined,
  { codec: 'UNCOMPRESSED', pageVersion: 1 }).bytes;

function rewrite(bytes, edit) {
  return rewriteParquetMetadata(bytes, edit);
}

function input(bytes = data, path = 'part.parquet', size = bytes.length) {
  return { files: [{ path, size }], storage: { async read() { return bytes; } } };
}

async function copy(bytes = data, files, options = {}, schema = fields) {
  const inputFile = input(bytes);
  return copyRowGroups(inputFile.storage, files ?? inputFile.files, schema, 10, options);
}

test('copies a compatible group and declines files outside the input bounds', async () => {
  const result = await copy();
  assert.equal(result.rowCount, 1);
  assert.equal(result.encoded.bytes.subarray(0, 4).toString(), '80,65,82,49');
  assert.equal(await copy(new Uint8Array(11)), undefined);
  assert.equal(await copy(data, [{ path: 'part.parquet', size: Number.MAX_SAFE_INTEGER + 1 }]), undefined);
  assert.equal(await copy(data, [{ path: 'part.parquet', size: 9 * 1024 * 1024 }]), undefined);
  assert.equal(await copy(data, [{ path: 'file:///tmp/part.parquet', size: data.length }]), undefined);
  assert.equal(await copy(data, []), undefined);
});

test('rejects mismatched bytes, magic, schema, and row-group layouts', async () => {
  const smaller = input(data.subarray(0, -1));
  assert.equal(await copyRowGroups(smaller.storage, [{ path: 'part.parquet', size: data.length }], fields, 10), undefined);
  const badMagic = Uint8Array.from(data);
  badMagic[0] = 0;
  assert.equal(await copy(badMagic), undefined);
  assert.equal(await copy(data, undefined, {}, [{ ...fields[0], name: 'other' }, fields[1]]), undefined);

  const cases = [
    (metadata) => { metadata.row_groups = []; metadata.num_rows = 0n; },
    (metadata) => { metadata.row_groups.push(structuredClone(metadata.row_groups[0])); metadata.num_rows = 2n; },
    (metadata) => { metadata.num_rows = 2n; },
    (metadata) => { metadata.row_groups[0].num_rows = 0n; },
    (metadata) => { metadata.row_groups[0].sorting_columns = [{}]; },
    (metadata) => { metadata.key_value_metadata = [{ key: 'unexpected', value: 'value' }]; },
  ];
  for (const edit of cases) {assert.equal(await copy(rewrite(data, edit)), undefined);}
  assert.equal(await copy(data, undefined, {}, [...fields, { name: 'extra', type: 'integer', nullable: true, metadata: {} }]), undefined);
});

test('rejects corrupt footers and validates auxiliary index ranges', async () => {
  const badFooterMagic = Uint8Array.from(data);
  new DataView(badFooterMagic.buffer).setUint32(badFooterMagic.length - 4, 0, true);
  assert.equal(await copy(badFooterMagic), undefined);

  const badFooterLength = Uint8Array.from(data);
  new DataView(badFooterLength.buffer).setUint32(badFooterLength.length - 8, 0xffffffff, true);
  assert.equal(await copy(badFooterLength), undefined);

  const columnIndex = rewrite(data, (metadata) => {
    const column = metadata.row_groups[0].columns[0];
    column.column_index_offset = column.offset_index_offset;
    column.column_index_length = column.offset_index_length;
    column.offset_index_offset = undefined;
    column.offset_index_length = undefined;
  });
  assert.ok(await copy(columnIndex));

  const bloomIndex = rewrite(data, (metadata) => {
    const column = metadata.row_groups[0].columns[0];
    column.meta_data.bloom_filter_offset = column.offset_index_offset;
    column.meta_data.bloom_filter_length = column.offset_index_length;
    column.offset_index_offset = undefined;
    column.offset_index_length = undefined;
  });
  assert.ok(await copy(bloomIndex));

  const invalidRanges = [
    (metadata) => { metadata.row_groups[0].columns[0].column_index_length = 0; },
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.bloom_filter_length = 8; },
    (metadata) => {
      metadata.row_groups[0].columns[1].offset_index_offset = metadata.row_groups[0].columns[0].offset_index_offset;
    },
  ];
  for (const edit of invalidRanges) {
    assert.equal(await copy(rewrite(data, edit)), undefined);
  }
});

test('rejects row-group metadata that cannot be relocated or match the selected writer options', async () => {
  const edits = [
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.type = 'INT64'; },
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.path_in_schema = ['label']; },
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.num_values = 0n; },
    (metadata) => { metadata.row_groups[0].columns[0].file_path = 'other.parquet'; },
    (metadata) => { metadata.row_groups[0].columns[0].offset_index_offset = 12n; },
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.bloom_filter_offset = 12n; },
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.key_value_metadata = [{ key: 'x', value: 'y' }]; },
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.dictionary_page_offset = 4n; },
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.total_uncompressed_size = 0n; },
    (metadata) => { metadata.row_groups[0].total_byte_size = 1n; },
    (metadata) => { metadata.row_groups[0].total_compressed_size = 1n; },
  ];
  for (const [index, edit] of edits.entries()) {assert.equal(await copy(rewrite(data, edit)), undefined, `metadata edit ${index}`);}
  assert.equal(await copy(data, undefined, { codec: 'GZIP' }), undefined);
  assert.equal(await copy(data, undefined, { pageVersion: 2 }), undefined);
  assert.ok(await copy(data, undefined, { pageVersion: 1 }));
  assert.equal(await copy(rewrite(data, (metadata) => { metadata.row_groups[0].columns[0].meta_data.encoding_stats = []; }),
    undefined, { pageVersion: 1 }), undefined);
});

test('checks subsequent files for compatible schema and metadata', async () => {
  const secondSchema = writeDataRows([{ other: 4, label: 'four' }],
    [{ ...fields[0], name: 'other' }, fields[1]], 'none', undefined,
    { codec: 'UNCOMPRESSED', pageVersion: 1 }).bytes;
  const first = input(data);
  first.storage.read = async (key) => key === 'first.parquet' ? data : secondSchema;
  assert.equal(await copyRowGroups(first.storage, [
    { path: 'first.parquet', size: data.length }, { path: 'second.parquet', size: secondSchema.length },
  ], fields, 10), undefined);

  const secondVersion = rewrite(data, (metadata) => { metadata.version = metadata.version + 1; });
  first.storage.read = async (key) => key === 'first.parquet' ? data : secondVersion;
  assert.equal(await copyRowGroups(first.storage, [
    { path: 'first.parquet', size: data.length }, { path: 'second.parquet', size: secondVersion.length },
  ], fields, 10), undefined);

  const limited = input(data);
  assert.equal(await copyRowGroups(limited.storage, [
    { path: 'first.parquet', size: data.length }, { path: 'second.parquet', size: data.length },
  ], fields, 1), undefined);
});

test('keeps integer bounds only when all row-group statistics are complete', async () => {
  const optionalFields = fields.map((field) => ({ ...field, nullable: true }));
  const nulls = writeDataRows([{ id: null, label: null }], optionalFields, 'none', undefined,
    { codec: 'UNCOMPRESSED', pageVersion: 1 }).bytes;
  const nullCopy = await copy(nulls, undefined, {}, optionalFields);
  assert.deepEqual(nullCopy.encoded.bounds.get('id'), { nullCount: 1 });

  for (const edit of [
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.statistics = undefined; },
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.statistics.null_count = 2n; },
    (metadata) => { metadata.row_groups[0].columns[0].meta_data.statistics.is_min_value_exact = false; },
  ]) {
    const result = await copy(rewrite(data, edit));
    assert.equal(result.encoded.bounds.has('id'), false);
  }
});

test('marks copied string bounds inexact when the footer truncates them', async () => {
  const expanded = rewrite(data, (metadata) => {
    const stats = metadata.row_groups[0].columns[1].meta_data.statistics;
    stats.min_value = 'a'.repeat(64);
    stats.max_value = 'z'.repeat(64);
    stats.is_min_value_exact = true;
    stats.is_max_value_exact = true;
  });
  const result = await copy(expanded);
  const stats = parquetMetadata(result.encoded.bytes).row_groups[0].columns[1].meta_data.statistics;
  assert.deepEqual(stats.min_value, Buffer.from('a'.repeat(16), 'utf8'));
  assert.deepEqual(stats.max_value, Buffer.from('z'.repeat(15) + '{', 'utf8'));
  assert.equal(stats.is_min_value_exact, false);
  assert.equal(stats.is_max_value_exact, false);
});

test('preserves supported optional statistics during relocation', async () => {
  const expanded = rewrite(data, (metadata) => {
    const stats = metadata.row_groups[0].columns[0].meta_data.statistics;
    stats.distinct_count = 1n;
    stats.nan_count = 0n;
    stats.is_min_value_exact = true;
    stats.is_max_value_exact = true;
  });
  const result = await copy(expanded);
  const stats = parquetMetadata(result.encoded.bytes).row_groups[0].columns[0].meta_data.statistics;
  assert.equal(stats.distinct_count, 1n);
  assert.equal(stats.nan_count, 0n);
  assert.equal(stats.is_min_value_exact, true);
  assert.equal(stats.is_max_value_exact, true);
});
