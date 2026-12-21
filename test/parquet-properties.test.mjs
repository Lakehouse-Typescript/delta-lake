import assert from 'node:assert/strict';
import { readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { parquetMetadata } from './parquet-utils.mjs';
import { createTable, openTable } from '../dist/index.js';
import {
  parquetPageRowLimitProperty, parquetPageSizeProperty, parquetPageVersion,
  parquetPageVersionProperty, parquetRowGroupSizeProperty, parquetWriteCodec,
  parquetWriteOptions, parquetCodecProperty,
} from '../dist/parquet-write-options.js';
import { tempDirectory } from './temp-directory.mjs';

const codec = parquetCodecProperty;
const pageVersion = parquetPageVersionProperty;
const field = (name, type, nullable = false) => ({ name, type, nullable, metadata: {} });
const struct = (...fields) => ({ type: 'struct', fields });

const directory = (t) => tempDirectory(t, 'delta-parquet-properties-');

async function assertParquet(root, path, compression, pageType) {
  const metadata = parquetMetadata(await readFile(join(root, path)));
  for (const { columns } of metadata.row_groups) {
    for (const { meta_data } of columns) {
      assert.equal(meta_data.codec, compression);
      const dataPages = meta_data.encoding_stats.filter(({ page_type }) => page_type !== 'DICTIONARY_PAGE');
      assert.ok(dataPages.length);
      assert.ok(dataPages.every(({ page_type }) => page_type === pageType));
    }
  }
  return metadata;
}

test('Parquet properties apply to new row groups and replace incompatible groups during compaction', async (t) => {
  const root = await directory(t);
  const schema = struct(field('id', 'long'), field('label', 'string', true));
  let table = await createTable(root, schema, { rows: [{ id: 0n, label: 'old' }] });
  const old = table.files()[0];
  await assertParquet(root, old.path, 'ZSTD', 'DATA_PAGE');

  table = await table.setProperties({ [codec]: 'NoNe', [pageVersion]: '1.0.0' });
  const ids = BigInt64Array.from({ length: 300 }, (_, index) => 9_007_199_254_740_991n + BigInt(index));
  const labels = Array.from(ids, (_, index) => index % 7 ? `group-${index % 2}` : null);
  const expected = [{ id: 0n, label: 'old' }, ...Array.from(ids, (id, index) => ({ id, label: labels[index] }))];
  table = await table.append({ rowCount: ids.length, columns: { id: ids, label: labels } });
  const newFile = table.files().find(({ path }) => path !== old.path);
  const file = await assertParquet(root, newFile.path, 'UNCOMPRESSED', 'DATA_PAGE');
  assert.ok(file.row_groups[0].columns[1].meta_data.dictionary_page_offset > 0n);
  assert.deepEqual(await table.read(), expected);
  await assertParquet(root, (await table.checkpoint()), 'UNCOMPRESSED', 'DATA_PAGE');

  table = await table.optimize({ copyRowGroups: true });
  assert.equal(table.files().length, 1);
  const compacted = await assertParquet(root, table.files()[0].path, 'UNCOMPRESSED', 'DATA_PAGE');
  assert.equal(compacted.row_groups.length, 1);
  assert.deepEqual(await (await openTable(root)).read(), expected);
});

test('DataPageV1 preserves nested rows and change data, and properties can switch codecs', async (t) => {
  const root = await directory(t);
  const schema = struct(field('id', 'integer'), field('payload', struct(
    field('amount', 'decimal(18,4)'),
    field('ids', { type: 'array', elementType: 'integer', containsNull: true }),
    field('labels', { type: 'map', keyType: 'string', valueType: 'string', valueContainsNull: true }),
  ), true));
  let table = await createTable(root, schema, { changeDataFeed: true });
  table = await table.setProperties({ [codec]: 'GZip', [pageVersion]: '1.0.0' });
  const rows = [
    { id: 1, payload: null },
    { id: 2, payload: { amount: '100002.4567', ids: [], labels: new Map() } },
    { id: 3, payload: { amount: '-1.4321', ids: [null, 71], labels: new Map([['花束', null], ['ok', 'yes']]) } },
  ];
  table = await table.append(rows);
  await assertParquet(root, table.files()[0].path, 'GZIP', 'DATA_PAGE');
  assert.deepEqual(await table.read(), rows);
  table = await table.update({ where: ({ id }) => id === 3, values: { id: 4 } });
  const cdc = await readdir(join(root, '_change_data'));
  assert.equal(cdc.length, 1);
  await assertParquet(root, `_change_data/${cdc[0]}`, 'GZIP', 'DATA_PAGE');
  assert.deepEqual((await Array.fromAsync(table.changes(table.version))).map(({ id, _change_type }) => [id, _change_type]), [
    [3, 'update_preimage'], [4, 'update_postimage'],
  ]);

  await assert.rejects(table.setProperties({ [codec]: 'imaginary' }), /Unsupported Parquet write codec/);
  await assert.rejects(table.setProperties({ [pageVersion]: '1.2.0' }), /Invalid Parquet page format version/);
  assert.equal((await table.latest()).version, table.version);
  table = await table.setProperties({ [codec]: 'ZSTD', [pageVersion]: '2.12.0' });
  table = await table.overwrite(rows);
  await assertParquet(root, table.files()[0].path, 'ZSTD', 'DATA_PAGE_V2');
  assert.deepEqual(await table.read(), rows);

  table = await table.setProperties({ [codec]: 'lz4_raw', [pageVersion]: '1.0.0' });
  table = await table.overwrite(rows);
  await assertParquet(root, table.files()[0].path, 'LZ4_RAW', 'DATA_PAGE');
  assert.deepEqual(await table.read(), rows);
});

test('Parquet sizing properties apply to new row groups and pages', async (t) => {
  const root = await directory(t);
  const schema = struct(field('id', 'long'), field('label', 'string', true));
  let table = await createTable(root, schema, { rows: [] });
  table = await table.setProperties({
    [codec]: 'snappy',
    [pageVersion]: '2.0.0',
    [parquetRowGroupSizeProperty]: '400',
    [parquetPageSizeProperty]: '128',
    [parquetPageRowLimitProperty]: '7',
  });
  const rows = Array.from({ length: 80 }, (_, id) => ({ id: BigInt(id), label: `value-${id}` }));
  table = await table.append(rows, { maxRowsPerFile: rows.length });
  const metadata = await assertParquet(root, table.files()[0].path, 'SNAPPY', 'DATA_PAGE_V2');
  assert.ok(metadata.row_groups.length > 1);
  assert.equal(metadata.row_groups.reduce((sum, group) => sum + Number(group.num_rows), 0), rows.length);
  assert.deepEqual(await table.read(), rows);
});

test('parses all Parquet write options and compression codecs', () => {
  assert.deepEqual(parquetWriteOptions({}), { codec: 'ZSTD', pageVersion: 1 });
  assert.deepEqual(parquetWriteOptions({ 'delta.enableVariantShredding': 'true' }), {
    codec: 'ZSTD', pageVersion: 1, variantShredding: true,
  });
  assert.deepEqual(parquetWriteOptions({ 'delta.enableVariantShredding': 'false' }), {
    codec: 'ZSTD', pageVersion: 1, variantShredding: false,
  });
  assert.deepEqual(parquetWriteOptions({
    [codec]: 'snappy',
    [pageVersion]: '2.0.0',
    [parquetRowGroupSizeProperty]: '134217728',
    [parquetPageSizeProperty]: '1048576',
    [parquetPageRowLimitProperty]: '20000',
  }), {
    codec: 'SNAPPY', pageVersion: 2, rowGroupSizeBytes: 134_217_728,
    pageSizeBytes: 1_048_576, pageRowLimit: 20_000,
  });
  for (const property of [parquetRowGroupSizeProperty, parquetPageSizeProperty, parquetPageRowLimitProperty]) {
    for (const value of ['0', '-1', '1.5', 'Infinity', '9007199254740992']) {
      assert.throws(() => parquetWriteOptions({ [property]: value }), /positive safe integer/);
    }
  }
  assert.throws(() => parquetWriteOptions({ 'delta.enableVariantShredding': 'yes' }), /must be true or false/);
  assert.equal(parquetPageVersion('1.0.0'), 1);
  assert.equal(parquetPageVersion('2.0.15'), 2);
  for (const [name, codec] of [['none', 'UNCOMPRESSED'], ['uncompressed', 'UNCOMPRESSED'], ['snappy', 'SNAPPY'],
    ['gzip', 'GZIP'], ['zstd', 'ZSTD'], ['lz4_raw', 'LZ4_RAW']]) {
    assert.equal(parquetWriteCodec(name), codec);
  }
});
