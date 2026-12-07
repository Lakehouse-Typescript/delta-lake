import assert from 'node:assert/strict';
import {
  DeleteObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
} from '@aws-sdk/client-s3';

import { variantDecode, variantEncode, variantScalar } from 'parquet-typescript/internal';
import { test } from 'node:test';
import { createTable, FileStorage, VARIANT_NULL } from '../dist/index.js';
import { HttpStorage } from '../dist/http-storage.js';
import { readExternalHttp, statExternalHttp } from '../dist/cloud-storage-utils.js';
import { GcsStorage } from '../dist/gcs-storage.js';
import { compareUtf8 } from '../dist/byte-order.js';
import { assertCurrentVersion } from '../dist/writer-commit-utils.js';
import { readParquetRecords } from '../dist/parquet.js';
import { writeDataRows } from '../dist/parquet-output.js';
import { columnStatistics } from '../dist/statistics.js';
import { bindPredicate } from '../dist/predicate.js';
import { parsePartition, serializePartition } from '../dist/schema.js';
import { S3Storage } from '../dist/s3-storage.js';
import { coerceValue } from '../dist/expression-operators.js';
import { preserveParquetVariant, unwrapPreservedVariantValue } from '../dist/variant.js';
import { parquetWriteBuffer, rewriteParquetMetadata } from './parquet-utils.mjs';
import { tempDirectory } from './temp-directory.mjs';
import { sdkServiceError as objectError } from './sdk-service-error.mjs';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const schema = (...fields) => ({ type: 'struct', fields });

const directory = (t) => tempDirectory(t, 'delta-reported-issues-');

function rawVariant(type, value, width) {
  const bits = BigInt.asUintN(width * 8, BigInt(value));
  const bytes = new Uint8Array(width + 1);
  bytes[0] = type << 2;
  for (let index = 0; index < width; index++) {
    bytes[index + 1] = Number((bits >> BigInt(index * 8)) & 0xffn);
  }
  const metadata = variantEncode.encodeVariant(null).metadata;
  return preserveParquetVariant(BigInt(value), { metadata, value: bytes });
}

function encodedVariantKey(value) {
  return `${Buffer.from(value.metadata).toString('hex')}:${Buffer.from(value.value).toString('hex')}`;
}

test('keeps decimal comparisons from pruning matching rows and evaluates mixed-width IN lists', async (t) => {
  const root = await directory(t);
  const decimal = await createTable(root, schema(field('amount', 'decimal(21,20)', false)), {
    rows: [{ amount: '0.10000000000000000001' }],
  });
  assert.deepEqual(await decimal.read({ where: 'amount = 0.1d' }), [{ amount: '0.10000000000000000001' }]);

  const integers = await createTable(await directory(t), schema(field('id', 'integer', false)), {
    rows: [{ id: 1 }, { id: 2 }],
  });
  assert.deepEqual(await integers.read({ where: 'id IN (1, 3000000000)' }), [{ id: 1 }]);
  assert.equal(coerceValue('infinity', 'double'), Infinity);
  assert.equal(coerceValue('-INFINITY', 'double'), -Infinity);
});

test('normalizes nanosecond timestamps in parsed checkpoint statistics', async () => {
  const timestamp = { type: 'TIMESTAMP', unit: 'NANOS', isAdjustedToUTC: true };
  const parquet = parquetWriteBuffer({
    codec: 'UNCOMPRESSED',
    schema: [
      { name: 'schema', num_children: 1 },
      { name: 'stats_parsed', repetition_type: 'OPTIONAL', num_children: 4 },
      { name: 'numRecords', type: 'INT64', repetition_type: 'REQUIRED' },
      { name: 'minValues', repetition_type: 'OPTIONAL', num_children: 1 },
      { name: 'at', type: 'INT64', repetition_type: 'OPTIONAL', logical_type: timestamp },
      { name: 'maxValues', repetition_type: 'OPTIONAL', num_children: 1 },
      { name: 'at', type: 'INT64', repetition_type: 'OPTIONAL', logical_type: timestamp },
      { name: 'nullCount', repetition_type: 'OPTIONAL', num_children: 1 },
      { name: 'at', type: 'INT64', repetition_type: 'OPTIONAL' },
    ],
    columnData: [{ name: 'stats_parsed', data: [{
      numRecords: 1n,
      minValues: { at: 1_700_000_000_123_456_000n },
      maxValues: { at: 1_700_000_000_123_999_999n },
      nullCount: { at: 0n },
    }] }],
  });
  const [row] = await readParquetRecords({ read: async () => parquet }, 'checkpoint.parquet');
  const stats = row.stats_parsed;
  assert.equal(stats.minValues.at, 1_700_000_000_123_456n);
  assert.equal(stats.maxValues.at, 1_700_000_000_123_999n);
  const bounds = columnStatistics({ path: 'part.parquet', size: 1, partitionValues: {}, stats_parsed: stats },
    field('at', 'timestamp'), 'none');
  assert.equal(bounds.minimum, 1_700_000_000_123_456n);
  assert.equal(bounds.maximum, 1_700_000_000_124_998n);
});

test('reads INT96 bounds in a checkpoint with only structured statistics', async () => {
  const timestamp = (julianDay, nanos) => {
    const bytes = new Uint8Array(12);
    const view = new DataView(bytes.buffer);
    view.setBigUint64(0, nanos, true);
    view.setUint32(8, julianDay, true);
    return bytes;
  };
  const parquet = parquetWriteBuffer({
    codec: 'UNCOMPRESSED',
    schema: [
      { name: 'schema', num_children: 1 },
      { name: 'add', repetition_type: 'REQUIRED', num_children: 1 },
      { name: 'stats_parsed', repetition_type: 'REQUIRED', num_children: 4 },
      { name: 'numRecords', type: 'INT64', repetition_type: 'REQUIRED' },
      { name: 'minValues', repetition_type: 'REQUIRED', num_children: 1 },
      { name: 'at', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 12, repetition_type: 'REQUIRED' },
      { name: 'maxValues', repetition_type: 'REQUIRED', num_children: 1 },
      { name: 'at', type: 'FIXED_LEN_BYTE_ARRAY', type_length: 12, repetition_type: 'REQUIRED' },
      { name: 'nullCount', repetition_type: 'REQUIRED', num_children: 1 },
      { name: 'at', type: 'INT64', repetition_type: 'REQUIRED' },
    ],
    columnData: [{ name: 'add', data: [{ stats_parsed: {
      numRecords: 1n,
      nullCount: { at: 0n },
      minValues: { at: timestamp(2_440_587, 86_399_999_999_999n) },
      maxValues: { at: timestamp(2_440_587, 86_399_999_999_999n) },
    } }, { stats_parsed: {
      numRecords: 1n,
      nullCount: { at: 0n },
      minValues: { at: timestamp(2_460_310, 123_456_789n) },
      maxValues: { at: timestamp(2_460_310, 123_456_789n) },
    } }] }],
  });
  // Both physical types store 12 bytes per value, so the page payload is already INT96.
  const checkpoint = rewriteParquetMetadata(parquet, (metadata) => {
    for (const field of metadata.schema) {
      if (field.type !== 'FIXED_LEN_BYTE_ARRAY') {continue;}
      field.type = 'INT96';
      delete field.type_length;
    }
    for (const group of metadata.row_groups) {
      for (const { meta_data } of group.columns) {
        if (meta_data.type !== 'FIXED_LEN_BYTE_ARRAY') {continue;}
        meta_data.type = 'INT96';
        delete meta_data.statistics;
      }
    }
  });
  const [beforeEpoch, afterEpoch] = await readParquetRecords({ read: async () => checkpoint }, 'checkpoint.parquet');
  const at = field('at', 'timestamp');
  const instant = BigInt(Date.UTC(2023, 11, 31)) * 1_000n + 123_456n;
  assert.equal(columnStatistics(beforeEpoch.add, at, 'none').minimum, -1n);
  assert.equal(columnStatistics(afterEpoch.add, at, 'none').minimum, instant);
  const filter = bindPredicate({ op: 'lt', column: 'at', value: instant + 1_000n }, schema(at));
  assert.equal(filter.forFile(afterEpoch.add, new Set(), 'none'), true);
});

test('writes exact numeric decimals and ISO timestamps in file statistics', async (t) => {
  const amount = field('amount', 'decimal(38,20)');
  const table = await createTable(await directory(t), schema(amount, field('local', 'timestamp_ntz'), field('utc', 'timestamp')), {
    rows: [{ amount: '123456789012345678.12345678901234567890', local: 1n, utc: 1n }],
  });
  const [file] = table.files();
  assert.match(file.stats, /"amount":123456789012345678\.12345678901234567890[,}]/);
  const { minValues } = JSON.parse(file.stats);
  assert.equal(minValues.local, '1970-01-01T00:00:00.000001');
  assert.equal(minValues.utc, '1970-01-01T00:00:00.000001Z');
  assert.equal(columnStatistics(file, amount, 'none').minimum, 12345678901234567812345678901234567890n);
  assert.equal(columnStatistics({ stats: '{"minValues":{"amount":-1.234e-2}}' }, amount, 'none').minimum,
    -1234000000000000000n);
});

test('preserves UTF-8 byte order for supplementary characters and unpaired surrogates', () => {
  const strings = ['', 'a', 'é', '\uE000', '\uFFFD', '\uD800', '\uDC00', '𐀀', '😀', '😀z'];
  for (const left of strings) {
    for (const right of strings) {
      assert.equal(Math.sign(compareUtf8(left, right)), Buffer.compare(Buffer.from(left), Buffer.from(right)));
    }
  }
});

test('GCS walk requests the next page only after consuming the current one', async () => {
  const queries = [];
  const client = { bucket: () => ({ async getFiles(query) {
    queries.push(query);
    const file = (name) => ({ name, metadata: { updated: '2025-01-01T00:00:00Z' } });
    if (query.pageToken === 'next') {return [[file('table/part/b')], null];}
    return [[file('table/part/a')], { pageToken: 'next' }];
  } }) };
  const storage = new GcsStorage({ bucket: 'bucket', prefix: 'table', client });
  const walk = storage.walk('part');
  assert.equal((await walk.next()).value.key, 'part/a');
  assert.equal(queries.length, 1);
  assert.equal(queries[0].autoPaginate, false);
  assert.equal((await walk.next()).value.key, 'part/b');
  assert.equal(queries[1].prefix, 'table/part/');
  assert.equal(queries[1].pageToken, 'next');
  assert.equal((await walk.next()).done, true);
});

test('rejects external HTTP downgrades and cancels unused HTTP response bodies', async () => {
  const calls = [];
  let cancellations = 0;
  const body = () => new ReadableStream({ cancel() {cancellations++;} });
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    calls.push([url.protocol, init.method, init.redirect]);
    return new Response(body(), { status: 302, headers: { location: 'http://downgrade.example.test/part' } });
  };
  try {
    await assert.rejects(readExternalHttp('https://example.test/part'), /safe HTTP URL/);
    await assert.rejects(statExternalHttp('https://example.test/part'), /safe HTTP URL/);
    await assert.rejects(statExternalHttp('file:///tmp/part'), /Unsupported external URI scheme/);
    assert.deepEqual(calls, [['https:', 'GET', 'manual'], ['https:', 'HEAD', 'manual']]);
    const storage = new HttpStorage({
      baseUrl: 'https://example.test/', list: async () => [],
      fetch: async () => new Response(body(), { status: 404 }),
    });
    await assert.rejects(storage.read('_delta_log/_last_checkpoint'), { code: 'ENOENT' });
    await assert.rejects(storage.stat('_delta_log/_last_checkpoint'), { code: 'ENOENT' });
    assert.equal(cancellations, 4);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('retains Variant encodings across rewrites and keeps nested JSON null values', async (t) => {
  const root = await directory(t);
  const values = [
    variantScalar.variantScalar({ type: 'float', value: 1.25 }),
    variantScalar.variantScalar({ type: 'uuid', value: '123e4567-e89b-12d3-a456-426614174000' }),
    rawVariant(3, 42, 1),
    { drop: true },
  ];
  let table = await createTable(root, schema(field('id', 'integer', false), field('payload', 'variant')),
    { rows: values.map((payload, index) => ({ id: index + 1, payload })) });
  const disk = new FileStorage(root);
  const beforeRows = await readParquetRecords(disk, table.files()[0].path);
  const before = new Map(beforeRows.map(({ id, payload }) => [id, encodedVariantKey(payload)]));
  assert.deepEqual((await table.read()).slice(0, 3).map(({ payload }) => payload), [
    1.25, '123e4567-e89b-12d3-a456-426614174000', 42n,
  ]);

  table = await table.delete({ where: { op: 'eq', column: 'id', value: 4 } });
  const afterRows = await readParquetRecords(disk, table.files()[0].path);
  for (const { id, payload } of afterRows) {assert.equal(encodedVariantKey(payload), before.get(id));}

  const nested = await createTable(await directory(t), schema(
    field('id', 'integer', false),
    field('record', schema(field('value', 'variant'))),
    field('items', { type: 'array', elementType: 'variant', containsNull: true }),
    field('lookup', { type: 'map', keyType: 'string', valueType: 'variant', valueContainsNull: true }),
  ), { rows: [{
    id: 1,
    record: { value: VARIANT_NULL },
    items: [VARIANT_NULL],
    lookup: new Map([['value', VARIANT_NULL]]),
  }] });
  const [row] = await nested.read();
  assert.equal(row.record.value, VARIANT_NULL);
  assert.equal(row.items[0], VARIANT_NULL);
  assert.equal(row.lookup.get('value'), VARIANT_NULL);
});

test('isolates preserved Variant values passed to read and update callbacks', async (t) => {
  const table = await createTable(await directory(t), schema(
    field('id', 'integer', false), field('payload', 'variant'), field('label', 'string'),
  ), { rows: [{ id: 1, payload: { nested: { count: 1 } }, label: 'before' }] });

  const updated = await table.update({
    where: (row) => {
      row.payload.nested.count = 99;
      return true;
    },
    values: (row) => {
      assert.equal(row.payload.nested.count, 1);
      return { label: 'after' };
    },
  });

  assert.deepEqual(await updated.read(), [{ id: 1, payload: { nested: { count: 1 } }, label: 'after' }]);
});

test('writes JavaScript Dates as timezone-aware Variant timestamps', async () => {
  const instant = new Date('2025-01-02T03:04:05.006Z');
  const encoded = writeDataRows([{ value: instant }], [field('value', 'variant')], 'none');
  const [row] = await readParquetRecords({ read: async () => encoded.bytes }, 'date.parquet');
  const decoded = variantDecode.decodeVariant(row.value);
  assert.equal(decoded.type, 'timestamptz');
  assert.equal(decoded.value, BigInt(instant.getTime()) * 1_000n);
});

test('unwraps preserved Variant values recursively through Map keys and values', () => {
  const value = preserveParquetVariant('value', variantEncode.encodeVariant('value'));
  const input = new Map([[value, { nested: [value] }]]);
  const output = unwrapPreservedVariantValue(input);
  assert.ok(output instanceof Map);
  assert.deepEqual([...output], [['value', { nested: ['value'] }]]);
});

test('round trips UTF-8 binary partition values', () => {
  const binary = field('payload', 'binary');
  const bytes = new TextEncoder().encode('café');
  assert.equal(serializePartition(bytes, binary), 'café');
  assert.deepEqual(parsePartition('café', binary), bytes);
  const byteOrderMark = Uint8Array.of(0xef, 0xbb, 0xbf);
  assert.equal(serializePartition(byteOrderMark, binary), '\ufeff');
  assert.deepEqual(parsePartition('\ufeff', binary), byteOrderMark);
  assert.equal(serializePartition(new Uint8Array(), binary), null);
  assert.equal(parsePartition('', binary), null);
  assert.throws(() => serializePartition(Uint8Array.of(0xff), binary), /valid UTF-8/);
  assert.throws(() => parsePartition(String.fromCharCode(0xd800), binary), /Invalid value for Delta type binary/);
});

test('shares one S3 probe marker across append-only instances and skips version HEAD requests', async () => {
  let probePuts = 0;
  const probeKeys = new Set();
  let deleteAttempts = 0;
  let writes = 0;
  const client = {
    async send(command) {
      const key = command.input.Key ?? '';
      if (key.includes('.delta-lake-ts-condition-check-')) {
        if (command instanceof DeleteObjectCommand) {deleteAttempts++; throw objectError('AccessDenied', 403);}
        if (command instanceof PutObjectCommand) {
          probePuts++;
          if (!probeKeys.has(key)) {probeKeys.add(key); return {};}
          throw objectError('PreconditionFailed', 412);
        }
      }
      if (command instanceof PutObjectCommand) {writes++; return {};}
      throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
    },
  };
  const storage = new S3Storage({ bucket: 'bucket', client });
  assert.equal(await storage.create('first', Uint8Array.of(1)), true);
  assert.equal(await storage.create('second', Uint8Array.of(2)), true);
  assert.equal(await new S3Storage({ bucket: 'bucket', client }).create('third', Uint8Array.of(3)), true);
  assert.equal(probeKeys.size, 1);
  assert.deepEqual({ probePuts, deleteAttempts, writes }, { probePuts: 3, deleteAttempts: 0, writes: 3 });

  let heads = 0;
  const version = '00000000000000000008';
  let genericHeads = 0;
  const genericListing = new S3Storage({ bucket: 'bucket', client: {
    async send(command) {
      if (command instanceof HeadObjectCommand) {genericHeads++; return {};}
      if (command instanceof ListObjectsV2Command) {return { Contents: [], IsTruncated: false };}
      throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
    },
  } });
  assert.deepEqual(await genericListing.listFrom('data', version), [{ name: version }]);
  assert.equal(genericHeads, 1);

  const listed = new S3Storage({ bucket: 'bucket', prefix: 'table', client: {
    async send(command) {
      if (command instanceof HeadObjectCommand) {heads++; throw objectError('AccessDenied', 403);}
      if (command instanceof ListObjectsV2Command) {
        return { Contents: [{ Key: `table/_delta_log/${version}.json` }], IsTruncated: false };
      }
      throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
    },
  } });
  assert.deepEqual((await listed.listFrom('_delta_log', version)).map(({ name }) => name), [`${version}.json`]);
  assert.equal(heads, 0);
});

test('blocks opaque browser redirects when enabled', async () => {
  const calls = [];
  const opaque = { type: 'opaqueredirect', status: 0, headers: new Headers(), body: null };
  const storage = new HttpStorage({
    baseUrl: 'https://data.example.test/table/',
    list: async () => [],
    followOpaqueRedirects: true,
    fetch: async (_url, init) => {
      calls.push(init.redirect);
      return init.redirect === 'manual' ? opaque : new Response('payload', { status: 200 });
    },
  });
  await assert.rejects(storage.read('part.parquet'), /Unable to inspect HTTP redirect safely/);
  assert.deepEqual(calls, ['manual']);

  const blocked = new HttpStorage({ baseUrl: 'https://data.example.test/', list: async () => [], fetch: async () => opaque });
  await assert.rejects(blocked.read('part'), /Unable to inspect HTTP redirect safely/);
});

test('detects the target commit or checkpoint from a listing without stat', async () => {
  const plan = { version: 8n };
  const list = (suffix) => ({ list: async () => [{ name: `00000000000000000008.${suffix}` }] });
  await assert.rejects(assertCurrentVersion(list('json'), plan), { deltaCode: 'COMMIT_CONFLICT' });
  await assert.rejects(assertCurrentVersion(list('checkpoint.parquet'), plan), { deltaCode: 'COMMIT_CONFLICT' });
});
