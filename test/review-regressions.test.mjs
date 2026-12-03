import assert from 'node:assert/strict';
import { brotliCompressSync, constants, gzipSync, zstdCompressSync } from 'node:zlib';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, readdir, rm, utimes } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, DeltaCommitConflictError, FileStorage, inferSchema, openTable, s } from '../dist/index.js';
import { openBrowserTable } from '../dist/browser.js';
import { clusteringDomainMetadata, compareRowsByClusteringColumns } from '../dist/clustering.js';
import { compressors } from '../dist/parquet-file.js';
import { compressSnappy } from '../dist/snappy-compress.js';
import { removeActions } from '../dist/writer-commit-utils.js';

const field = (name, type, nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const struct = (...fields) => ({ type: 'struct', fields });

async function directory(t) {
  const path = await mkdtemp(join(tmpdir(), 'delta-review-regressions-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return path;
}

test('round trips non-ASCII flat strings across write pages and optimize', async (t) => {
  const path = await directory(t);
  const rows = Array.from({ length: 300 }, (_, id) => ({ id, label: `東京-${id}-🧊` }));
  const table = await createTable(path, struct(field('id', 'integer', false), field('label', 'string')), {
    rows, maxRowsPerFile: 256,
  });
  assert.deepEqual(await table.read(), rows);
  const compacted = await table.optimize({ maxRowsPerFile: 1_000 });
  assert.deepEqual(await compacted.read(), rows);
});

test('preserves null partition values through reads, updates, dynamic overwrites, and optimized writes', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, struct(field('id', 'integer', false), field('region', 'string')), {
    partitionBy: ['region'], rows: [{ id: 1, region: null }, { id: 2, region: 'west' }],
  });
  const isNull = { op: 'is-null', column: 'region' };
  assert.deepEqual(await table.read({ where: isNull }), [{ id: 1, region: null }]);
  const updated = await table.update(isNull, { id: 3 });
  assert.deepEqual(await updated.read({ where: isNull }), [{ id: 3, region: null }]);
  const replaced = await updated.overwrite([{ id: 4, region: null }], { dynamicPartitions: true });
  const compacted = await replaced.optimize();
  assert.deepEqual((await compacted.read()).sort((left, right) => left.id - right.id), [
    { id: 2, region: 'west' }, { id: 4, region: null },
  ]);
  const appended = await compacted.append(
    Array.from({ length: 300 }, (_, index) => ({ id: index + 10, region: null })), { maxRowsPerFile: 1 },
  );
  const optimized = await appended.optimize();
  assert.equal((await optimized.read({ where: isNull })).length, 301);
  const deleted = await optimized.delete({ op: 'eq', column: 'id', value: 10 });
  assert.equal((await deleted.read({ where: isNull })).length, 300);
  const merged = await deleted.merge([{ id: 999, region: null }], { keys: ['id'] });
  assert.equal((await merged.read({ where: isNull })).length, 301);
});

test('uses the same SQL null and common-type semantics in Node and browser reads', async (t) => {
  const path = await directory(t);
  const rows = [
    { id: 5, ratio: 0.1, dayText: '2024-2-1', amount: '1.50' },
    { id: null, ratio: 0.1, dayText: '2024-01-01', amount: '2.00' },
    { id: 7, ratio: 0.1, dayText: '2024-11-01', amount: '3.00' },
  ];
  const table = await createTable(path, struct(
    field('id', 'integer'), field('ratio', 'float'), field('dayText', 'string'), field('amount', 'decimal(3,2)'),
  ), { rows });
  const browser = await openBrowserTable(new FileStorage(path));
  const cases = [
    ['NOT (id <=> 5)', [null, 7]],
    ['ratio > 0.1d', [5, null, 7]],
    ['ratio = 0.1d', []],
    ["dayText < DATE '2024-10-01'", [5, null]],
    ['amount IN (01.50)', [5]],
  ];
  for (const [where, expectedIds] of cases) {
    const nodeRows = await table.read({ where });
    assert.deepEqual(nodeRows.map(({ id }) => id), expectedIds, where);
    assert.deepEqual(await browser.read({ where }), nodeRows, where);
  }
});

test('rejects non-string table property values before publishing metadata', async (t) => {
  const table = await createTable(await directory(t), struct(field('id', 'integer')));
  await assert.rejects(table.setProperties({ 'custom.property': 1 }), /property values must be strings or null/);
  assert.equal((await table.latest()).version, table.version);
});

test('casts timestamp values to dates in generated expressions', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, struct(
    field('ts', 'timestamp', false),
    field('day', 'date', false, { 'delta.generationExpression': 'CAST(ts AS DATE)' }),
  ), { rows: [{ ts: '2024-01-02T23:59:59Z' }] });
  assert.deepEqual(await table.read(), [{ ts: BigInt(Date.parse('2024-01-02T23:59:59Z')) * 1000n, day: '2024-01-02' }]);
});

test('filters a hidden Variant column with is-null', async (t) => {
  const table = await createTable(await directory(t), struct(
    field('id', 'integer', false), field('payload', 'variant'),
  ), { rows: [{ id: 1, payload: null }, { id: 2, payload: { value: true } }, { id: 3, payload: null }] });
  assert.deepEqual(await table.read({ columns: ['id'], where: { op: 'is-null', column: 'payload' } }), [{ id: 1 }, { id: 3 }]);
});

test('reads nested Parquet values spanning multiple data pages', async (t) => {
  const rows = Array.from({ length: 2 }, (_, id) => ({
    id,
    nested: { values: Array.from({ length: 24 }, () => randomBytes(32_768).toString('hex')) },
  }));
  const table = await createTable(await directory(t), struct(
    field('id', 'integer', false),
    field('nested', struct(field('values', { type: 'array', elementType: 'string', containsNull: false }))),
  ), { rows });
  assert.deepEqual(await table.read(), rows);
});

test('compares date statistics by calendar order and writes active domain metadata explicitly', () => {
  const day = field('day', 'date');
  const columns = [{ path: ['day'], physicalPath: ['day'], field: day }];
  assert.equal(compareRowsByClusteringColumns({ day: '9999-12-31' }, { day: '+010000-01-01' }, columns), -1);
  assert.equal(clusteringDomainMetadata(columns).removed, false);
});

test('writes required removed=false fields for row-tracking domain metadata', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, struct(field('id', 'long', false)), { rowTracking: true, rows: [{ id: 1n }] });
  const actions = (await readFile(join(path, '_delta_log', '00000000000000000000.json'), 'utf8'))
    .trim().split('\n').map(JSON.parse);
  const domains = actions.flatMap(({ domainMetadata }) => domainMetadata ? [domainMetadata] : []);
  assert.ok(domains.length > 0);
  assert.ok(domains.every(({ removed }) => removed === false));
  assert.ok(table.protocol.writerFeatures.includes('domainMetadata'));
});

test('keeps tags in remove actions and handles zero-length compressed Parquet pages', () => {
  const [action] = removeActions([{
    path: 'part-0.parquet', partitionValues: {}, size: 10, dataChange: true, tags: { owner: 'writer' },
  }], true, 1, false, false);
  assert.deepEqual(action.remove.tags, { owner: 'writer' });
  assert.equal(compressors.GZIP(gzipSync(new Uint8Array()), 0).byteLength, 0);
  assert.equal(compressors.ZSTD(zstdCompressSync(new Uint8Array()), 0).byteLength, 0);
});

test('bounds ZSTD output and window memory to the declared Parquet page size', () => {
  const plaintext = new Uint8Array(1024 * 1024).fill(7);
  const oversized = zstdCompressSync(plaintext);
  assert.throws(() => compressors.ZSTD(oversized, 16), (error) =>
    error.deltaCode === 'CORRUPT_DATA' && /Invalid ZSTD/i.test(error.message));

  const unknownSize = zstdCompressSync(plaintext, { params: { [constants.ZSTD_c_contentSizeFlag]: 0 } });
  const oversizedWindow = unknownSize.slice();
  oversizedWindow[5] = 255;
  assert.throws(() => compressors.ZSTD(oversizedWindow, 16), (error) =>
    error.deltaCode === 'CORRUPT_DATA' && /page size/i.test(error.message));
});

test('rebases data-skipping columns when nested fields are renamed or dropped', async (t) => {
  let table = await createTable(await directory(t), struct(
    field('payload', struct(field('old.name', 'integer'), field('drop', 'long'))),
  ), { columnMapping: 'id', rows: [{ payload: { 'old.name': 1, drop: 2n } }] });
  table = await table.setProperties({ 'delta.dataSkippingStatsColumns': 'payload.`old.name`,payload.drop' });
  table = await table.renameColumn(['payload', 'old.name'], 'new.name');
  assert.equal(table.metadata.configuration['delta.dataSkippingStatsColumns'], 'payload.`new.name`,payload.drop');
  table = await table.dropColumn(['payload', 'drop']);
  assert.equal(table.metadata.configuration['delta.dataSkippingStatsColumns'], 'payload.`new.name`');
});

test('vacuum discovers stale FileStorage staging files', async (t) => {
  const path = await directory(t);
  const storage = new FileStorage(path);
  const table = await createTable(storage, struct(field('id', 'integer')), { rows: [{ id: 1 }] });
  const key = '.delta-12345678-1234-1234-1234-123456789abc.tmp';
  await storage.create(key, new Uint8Array([1]));
  const old = new Date(Date.now() - 30 * 24 * 60 * 60 * 1000);
  await utimes(join(path, key), old, old);
  assert.deepEqual(await table.vacuumDryRun(), [key]);
});

test('automatically checkpoints every ten commits by default', async (t) => {
  const path = await directory(t);
  let table = await createTable(path, struct(field('id', 'integer')));
  for (let id = 1; id <= 10; id++) {table = await table.append([{ id }]);}
  assert.ok((await readdir(join(path, '_delta_log'))).includes('00000000000000000010.checkpoint.parquet'));
  for (let version = 0; version <= 10; version++) {
    await rm(join(path, '_delta_log', `${String(version).padStart(20, '0')}.json`), { force: true });
  }
  const reopened = await openTable(path);
  assert.equal(reopened.version, 10n);
  assert.equal((await reopened.read()).length, 10);
});

test('accepts schema builder and inferred schema instances', async (t) => {
  const typedRows = [{ id: 1, label: 'first' }];
  const typed = await createTable(await directory(t), s.struct({
    id: s.integer(), label: s.string().nullable(),
  }), { rows: typedRows });
  assert.deepEqual(await typed.read(), typedRows);

  const inferredRows = [{ id: 2, name: 'second' }, { id: 3, name: 'third' }];
  const inferred = await createTable(await directory(t), inferSchema(inferredRows), { rows: inferredRows });
  assert.deepEqual(await inferred.read(), inferredRows);
});

test('keeps omitted merge columns and assigns distinct row IDs with and without deletion vectors', async (t) => {
  const schema = struct(field('id', 'integer', false), field('label', 'string'));
  let table = await createTable(await directory(t), schema, { rows: [{ id: 1, label: 'keep' }] });
  table = await table.merge([{ id: 1 }], { keys: ['id'] });
  assert.deepEqual(await table.read(), [{ id: 1, label: 'keep' }]);
  let constrained = await createTable(await directory(t), schema, {
    constraints: { positive_id: 'id > 0' }, rows: [{ id: 1, label: 'keep' }],
  });
  constrained = await constrained.merge([{ id: 1 }], { keys: ['id'] });
  assert.deepEqual(await constrained.read(), [{ id: 1, label: 'keep' }]);
  table = await table.merge([{ id: 1, label: null }], { keys: ['id'] });
  assert.deepEqual(await table.read(), [{ id: 1, label: null }]);

  for (const deletionVectors of [false, true]) {
    let tracked = await createTable(await directory(t), struct(field('id', 'integer', false)), {
      deletionVectors, rowTracking: true, rows: [{ id: 1 }, { id: 1 }],
    });
    tracked = await tracked.merge([{ id: 1 }], { keys: ['id'] });
    const rowIds = (await tracked.read({ includeRowTracking: true })).map(({ _metadata }) => _metadata.row_id);
    assert.deepEqual([...rowIds].sort((left, right) => {
      if (left < right) {return -1;}
      if (left > right) {return 1;}
      return 0;
    }), [0n, 1n], `deletionVectors=${deletionVectors}`);
  }
});

test('bounds codec output and rejects Snappy size mismatches', () => {
  const plaintext = new TextEncoder().encode('short');
  const pages = [
    ['SNAPPY', compressSnappy(plaintext)],
    ['GZIP', gzipSync(plaintext)],
    ['BROTLI', brotliCompressSync(plaintext)],
  ];
  for (const [codec, compressed] of pages) {
    assert.deepEqual(Array.from(compressors[codec](compressed, plaintext.length)), Array.from(plaintext));
    if (codec === 'SNAPPY') {
      assert.throws(() => compressors[codec](compressed, plaintext.length + 1), /Unexpected Snappy size/i, codec);
      assert.throws(() => compressors[codec](compressed, plaintext.length - 1), /Unexpected Snappy size/i, codec);
    } else {
      assert.deepEqual(Array.from(compressors[codec](compressed, plaintext.length + 1)), Array.from(plaintext), codec);
      assert.throws(() => compressors[codec](compressed, plaintext.length - 1), (error) =>
        error instanceof RangeError && error.code === 'ERR_BUFFER_TOO_LARGE', codec);
    }
  }
});

test('decodes streaming ZSTD pages across rounded window sizes', () => {
  for (const [size, windowLog] of [[1536, 11], [2048, 12], [120_000, 17], [4 * 1024 * 1024 + 26_000, 23]]) {
    const prefix = randomBytes(size - 3);
    const plaintext = Buffer.concat([prefix, prefix.subarray(0, 3)]);
    const frame = zstdCompressSync(plaintext, { params: {
      [constants.ZSTD_c_contentSizeFlag]: 0,
      [constants.ZSTD_c_windowLog]: windowLog,
    } });
    assert.deepEqual(Array.from(compressors.ZSTD(frame, plaintext.length)), Array.from(plaintext), `page size ${size}`);
  }
});

test('rejects writes from a handle older than the retained checkpoint', async (t) => {
  const path = await directory(t);
  let current = await createTable(path, struct(field('id', 'integer', false)), { rows: [{ id: 0 }] });
  for (let id = 1; id <= 5; id++) {current = await current.append([{ id }]);}
  const stale = current;
  for (let id = 6; id <= 10; id++) {current = await current.append([{ id }]);}
  assert.equal(current.version, 10n);

  const log = join(path, '_delta_log');
  for (let version = 0; version <= 10; version++) {
    await rm(join(log, `${String(version).padStart(20, '0')}.json`), { force: true });
  }
  assert.equal((await openTable(path)).version, 10n);
  await assert.rejects(stale.update({ op: 'eq', column: 'id', value: 0 }, { id: 99 }), DeltaCommitConflictError);
  const reopened = await openTable(path);
  assert.equal(reopened.version, 10n);
  assert.equal((await reopened.read()).length, 11);
});

test('writes string min and max statistics and prunes long and date SQL filters', async (t) => {
  const stringTable = await createTable(await directory(t), struct(field('label', 'string')), {
    rows: [{ label: 'zebra' }, { label: 'apple' }],
  });
  const stats = JSON.parse(stringTable.files()[0].stats);
  assert.equal(stats.minValues.label, 'apple');
  assert.equal(stats.maxValues.label, 'zebra');

  const oversized = await createTable(await directory(t), struct(field('label', 'string')), {
    rows: [{ label: 'x'.repeat(1_000_000) }],
  });
  const oversizedStatsText = oversized.files()[0].stats;
  const oversizedStats = JSON.parse(oversizedStatsText);
  assert.equal(oversizedStats.minValues.label, 'x'.repeat(32));
  assert.equal(oversizedStats.maxValues.label, `${'x'.repeat(31)}y`);
  assert.equal(oversizedStats.tightBounds, false);
  assert.ok(Buffer.byteLength(oversizedStatsText) < 512);

  class CountingStorage extends FileStorage {
    parquetReads = [];
    async read(key, ...args) {
      if (key.endsWith('.parquet')) {this.parquetReads.push(key);}
      return super.read(key, ...args);
    }
  }
  const storage = new CountingStorage(await directory(t));
  const table = await createTable(storage, struct(
    field('id', 'long', false), field('day', 'date', false),
  ), { maxRowsPerFile: 1, rows: [
    { id: 1n, day: '2025-01-01' }, { id: 2n, day: '2025-02-01' }, { id: 3n, day: '2025-03-01' },
  ] });
  assert.deepEqual(await table.read({ where: 'id = 2' }), [{ id: 2n, day: '2025-02-01' }]);
  assert.equal(storage.parquetReads.length, 1);
  storage.parquetReads.length = 0;
  assert.deepEqual(await table.read({ where: "day >= '2025-02-01'" }), [
    { id: 2n, day: '2025-02-01' }, { id: 3n, day: '2025-03-01' },
  ]);
  assert.equal(storage.parquetReads.length, 2);
});

test('metadata cleanup removes stale staging files inside the log directory', async (t) => {
  const path = await directory(t);
  const storage = new FileStorage(path);
  const table = await (await createTable(storage, struct(field('id', 'integer'))))
    .setProperties({ 'delta.logRetentionDuration': 'interval 0 days' });
  const key = '_delta_log/.delta-12345678-1234-1234-1234-123456789abc.tmp';
  await storage.create(key, new Uint8Array([1]));
  const old = new Date('2020-01-01T00:00:00Z');
  await utimes(join(path, key), old, old);
  assert.deepEqual(await table.metadataCleanupDryRun(), [key]);
  assert.deepEqual(await table.metadataCleanup(), [key]);
});
