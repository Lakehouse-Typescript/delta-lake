import assert from 'node:assert/strict';
import { readFile, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { checkpoints, lastCheckpointVersion, publishLastCheckpoint } from '../dist/checkpoint.js';
import { readParquetRecords } from '../dist/parquet.js';
import { writeCheckpoint } from '../dist/checkpoint-write.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const schema = (...fields) => ({ type: 'struct', fields });

const directory = (t) => tempDirectory(t, 'delta-checkpoint-coverage-');

test('serializes structured V2 checkpoint statistics and nested values', async (t) => {
  const root = await directory(t);
  const layout = schema(
    field('id', 'long', false),
    field('day', 'date'),
    field('amount', 'decimal(8,2)'),
    field('score', 'double'),
    field('record', schema(field('child', 'integer', false))),
    field('items', { type: 'array', elementType: 'integer', containsNull: true }),
    field('lookup', { type: 'map', keyType: 'string', valueType: 'long', valueContainsNull: true }),
  );
  let table = await createTable(root, layout, {
    rows: [{ id: 1n, day: '2024-01-02', amount: '12.30', score: 1.5, record: { child: 5 }, items: [1, null], lookup: new Map([['x', 9n]]) }],
    partitionBy: ['day'], checkpointPolicy: 'v2',
  });
  table = await table.setProperties({ 'delta.checkpoint.writeStatsAsStruct': 'true', 'delta.checkpoint.writeStatsAsJson': 'false' });
  const commitPath = join(root, '_delta_log', '00000000000000000000.json');
  const actions = (await readFile(commitPath, 'utf8')).trimEnd().split('\n').map(JSON.parse);
  const add = actions.find(({ add }) => add).add;
  add.stats = '{"numRecords":1,"minValues":{"id":1,"amount":12.300,"score":0.5,"record":{"child":5}},"maxValues":{"id":9223372036854775808,"amount":12.300,"score":"Infinity","record":{"child":5}},"nullCount":{"id":0,"amount":0,"score":0,"record":{"child":0}},"tightBounds":true}';
  await writeFile(commitPath, actions.map(JSON.stringify).join('\n') + '\n');
  table = await openTable(root);
  const checkpoint = await table.checkpoint({ format: 'v2', sidecarMaxRows: 1 });
  assert.match(checkpoint, /\.checkpoint\.[\da-f-]{36}\.json$/);
  assert.deepEqual(await readdir(join(root, '_delta_log', '_sidecars')).then((entries) => entries.filter((name) => name.endsWith('.parquet')).length), 1);
  assert.equal(await lastCheckpointVersion(new FileStorage(root)), table.version);
  await assert.rejects(table.checkpoint({ sidecarMaxRows: 0 }), /Invalid checkpoint sidecar row limit/);
  await assert.rejects(table.checkpoint({ format: 'classic', sidecarMaxRows: 1 }), /Checkpoint sidecars require V2/);

  const corrupted = (await readFile(commitPath, 'utf8')).trimEnd().split('\n').map(JSON.parse);
  corrupted.find(({ add }) => add).add.stats = '{bad stats';
  await writeFile(commitPath, corrupted.map(JSON.stringify).join('\n') + '\n');
  await (await openTable(root)).checkpoint({ format: 'v2', sidecarMaxRows: 1 });
});

test('normalizes raw JSON decimal, long, floating point, and nested checkpoint statistics', async (t) => {
  const root = await directory(t);
  const layout = schema(
    field('id', 'long'), field('amount', 'decimal(8,2)'), field('whole', 'decimal(8,0)'), field('ratio', 'double'),
    field('nested', schema(field('amount', 'decimal(8,2)'))), field('record', schema(field('value', 'integer'))), field('payload', 'binary'),
  );
  await createTable(root, layout, { rows: [{
    id: 1n, amount: '1.00', ratio: 1.5, nested: { amount: '2.00' }, payload: Uint8Array.of(1),
  }] });
  const commitPath = join(root, '_delta_log', '00000000000000000000.json');
  const actions = (await readFile(commitPath, 'utf8')).trimEnd().split('\n').map(JSON.parse);
  actions.find(({ add }) => add).add.stats = '{"numRecords":1,"tightBounds":true,' +
    '"minValues":{"id":1,"amount":12.300,"whole":7.0,"ratio":"NaN","nested":{"amount":0.00},"record":1},' +
    '"maxValues":{"id":9223372036854775808,"amount":1e100,"whole":8.1,"ratio":"invalid","nested":{"amount":1.234}},' +
    '"nullCount":{"id":0,"amount":0,"whole":0,"ratio":0,"nested":{"amount":0},"record":{"value":0},"payload":0}}';
  await writeFile(commitPath, actions.map(JSON.stringify).join('\n') + '\n');
  const structured = await (await openTable(root)).setProperties({
    'delta.checkpoint.writeStatsAsStruct': 'true', 'delta.checkpoint.writeStatsAsJson': 'false',
  });
  const path = await structured.checkpoint();
  const rows = await readParquetRecords(new FileStorage(root), path);
  const stats = rows.find(({ add }) => add)?.add.stats_parsed;
  assert.equal(stats.numRecords, 1n);
  assert.equal(stats.minValues.amount, '12.30');
  assert.equal(stats.minValues.whole, '7');
  assert.equal(stats.minValues.nested.amount, '0.00');
  assert.ok(stats.minValues.record == null);
  assert.equal(stats.maxValues.id, null);
  assert.equal(stats.maxValues.amount, null);
  assert.equal(stats.maxValues.whole, null);
  assert.equal(stats.maxValues.ratio, null);
});

test('serializes pre-parsed checkpoint statistics for timestamps and exact decimals', async (t) => {
  const root = await directory(t);
  const storage = new FileStorage(root);
  const layout = schema(
    field('amount', 'decimal(8,2)'), field('whole', 'decimal(8,0)'), field('at', 'timestamp'),
    field('local', 'timestamp_ntz'), field('ratio', 'double'),
    field('nested', schema(field('amount', 'decimal(8,2)'))),
  );
  const protocol = { minReaderVersion: 1, minWriterVersion: 2 };
  const metadata = {
    id: 'table', format: { provider: 'parquet', options: {} }, schemaString: JSON.stringify(layout),
    partitionColumns: [], configuration: { 'delta.checkpoint.writeStatsAsStruct': 'true' },
  };
  const micros = (value) => BigInt(Date.parse(value)) * 1_000n;
  const stats_parsed = {
    numRecords: 1n, tightBounds: true,
    minValues: {
      amount: '12.30', whole: '7', at: micros('2024-01-02T00:00:00Z'),
      local: micros('2024-01-02T00:00:00Z'), ratio: Infinity, nested: { amount: '1.20' },
    },
    maxValues: {
      amount: '99.90', whole: '12', at: micros('2024-02-02T00:00:00Z'),
      local: micros('2024-02-02T00:00:00Z'), ratio: 3.5, nested: { amount: '2.40' },
    },
    nullCount: { amount: 0n, whole: 0n, at: 0n, local: 0n, ratio: 0n, nested: { amount: 0n } },
  };
  const state = {
    version: 0n, protocol, metadata, schema: layout,
    transactions: new Map(), domainMetadata: new Map(), removed: new Map(),
    active: new Map([['part.parquet', {
      path: 'part.parquet', size: 1, modificationTime: 1, dataChange: true,
      partitionValues: {}, stats_parsed,
    }]]),
  };
  const path = await writeCheckpoint(storage, state, {});
  const rows = await readParquetRecords(storage, path);
  const add = rows.find(({ add }) => add)?.add;
  assert.equal(add.stats_parsed.minValues.amount, '12.30');
  assert.equal(add.stats_parsed.minValues.whole, '7');
  assert.equal(add.stats.includes('"Infinity"'), true);
});

test('writes null date partition values in structured checkpoints', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, schema(field('id', 'integer', false), field('day', 'date')), {
    rows: [{ id: 1, day: null }], partitionBy: ['day'],
  });
  table = await table.setProperties({
    'delta.checkpoint.writeStatsAsStruct': 'true', 'delta.checkpoint.writeStatsAsJson': 'false',
  });
  const path = await table.checkpoint();
  const rows = await readParquetRecords(new FileStorage(root), path);
  assert.equal(rows.find(({ add }) => add)?.add.partitionValues_parsed.day, null);
});

test('handles malformed JSON statistics for nested and void checkpoint fields', async (t) => {
  const root = await directory(t);
  const storage = new FileStorage(root);
  const layout = schema(
    field('id', 'integer'), field('record', schema(field('child', 'integer'))), field('empty', 'void'),
  );
  const metadata = {
    id: 'table', format: { provider: 'parquet', options: {} }, schemaString: JSON.stringify(layout),
    partitionColumns: [], configuration: { 'delta.checkpoint.writeStatsAsStruct': 'true' },
  };
  const state = {
    version: 0n, protocol: { minReaderVersion: 1, minWriterVersion: 2 }, metadata, schema: layout,
    transactions: new Map(), domainMetadata: new Map(), removed: new Map(),
    active: new Map([['part.parquet', {
      path: 'part.parquet', size: 1, modificationTime: 1, dataChange: true, partitionValues: {}, stats: '{bad',
      stats_parsed: { numRecords: 1n, tightBounds: true, minValues: 7, maxValues: 7, nullCount: 0 },
    }]]),
  };
  const path = await writeCheckpoint(storage, state, {});
  const rows = await readParquetRecords(storage, path);
  assert.equal(rows.find(({ add }) => add)?.add.stats_parsed.minValues, null);
});

test('ignores invalid or incomplete multipart checkpoint groups and malformed hints', async () => {
  const entries = [
    { name: '00000000000000000007.checkpoint.0000000000.0000000001.parquet' },
    { name: '00000000000000000007.checkpoint.0000000004.0000000003.parquet' },
    { name: '00000000000000000008.checkpoint.0000000002.0000000004.parquet' },
  ];
  assert.deepEqual(checkpoints(entries), []);
  assert.equal(await lastCheckpointVersion({ read: async () => new TextEncoder().encode('{bad json') }), undefined);
  assert.equal(await lastCheckpointVersion({ read: async () => new TextEncoder().encode('{"version":"1"}') }), undefined);
  const duplicate = '00000000000000000007.checkpoint.parquet';
  assert.equal(checkpoints([{ name: duplicate }, { name: duplicate }]).length, 2);

  let marker;
  const storage = {
    async read() {
      if (!marker) {throw Object.assign(new Error('Missing marker'), { code: 'ENOENT' });}
      return marker;
    },
    async replace(_key, bytes) { marker = bytes; },
  };
  await publishLastCheckpoint(storage, { version: 1, sizes: [1, 2], details: { key: 'v2' } });
  assert.equal(await lastCheckpointVersion(storage), 1n);
});

class CheckpointFailureStorage extends FileStorage {
  async create(key, contents) {
    if (key.endsWith('.checkpoint.parquet')) {throw new Error('checkpoint unavailable');}
    return super.create(key, contents);
  }
}

test('keeps a successful commit when its automatic checkpoint fails', async (t) => {
  const root = await directory(t);
  const table = await createTable(new CheckpointFailureStorage(root), schema(field('id', 'integer', false)), { rows: [{ id: 1 }] });
  const latest = await table.setProperties({ 'delta.checkpointInterval': '1' });
  assert.equal(latest.version, 1n);
  assert.equal((await openTable(root)).version, 1n);
});

test('requires a V2 checkpoint feature before writing V2 checkpoints', async (t) => {
  const table = await createTable(await directory(t), schema(field('id', 'integer', false)));
  await assert.rejects(table.checkpoint({ format: 'v2' }), /does not enable V2 checkpoints/);
});


test('opens a V2 checkpoint with a percent sign in a sidecar name', async (t) => {
  const root = await directory(t);
  const table = await createTable(root, schema(field('id', 'integer')), {
    checkpointPolicy: 'v2', rows: [{ id: 1 }],
  });
  const checkpoint = await table.checkpoint({ format: 'v2', sidecarMaxRows: 1 });
  const log = join(root, '_delta_log');
  const checkpointFile = join(root, checkpoint);
  const actions = (await readFile(checkpointFile, 'utf8')).trimEnd().split('\n').map(JSON.parse);
  const { sidecar } = actions.find((action) => action.sidecar);
  await rename(join(log, '_sidecars', sidecar.path), join(log, '_sidecars', '50%.parquet'));
  sidecar.path = '50%25.parquet';
  await writeFile(checkpointFile, actions.map(JSON.stringify).join('\n') + '\n');
  await rm(join(log, '00000000000000000000.json'));
  assert.deepEqual(await (await openTable(root)).read(), [{ id: 1 }]);
});
