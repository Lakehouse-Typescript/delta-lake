import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createTable, FileStorage, s } from '../dist/index.js';
import { writeDataRows } from '../dist/parquet.js';
import { parquetMetadata } from '../test/parquet-utils.mjs';

const runs = Number(process.env.RUNS ?? 5);
assert.ok(Number.isSafeInteger(runs) && runs > 0, 'RUNS must be a positive integer');
const builds = [{ name: 'current', entry: new URL('../dist/index.js', import.meta.url) }];
if (process.env.BASELINE) {builds.unshift({ name: 'baseline', entry: pathToFileURL(process.env.BASELINE) });}

async function measure(name, trial) {
  const samples = Object.fromEntries(builds.map(build => [build.name, []]));
  for (let run = -2; run < runs; run++) {
    for (const build of run % 2 ? builds.toReversed() : builds) {
      const sample = await trial(build);
      if (run >= 0) {samples[build.name].push(sample);}
    }
  }
  console.log(JSON.stringify({ name, runtime: process.version, runs, samples }));
}

const perFile = 5_000;
const schema = s.struct({ id: s.integer(), sorted: s.string(), mixed: s.string() });
const label = (tenant, id) => 'tenant-' + String(tenant).padStart(2, '0') + '-' + String(id).padStart(7, '0');
const rows = Array.from({ length: perFile * 100 }, (_, id) => ({
  id, sorted: label(Math.floor(id / perFile), id), mixed: label(id % 100, id),
}));
const root = await mkdtemp(join(tmpdir(), 'delta-filtered-scan-'));
try {
  const storage = new FileStorage(root, { syncWrites: false });
  await createTable(storage, schema, { rows, maxRowsPerFile: perFile });
  for (const build of builds) {
    build.table = await (await import(build.entry.href)).openTable(storage);
    assert.equal(build.table.files().length, 100);
    build.bindPredicate = (await import(new URL('predicate.js', build.entry).href)).bindPredicate;
    build.readColumnRanges = (await import(new URL('parquet.js', build.entry).href)).readColumnRanges;
  }
  const files = new Set();
  let bytes = 0;
  const read = storage.read.bind(storage);
  storage.read = async (path, ...args) => {
    const data = await read(path, ...args);
    if (path.endsWith('.parquet')) {files.add(path); bytes += data.length;}
    return data;
  };
  for (const [name, op, column, value] of [
    ['sorted-prefix', 'starts-with', 'sorted', 'tenant-50-'],
    ['mixed-prefix', 'starts-with', 'mixed', 'tenant-50-'],
    ['all-prefix', 'starts-with', 'sorted', 'tenant-'],
    ['all-range', 'gte', 'sorted', 'tenant-00'],
  ]) {
    const expected = Int32Array.from(rows.filter(row => op === 'gte' ? row[column] >= value : row[column].startsWith(value)), row => row.id);
    await measure(name, async ({ table }) => {
      files.clear();
      bytes = 0;
      const cpu = process.cpuUsage();
      const start = performance.now();
      const result = await table.readColumnar({ columns: ['id'], where: { op, column, value } });
      const elapsedMs = performance.now() - start;
      const { user, system } = process.cpuUsage(cpu);
      assert.deepEqual(result.columns.id, expected);
      return { elapsedMs, cpuMs: (user + system) / 1000, files: files.size, bytes, rows: result.rowCount };
    });
  }

  const stats = Array.from({ length: 20_000 }, (_, i) => JSON.stringify({
    numRecords: 1000, nullCount: { id: 0, sorted: 0, mixed: 0 },
    minValues: { id: i * 1000, sorted: 'aa', mixed: 'us' }, maxValues: { id: i * 1000 + 999, sorted: 'zy', mixed: 'vn' },
  }));
  await measure('cold-stats', ({ bindPredicate }) => {
    // Fresh actions avoid hitting the per-file statistics cache.
    const actions = stats.map(stats => ({ stats, partitionValues: {} }));
    const partitions = new Set();
    const filter = bindPredicate({ op: 'eq', column: 'id', value: 12_345_678 }, schema);
    const start = performance.now();
    const selected = actions.filter(file => filter.forFile(file, partitions, 'none') !== false);
    const elapsedMs = performance.now() - start;
    assert.deepEqual(selected, [actions[12_345]]);
    return { elapsedMs, actions: actions.length };
  });

  // High-entropy values keep the writer from collapsing the small groups.
  let seed = 123;
  function nextInt() {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    return seed;
  }
  const fields = s.struct({ id: s.integer(), a: s.integer(), b: s.integer(), c: s.integer() }).fields;
  const count = 65_536;
  const input = Array.from({ length: count }, (_, id) => ({ id, a: nextInt(), b: nextInt(), c: nextInt() }));
  const data = writeDataRows(input, fields, 'none', undefined, { codec: 'UNCOMPRESSED', rowGroupSizeBytes: 1024 }).bytes;
  const groups = parquetMetadata(data).row_groups.length;
  const file = { path: 'groups.parquet', size: data.length, partitionValues: {} };
  const memory = { async read(_path, range) {return range ? data.subarray(range.start, range.end) : data;} };
  const expectedIds = Int32Array.from(input, row => row.id);
  await measure('many-row-groups', async ({ readColumnRanges }) => {
    const ids = new Int32Array(count);
    let offset = 0;
    const start = performance.now();
    for await (const range of readColumnRanges(memory, file, [fields[0]], [], 'none', {})) {
      const get = range.columns[0].get;
      for (let i = 0; i < range.length; i++) {ids[offset++] = get(range.start + i);}
    }
    const elapsedMs = performance.now() - start;
    assert.equal(offset, count);
    assert.deepEqual(ids, expectedIds);
    return { elapsedMs, groups, rows: count };
  });
} finally {
  await rm(root, { recursive: true, force: true });
}
