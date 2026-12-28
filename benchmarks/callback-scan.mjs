import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createTable, FileStorage, s } from '../dist/index.js';

const runs = Number(process.env.RUNS ?? 5);
const count = Number(process.env.ROWS ?? 200_000);
for (const n of [runs, count]) {assert.ok(Number.isSafeInteger(n) && n > 0);}
const builds = [{ name: 'current', entry: new URL('../dist/index.js', import.meta.url) }];
if (process.env.BASELINE) {builds.unshift({ name: 'baseline', entry: pathToFileURL(process.env.BASELINE) });}

const root = await mkdtemp(join(tmpdir(), 'delta-callback-scan-'));
try {
  const storage = new FileStorage(root, { syncWrites: false });
  const rows = Array.from({ length: count }, (_, id) => ({ id, bucket: id % 8 }));
  await createTable(storage, s.struct({ id: s.integer(), bucket: s.integer() }), { rows, maxRowsPerFile: 20_000 });
  for (const build of builds) {
    build.table = await (await import(build.entry.href)).openTable(storage);
    build.browser = await (await import(new URL('browser.js', build.entry).href)).openTable(storage);
  }

  const where = row => row.bucket !== 0;
  const filtered = { where, columns: ['id'] };
  const all = Int32Array.from(rows, row => row.id);
  const expected = Int32Array.from(rows.filter(where), row => row.id);
  const cases = [
    ['rows-unfiltered', ({ table }) => table.read({ columns: ['id'] }), all],
    ['rows-callback', ({ table }) => table.read(filtered), expected],
    ['browser-callback', ({ browser }) => browser.read(filtered), expected],
    ['columnar-callback', ({ table }) => table.readColumnar(filtered), expected],
    ['columnar-sql', ({ table }) => table.readColumnar({ columns: ['id'], where: 'id % 8 <> 0' }), expected],
    ['columnar-stream', ({ table }) => Array.fromAsync(table.scanColumnar({ ...filtered, batchSize: 3001 })), expected],
    ['columnar-bound', ({ table }) => table.readColumnar({
      columns: ['id'], where: { op: 'neq', column: 'bucket', value: 0 },
    }), expected],
  ];
  for (const [name, read, ids] of cases) {
    const samples = Object.fromEntries(builds.map(({ name }) => [name, []]));
    for (let run = -2; run < runs; run++) {
      for (const build of run % 2 ? builds.toReversed() : builds) {
        const start = performance.now();
        const result = await read(build);
        const ms = performance.now() - start;
        if (name === 'columnar-stream') {
          let offset = 0;
          for (const { columns, rowCount } of result) {
            assert.equal(rowCount, Math.min(3001, ids.length - offset));
            assert.deepEqual(columns.id, ids.subarray(offset, offset + rowCount));
            offset += rowCount;
          }
          assert.equal(offset, ids.length);
        } else if (Array.isArray(result)) {
          assert.deepEqual(Int32Array.from(result, row => row.id), ids);
        } else {
          assert.equal(result.rowCount, ids.length);
          assert.deepEqual(result.columns.id, ids);
        }
        if (run >= 0) {samples[build.name].push(ms);}
      }
    }
    console.log(JSON.stringify({ name, runtime: process.version, count, matches: ids.length, runs, samplesMs: samples }));
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
