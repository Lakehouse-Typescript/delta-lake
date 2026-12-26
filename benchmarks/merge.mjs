import assert from 'node:assert/strict';
import { cp, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import * as current from '../dist/index.js';

const rows = Number(process.env.ROWS ?? 120_000);
const runs = Number(process.env.RUNS ?? 5);
assert.ok(Number.isSafeInteger(rows) && rows >= 200 && rows <= 1_000_000, 'ROWS must be between 200 and 1000000');
assert.ok(Number.isSafeInteger(runs) && runs > 0, 'RUNS must be a positive integer');
const engines = [{ name: 'current', api: current }];
if (process.env.BASELINE) {
  engines.unshift({ name: 'baseline', api: await import(pathToFileURL(process.env.BASELINE).href) });
}

const types = { id: 'integer', owner: 'long', region: 'string', amount: 'long', state: 'string', event: 'string' };
const schema = {
  type: 'struct',
  fields: Object.entries(types).map(([name, type]) => ({ name, type, nullable: false, metadata: {} })),
};

function row(id, state) {
  return {
    id, state, owner: BigInt(id % 35_003), region: ['EU', 'NA', 'AP', 'SA'][id % 4],
    amount: BigInt((id * 37) % 45_793), event: `ref-${Math.imul(id, 27_521_389).toString(36)}-ts-${id}`,
  };
}

// Even target IDs leave gaps that file min/max statistics cannot rule out.
function workload(name) {
  const size = name.startsWith('dense') ? Math.floor(rows / 2) : 100;
  const keep = name === 'insert-only';
  const miss = name === 'in-range-miss';
  const ids = Array.from({ length: size }, (_, i) => 2 * Math.floor((i + 0.5) * rows / size) + Number(miss));
  ids.push(rows * 2);
  const on = name === 'sql-filtered'
    ? "target.id = source.id AND target.state IN ('old', 'active') AND (target.amount IS NULL OR source.amount >= target.amount)"
    : 'target.id = source.id';
  const options = name.startsWith('sql-') ? {
    on, whenMatched: [{ action: 'update' }], whenNotMatched: [{ action: 'insert' }],
  } : { keys: ['id'], whenMatched: keep ? 'keep' : 'update' };
  return {
    options, input: ids.map(id => row(id, 'new')), changed: new Set(keep ? [rows * 2] : ids),
    inserted: miss ? size + 1 : 1, updated: keep || miss ? 0 : size,
  };
}

async function verify(table, spec) {
  const metrics = await table.operationMetrics();
  assert.equal(metrics.sourceRows, spec.input.length);
  assert.equal(metrics.insertedRows, spec.inserted);
  assert.equal(metrics.updatedRows, spec.updated);
  assert.equal(metrics.deletedRows, 0);
  const seen = new Uint8Array(rows * 2 + 1);
  let count = 0;
  for await (const { columns, rowCount } of table.scanColumnar({ columns: ['id', 'state'] })) {
    for (let i = 0; i < rowCount; i++) {
      const id = columns.id[i];
      assert.equal(seen[id], 0);
      seen[id] = 1;
      assert.ok(id % 2 === 0 || spec.changed.has(id));
      assert.equal(columns.state[i], spec.changed.has(id) ? 'new' : 'old');
      count++;
    }
  }
  assert.equal(count, rows + spec.inserted);
}

async function trial(api, fixture, spec) {
  const path = join(root, 'trial');
  await cp(fixture, path, { recursive: true });
  const storage = new api.FileStorage(path, { syncWrites: false });
  const table = await api.openTable(storage);
  const read = storage.read.bind(storage);
  const io = { reads: 0, bytes: 0, writes: 0 };
  storage.read = async (key, ...args) => {
    const data = await read(key, ...args);
    if (key.endsWith('.parquet')) {io.reads++; io.bytes += data.length;}
    return data;
  };
  const onProgress = event => {if (event.phase === 'writing') {io.writes++;}};
  global.gc?.();
  const before = process.cpuUsage();
  const start = performance.now();
  await table.merge(spec.input, { ...spec.options, onProgress });
  const elapsedMs = performance.now() - start;
  const cpu = process.cpuUsage(before);
  storage.read = read;
  await verify(await api.openTable(storage), spec);
  await rm(path, { recursive: true, force: true });
  return { elapsedMs, cpuMs: (cpu.user + cpu.system) / 1000, ...io };
}

const root = await mkdtemp(join(tmpdir(), 'delta-merge-'));
try {
  for (const deletionVectors of [false, true]) {
    const fixture = join(root, deletionVectors ? 'vectors' : 'copy');
    const { api } = engines[0];
    await api.createTable(new api.FileStorage(fixture, { syncWrites: false }), schema, {
      rows: Array.from({ length: rows }, (_, i) => row(i * 2, 'old')), deletionVectors, maxRowsPerFile: rows,
    });
    const cases = deletionVectors ? ['key-dv', 'sql-dv', 'dense-dv'] : ['insert-only', 'in-range-miss', 'upsert', 'sql-filtered', 'dense'];
    for (const name of cases) {
      const spec = workload(name);
      const samples = Object.fromEntries(engines.map(engine => [engine.name, []]));
      for (let run = -1; run < runs; run++) {
        for (const engine of run % 2 ? engines.toReversed() : engines) {
          const sample = await trial(engine.api, fixture, spec);
          if (run >= 0) {samples[engine.name].push(sample);}
        }
      }
      console.log(JSON.stringify({ name, runtime: process.version, rows, runs, samples }));
    }
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
