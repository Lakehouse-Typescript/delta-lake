import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { createTable, openTable, s } from '../dist/index.js';
import { FileStorage } from '../dist/fs-storage.js';

const commits = Number(process.env.COMMITS ?? 200);
const files = Number(process.env.FILES ?? 200);
const runs = Number(process.env.RUNS ?? 5);
for (const [name, value] of Object.entries({ commits, files, runs })) {
  if (!Number.isSafeInteger(value) || value < 1 || value > 10_000) {
    throw new Error(`${name} must be an integer between 1 and 10000`);
  }
}

const directory = await mkdtemp(join(tmpdir(), 'delta-history-scan-'));
let filesystemCalls;
let jsonDecodes;
const parseJson = JSON.parse;
JSON.parse = function (value, ...args) {
  if (jsonDecodes) {
    jsonDecodes.total++;
    if (typeof value === 'string' && /^\s*\{\s*"(?:commitInfo|metaData|protocol|add|remove|txn|domainMetadata|cdc|sidecar|checkpointMetadata)"\s*:/u.test(value)) {
      jsonDecodes.deltaActions++;
    }
  }
  return Reflect.apply(parseJson, this, [value, ...args]);
};
for (const operation of ['open', 'lstat', 'stat', 'readdir']) {
  const original = fs.promises[operation];
  fs.promises[operation] = (...args) => {
    if (filesystemCalls) {
      filesystemCalls[operation] = (filesystemCalls[operation] ?? 0) + 1;
    }
    return original(...args);
  };
}
syncBuiltinESMExports();

try {
  const path = join(directory, 'table');
  await createTable(path, s.struct({ id: s.integer() }), {
    rows: Array.from({ length: files }, (_, id) => ({ id })),
    maxRowsPerFile: 1,
    syncWrites: false,
  });
  // Add metadata-only commits so fixture creation stays separate from the measurements.
  for (let start = 1; start < commits; start += 16) {
    await Promise.all(Array.from({ length: Math.min(16, commits - start) }, (_, index) => {
      const version = start + index;
      const name = String(version).padStart(20, '0');
      return writeFile(join(path, '_delta_log', `${name}.json`),
        JSON.stringify({ commitInfo: { timestamp: Date.now(), operation: 'WRITE' } }) + '\n');
    }));
  }

  const local = new FileStorage(path, { syncWrites: false });
  let calls = {};
  const count = (kind) => { calls[kind] = (calls[kind] ?? 0) + 1; };
  const storage = {
    list: (...args) => { count('list'); return local.list(...args); },
    listWithModificationTimes: (...args) => { count('listWithModificationTimes'); return local.listWithModificationTimes(...args); },
    listFrom: (...args) => { count('listFrom'); return local.listFrom(...args); },
    read: (key, ...args) => { count(key.startsWith('_delta_log/') ? 'logRead' : 'dataRead'); return local.read(key, ...args); },
    stat: (...args) => { count('stat'); return local.stat(...args); },
  };
  const table = await openTable(storage);
  const expectedIds = Array.from({ length: files }, (_, id) => id);
  const rows = await table.read();
  const columnar = await table.readColumnar();
  const sortIds = (ids) => [...ids].sort((a, b) => a - b);
  assert.deepEqual(sortIds(rows.map(({ id }) => id)), expectedIds);
  assert.equal(columnar.rowCount, files);
  assert.deepEqual(sortIds(columnar.columns.id), expectedIds);
  const cases = {
    history1: () => table.history({ limit: 1 }),
    history20: () => table.history({ limit: 20 }),
    historyAll: () => table.history(),
    scan: () => table.read(),
    scanColumnar: () => table.readColumnar(),
  };
  const report = {};
  for (const [name, operation] of Object.entries(cases)) {
    await operation();
    const samples = [];
    for (let run = 0; run < runs; run += 1) {
      calls = {};
      filesystemCalls = {};
      jsonDecodes = { total: 0, deltaActions: 0 };
      const heapBefore = process.memoryUsage().heapUsed;
      const cpuBefore = process.cpuUsage();
      const start = performance.now();
      const result = await operation();
      const ms = +(performance.now() - start).toFixed(3);
      const cpu = process.cpuUsage(cpuBefore);
      const heapDeltaBytes = process.memoryUsage().heapUsed - heapBefore;
      const rowCount = Array.isArray(result) ? result.length : result.rowCount;
      samples.push({ ms, rows: rowCount, calls, filesystemCalls, jsonDecodes, cpuMicros: cpu, heapDeltaBytes });
      filesystemCalls = undefined;
      jsonDecodes = undefined;
    }
    report[name] = samples;
  }
  console.log(JSON.stringify({ commits, files, runs, samples: report }, null, 2));
} finally {
  await rm(directory, { recursive: true, force: true });
}
