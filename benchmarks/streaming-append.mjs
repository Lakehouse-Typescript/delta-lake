import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, openTable } from '../dist/index.js';

const directory = await mkdtemp(join(tmpdir(), 'delta-stream-benchmark-'));
const cities = ['Hà Nội', '東京', 'Berlin', '🌊'];
const schema = { type: 'struct', fields: ['id', 'city', 'ts'].map(name => ({
  name, type: name === 'ts' ? 'integer' : 'string', nullable: false, metadata: {},
})) };
function* batches(start, size, width) {
  for (let offset = 0; offset < size; offset += width) {
    const rowCount = Math.min(width, size - offset);
    const id = Array.from({ length: rowCount }, (_, i) => String(start + offset + i));
    yield { rowCount, columns: { id, city: id.map(key => cities[Number(key) % 4]), ts: new Int32Array(rowCount).fill(1) } };
  }
}
async function verify(table, size) {
  const seen = new Uint8Array(size);
  let count = 0;
  for await (const { columns, rowCount } of table.scanColumnar()) {
    for (let i = 0; i < rowCount; i++) {
      const id = Number(columns.id[i]);
      assert.equal(seen[id], 0);
      seen[id] = 1;
      assert.equal(columns.city[i], cities[id % 4]);
      assert.equal(columns.ts[i], 1);
      count++;
    }
  }
  assert.equal(count, size);
}
try {
  for (const [size, width] of [[1_000_000, 4096], [100_000, 1]]) {
    const table = await createTable(join(directory, String(size)), schema);
    const start = performance.now();
    const written = await table.appendBatches(batches(0, size, width));
    console.log({ size, width, files: written.files().length, ms: Math.round(performance.now() - start), rss: process.memoryUsage().rss });
    assert.equal(written.version, 1n);
    assert.equal(written.files().length, Math.ceil(size / 100_000));
    await verify(written, size);
  }
  const partitions = await createTable(join(directory, 'partitions'), schema, { partitionBy: ['id'] });
  const partitioned = await partitions.appendBatches(batches(0, 10_000, 4096), { maxActivePartitions: 32 });
  assert.equal(partitioned.files().length, 10_000);
  await verify(partitioned, 10_000);
  console.log({ partitions: partitioned.files().length, maxActivePartitions: 32 });
  const path = join(directory, 'race');
  await createTable(path, schema);
  const handles = await Promise.all(Array.from({ length: 32 }, () => openTable(path)));
  let retries = 0;
  const results = await Promise.allSettled(handles.map((table, i) =>
    table.appendBatches(batches(i * 100, 100, 25), { onRetry: () => retries++ })));
  const failures = results.filter(r => r.status === 'rejected');
  console.log({ writers: handles.length, failures: failures.length, retries });
  if (failures.length) {throw failures[0].reason;}
  await verify(await openTable(path), 3200);
} finally { await rm(directory, { recursive: true, force: true }); }
