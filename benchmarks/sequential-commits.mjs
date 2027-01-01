// Run manually after building. Each line is a separate measurement.
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { listLog } from '../dist/log.js';
import { action, decodeActions } from '../dist/log-actions.js';
import { loadCheckpoint } from '../dist/checkpoint.js';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

for (const interval of [10, 50, 100]) {
  const root = await mkdtemp(join(tmpdir(), 'delta-commit-'));
  let bytes = 0;
  let checkpointReads = 0;
  class MeasuredStorage extends FileStorage {
    async read(key, ...args) {
      const result = await super.read(key, ...args);
      bytes += result.byteLength;
      if (key.endsWith('.checkpoint.parquet')) checkpointReads++;
      return result;
    }
  }
  const storage = new MeasuredStorage(root);
  async function measure(version, operation, run) {
    bytes = checkpointReads = 0;
    const start = performance.now();
    const result = await run();
    const ms = performance.now() - start;
    console.log(JSON.stringify({ interval, version, operation, ms, bytes, checkpointReads }));
    return result;
  }
  try {
    let table = await createTable(storage, schema, { properties: { 'delta.checkpointInterval': String(interval) } });
    for (let i = 1; i <= 1000; i++) {
      table = await measure(i, 'append', () => table.append([{ id: i }]));
      if (i % 100 !== 0) continue;
      await measure(i, 'open', () => openTable(storage));
      const log = await measure(i, 'list', () => listLog(storage));
      const checkpoint = log.checkpoints[0];
      if (checkpoint?.version !== BigInt(i)) throw new Error('Missing checkpoint at ' + i);
      await measure(i, 'decode', () => loadCheckpoint(storage, checkpoint, decodeActions, action));
    }
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}
