import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';
import { createTable } from '../dist/index.js';

test('parity worker passes history options to the table API', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'delta-parity-adapter-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  const table = await createTable(path, {
    type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }],
  });
  await table.append([{ id: 1 }]);

  const worker = fileURLToPath(new URL('../parity/typescript.mjs', import.meta.url));
  const result = spawnSync(process.execPath, [worker], {
    input: JSON.stringify({ op: 'history', path, limit: 1 }) + '\n',
    encoding: 'utf8', timeout: 10_000,
  });
  assert.equal(result.status, 0, result.stderr || result.error?.message);
  const response = JSON.parse(result.stdout.trim());
  assert.equal(response.ok, true, response.message);
  assert.deepEqual(response.value, [[1, 'WRITE']]);
});
