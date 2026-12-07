import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtemp, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import process from 'node:process';
import { setTimeout } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { createTable, DeltaCommitConflictError, openTable } from '../dist/index.js';

const script = fileURLToPath(import.meta.url);
const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

async function waitFor(path) {
  const deadline = Date.now() + 10_000;
  while (true) {
    try {
      await stat(path);
      return;
    } catch (error) {
      if (error.code !== 'ENOENT' || Date.now() >= deadline) {throw error;}
      await setTimeout(5);
    }
  }
}

async function worker(path, gate, id, retries) {
  const table = await openTable(path);
  await writeFile(`${gate}.${id}`, String(table.version));
  await waitFor(gate);
  try {
    const committed = await table.append([{ id: Number(id) }], { retries: Number(retries) });
    console.log(committed.version.toString());
  } catch (error) {
    if (!(error instanceof DeltaCommitConflictError)) {throw error;}
    console.log('conflict');
  }
}

function start(runtime, args) {
  const flags = runtime === 'deno'
    ? ['run', '--no-check', '--node-modules-dir=manual', '--allow-read', '--allow-write']
    : [];
  const executable = runtime === 'node' ? process.execPath : runtime;
  const child = spawn(executable, [...flags, script, 'worker', ...args], { stdio: ['ignore', 'pipe', 'inherit'] });
  const output = [];
  child.stdout.setEncoding('utf8');
  child.stdout.on('data', (chunk) => output.push(chunk));
  const result = new Promise((resolve, reject) => {
    child.once('error', reject);
    child.once('close', (code) => code === 0 ? resolve(output.join('').trim()) : reject(new Error(`${runtime} child exited with ${code}`)));
  });
  return { child, result };
}

async function race(runtimes, retries) {
  const directory = await mkdtemp(join(tmpdir(), 'delta-runtime-race-'));
  const path = join(directory, 'table');
  const gate = join(directory, 'start');
  const children = [];
  try {
    await createTable(path, schema);
    runtimes.forEach((runtime, index) => children.push(start(runtime, [path, gate, String(index + 1), String(retries)])));
    const writes = Promise.all(children.map(({ result }) => result));
    await Promise.race([writes, Promise.all(runtimes.map((_, index) => waitFor(`${gate}.${index + 1}`)))]);
    await writeFile(gate, '');
    const results = (await writes).sort();
    const table = await openTable(path);
    const rows = (await table.read()).map(({ id }) => id).sort();
    if (!retries) {
      assert.deepEqual(results, ['1', ...Array(runtimes.length - 1).fill('conflict')]);
      assert.equal(table.version, 1n);
      assert.equal(rows.length, 1);
    } else {
      assert.deepEqual(results, runtimes.map((_, index) => String(index + 1)));
      assert.deepEqual(rows, runtimes.map((_, index) => index + 1));
      assert.deepEqual((await table.history()).map(({ version }) => Number(version)), [3, 2, 1, 0]);
    }
    console.log(`${runtimes.join(', ')} with retries=${retries}: ${results.join(', ')}`);
  } finally {
    for (const { child } of children) {child.kill();}
    await Promise.allSettled(children.map(({ result }) => result));
    await rm(directory, { recursive: true, force: true });
  }
}

function runtimeAvailable(runtime) {
  const result = spawnSync(runtime, ['--version'], { stdio: 'ignore' });
  return result.error === undefined && result.status === 0;
}

if (process.argv[2] === 'worker') {await worker(...process.argv.slice(3));}
else {
  const availableRuntimes = ['node', 'bun', 'deno'].filter((runtime) => runtime === 'node' || runtimeAvailable(runtime));
  const runtimes = Array.from({ length: Math.max(3, availableRuntimes.length) }, (_, index) => availableRuntimes[index] ?? 'node');
  await race(runtimes, 0);
  await race(runtimes, 4);
}
