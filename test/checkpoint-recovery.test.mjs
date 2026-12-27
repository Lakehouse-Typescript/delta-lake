import assert from 'node:assert/strict';
import { copyFile, readFile, rm, utimes } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from '../dist/index.js';
import { editJsonLines } from './edit-json-lines.mjs';
import { tempDirectory } from './temp-directory.mjs';

const layout = s.struct({ id: s.integer() });
const commit = (root, version) => join(root, '_delta_log', `${String(version).padStart(20, '0')}.json`);

test('a mixed V2 checkpoint cannot leak future rows into time travel or anchor log cleanup', async (t) => {
  const root = await tempDirectory(t, 'delta-mixed-checkpoint-');
  const initial = await createTable(root, layout, { rows: [{ id: 1 }], checkpointPolicy: 'v2' });
  const before = await initial.append([{ id: 2 }]);
  const checkpoint = await before.checkpoint({ sidecarMaxRows: 2 });
  const latest = await before.append([{ id: 3 }]);
  const future = (await readFile(commit(root, 2), 'utf8')).trim().split('\n').map(JSON.parse).find(({ add }) => add);
  await editJsonLines(join(root, checkpoint), (rows) => rows.push(future));
  const old = new Date('2000-01-01T00:00:00Z');
  for (const version of [0, 1]) {await utimes(commit(root, version), old, old);}

  assert.deepEqual(await (await latest.atVersion(1)).read(), [{ id: 1 }, { id: 2 }]);
  assert.deepEqual(await latest.metadataCleanupDryRun(), []);
  await rm(commit(root, 0));
  await assert.rejects(latest.atVersion(1), { deltaCode: 'VERSION_ERROR' });
});

test('a malformed checkpoint schema falls back to an earlier checkpoint and the remaining commits', async (t) => {
  const root = await tempDirectory(t, 'delta-checkpoint-schema-');
  const initial = await createTable(root, layout, { rows: [{ id: 1 }], checkpointPolicy: 'v2' });
  await initial.checkpoint({ format: 'classic' });
  const before = await initial.append([{ id: 2 }]);
  const checkpoint = await before.checkpoint();
  const latest = await before.append([{ id: 3 }]);
  await rm(commit(root, 0));
  await editJsonLines(join(root, checkpoint), (rows) => {
    rows.find(({ metaData }) => metaData).metaData.schemaString = '{broken';
  });

  assert.deepEqual(await (await openTable(root)).read(), await latest.read());
  assert.deepEqual(await (await latest.atVersion(1)).read(), await before.read());
});

test('a V2 sidecar containing non-file actions falls back to the complete log', async (t) => {
  const root = await tempDirectory(t, 'delta-checkpoint-sidecar-');
  const initial = await createTable(root, layout, { rows: [{ id: 1 }], checkpointPolicy: 'v2' });
  const classic = await initial.checkpoint({ format: 'classic' });
  const latest = await initial.append([{ id: 2 }]);
  const checkpoint = await latest.checkpoint({ sidecarMaxRows: 2 });
  const actions = (await readFile(join(root, checkpoint), 'utf8')).trim().split('\n').map(JSON.parse);
  const { sidecar } = actions.find(({ sidecar }) => sidecar);
  await copyFile(join(root, classic), join(root, '_delta_log', '_sidecars', sidecar.path));
  await rm(join(root, classic));

  assert.deepEqual(await (await openTable(root)).read(), await latest.read());
});

test('duplicate references to one sidecar cannot hide the remaining files', async (t) => {
  const root = await tempDirectory(t, 'delta-duplicate-sidecar-');
  const table = await createTable(root, layout, {
    rows: [{ id: 1 }, { id: 2 }], checkpointPolicy: 'v2', maxRowsPerFile: 1,
  });
  const checkpoint = await table.checkpoint({ sidecarMaxRows: 1 });
  await editJsonLines(join(root, checkpoint), (rows) => {
    const [first, second] = rows.filter(({ sidecar }) => sidecar);
    second.sidecar.path = `_sidecars/${first.sidecar.path}`;
  });
  assert.deepEqual(await (await openTable(root)).read(), await table.read());
});

test('a later protocol can drop a feature from an older checkpoint', async (t) => {
  const root = await tempDirectory(t, 'delta-checkpoint-features-');
  const initial = await createTable(root, layout, { rows: [{ id: 1 }], checkpointPolicy: 'v2' });
  const checkpoint = await initial.checkpoint();
  const latest = await initial.append([{ id: 2 }]);
  await editJsonLines(join(root, checkpoint), (rows) => {
    const { protocol } = rows.find(({ protocol }) => protocol);
    protocol.readerFeatures.push('futureFeature');
    protocol.writerFeatures.push('futureFeature');
  });
  await rm(commit(root, 0));
  await editJsonLines(commit(root, 1), (rows) => rows.push({ protocol: latest.protocol }));

  await assert.rejects(latest.atVersion(0), { deltaCode: 'UNSUPPORTED_FEATURE' });
  assert.deepEqual(await (await openTable(root)).read(), await latest.read());
});
