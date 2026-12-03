import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable } from '../dist/index.js';
import { clusteringProvider } from '../dist/clustering.js';

const schema = { type: 'struct', fields: [
  { name: 'id', type: 'integer', nullable: false, metadata: {} },
  { name: 'label', type: 'string', nullable: true, metadata: {} },
] };
const versionName = (version) => String(version).padStart(20, '0');

async function directory(t) {
  const root = await mkdtemp(join(tmpdir(), 'delta-clustering-table-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

async function editCommit(root, version, edit) {
  const path = join(root, '_delta_log', `${versionName(version)}.json`);
  const actions = (await readFile(path, 'utf8')).trim().split('\n').map(JSON.parse);
  edit(actions);
  await writeFile(path, `${actions.map(JSON.stringify).join('\n')}\n`);
}

function physicalName(table, logicalName) {
  return table.schema.fields.find(({ name }) => name === logicalName).metadata['delta.columnMapping.physicalName'];
}

test('backfills and changes clustering columns, then optimizes and restores clustered files', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, schema, {
    rows: [{ id: 2, label: 'b' }, { id: 1, label: 'a' }], maxRowsPerFile: 1, columnMapping: 'name',
  });
  const id = physicalName(table, 'id');
  const label = physicalName(table, 'label');

  table = await table.setClusteringColumns(['id']);
  assert.deepEqual(table.clusteringColumns, [['id']]);
  assert.ok(table.protocol.writerFeatures.includes('clustering'));
  assert.deepEqual(table.files().map(({ stats }) => JSON.parse(stats).minValues[id]).toSorted(), [1, 2]);
  assert.strictEqual(await table.setClusteringColumns(['id']), table);

  table = await table.setClusteringColumns(['label']);
  assert.deepEqual(table.clusteringColumns, [['label']]);
  assert.deepEqual(table.files().map(({ stats }) => JSON.parse(stats).minValues[label]).toSorted(), ['a', 'b']);
  const beforeOptimize = await openTable(root);
  assert.deepEqual(beforeOptimize.clusteringColumns, [['label']]);

  table = await table.append([{ id: 3, label: 'c' }, { id: 0, label: 'zero' }], { maxRowsPerFile: 1 });
  await assert.rejects(table.optimize({ copyRowGroups: true }), /cannot be combined with clustering/);
  table = await table.optimize({ maxRowsPerFile: 10 });
  assert.deepEqual((await table.read()).map(({ label }) => label), ['a', 'b', 'c', 'zero']);
  assert.ok(table.files().every(({ clusteringProvider: provider }) => provider === clusteringProvider));

  const optimizedVersion = table.version;
  table = await table.update({ op: 'eq', column: 'id', value: 2 }, { label: 'B' });
  table = await table.restore(optimizedVersion);
  assert.deepEqual((await table.read()).map(({ id: value }) => value), [1, 2, 3, 0]);
  assert.deepEqual(table.files().map(({ stats }) => {
    const values = JSON.parse(stats);
    return [values.minValues[label], values.maxValues[label]];
  }), [['a', 'zero']]);
});

test('creates clustered tables and activates clustering on empty tables', async (t) => {
  const createdRoot = await directory(t);
  const created = await createTable(createdRoot, schema, {
    rows: [{ id: 2, label: 'b' }, { id: 1, label: 'a' }], maxRowsPerFile: 1,
    clusterBy: ['id'], columnMapping: 'name',
  });
  assert.deepEqual(created.clusteringColumns, [['id']]);
  assert.ok(created.protocol.writerFeatures.includes('domainMetadata'));
  const id = physicalName(created, 'id');
  assert.deepEqual(created.files().map(({ stats }) => JSON.parse(stats).minValues[id]).toSorted(), [1, 2]);
  assert.deepEqual((await openTable(createdRoot)).clusteringColumns, [['id']]);

  const empty = await createTable(await directory(t), schema);
  const clusteredEmpty = await empty.setClusteringColumns(['id']);
  assert.deepEqual(clusteredEmpty.clusteringColumns, [['id']]);
  assert.equal(clusteredEmpty.files().length, 0);

  const partitioned = await createTable(await directory(t), schema, { partitionBy: ['label'] });
  await assert.rejects(partitioned.setClusteringColumns(['id']), /cannot be combined with partition columns/);
  await assert.rejects(createTable(await directory(t), schema, {
    partitionBy: ['label'], clusterBy: ['id'],
  }), /cannot be combined with partition columns/);
});

test('opens clustered snapshots when some files omit optional statistics', async (t) => {
  const root = await directory(t);
  const table = await createTable(root, schema, { clusterBy: ['id'], rows: [{ id: 1, label: 'a' }] });
  await table.append([{ id: 2, label: 'b' }]);
  await editCommit(root, 0n, (actions) => {
    actions.find(({ add }) => add).add.stats = JSON.stringify({ numRecords: 1 });
  });

  const latest = await openTable(root);
  assert.deepEqual((await latest.read()).map(({ id }) => id), [1, 2]);
  const historical = await openTable(root, { version: 0 });
  assert.deepEqual(await historical.read(), [{ id: 1, label: 'a' }]);
});

test('recompacts unsorted provider files and skips files from other clustering providers', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, schema, { rows: [{ id: 2, label: 'b' }, { id: 1, label: 'a' }] });
  table = await table.setClusteringColumns(['id']);
  await editCommit(root, 0n, (actions) => {
    actions.find(({ add }) => add).add.clusteringProvider = clusteringProvider;
  });

  table = await openTable(root);
  const compacted = await table.optimize();
  assert.deepEqual((await compacted.read()).map(({ id }) => id), [1, 2]);
  assert.ok(compacted.files().every(({ clusteringProvider: provider }) => provider === clusteringProvider));
  assert.strictEqual(await compacted.optimize(), compacted);

  await editCommit(root, compacted.version, (actions) => {
    const add = actions.find(({ add }) => add)?.add;
    if (add) {add.clusteringProvider = 'another-provider';}
  });
  const foreignProvider = await openTable(root);
  assert.strictEqual(await foreignProvider.optimize(), foreignProvider);
});

test('refreshes stale snapshots when clustering backfill or activation conflicts', async (t) => {
  const backfillRoot = await directory(t);
  await createTable(backfillRoot, schema, { rows: [{ id: 1, label: 'a' }] });
  await editCommit(backfillRoot, 0n, (actions) => { actions.find(({ add }) => add).add.stats = '{}'; });
  const staleBackfill = await openTable(backfillRoot);
  const writer = await openTable(backfillRoot);
  await writer.append([{ id: 2, label: 'b' }]);
  const backfilled = await staleBackfill.setClusteringColumns(['id']);
  assert.deepEqual(backfilled.clusteringColumns, [['id']]);
  assert.equal(backfilled.files().length, 2);
  assert.ok(backfilled.files().every(({ stats }) => JSON.parse(stats).minValues.id !== undefined));

  const activationRoot = await directory(t);
  const staleActivation = await createTable(activationRoot, schema);
  await staleActivation.append([{ id: 3, label: 'c' }]);
  const activated = await staleActivation.setClusteringColumns(['id']);
  assert.deepEqual(activated.clusteringColumns, [['id']]);
  assert.equal(activated.files().length, 1);
});

test('wraps clustering metadata errors when restoring an incompatible snapshot', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, schema, { clusterBy: ['id'], rows: [{ id: 1, label: 'a' }] });
  table = await table.addColumns([{ name: 'extra', type: 'string', nullable: true, metadata: {} }]);
  table = await table.setClusteringColumns(['extra']);
  assert.deepEqual(table.clusteringColumns, [['extra']]);
  await assert.rejects(table.restore(0n), /restored Delta schema is incompatible with the current clustering columns/);
});
