import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { json } from '../dist/protocol.js';
import { readDataRows, writeDataRows } from '../dist/parquet.js';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

async function directory(t) {
  const root = await mkdtemp(join(tmpdir(), 'delta-row-tracking-validation-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

const logPath = (root) => join(root, '_delta_log', '00000000000000000000.json');
const readActions = async (path) => (await readFile(path, 'utf8')).trimEnd().split('\n').map(JSON.parse);
const writeActions = (path, actions) => writeFile(path, actions.map(JSON.stringify).join('\n') + '\n');

test('rejects incomplete, future, overlapping, and invalid row tracking metadata', async (t) => {
  const root = await directory(t);
  await createTable(root, schema, { rows: [{ id: 1 }, { id: 2 }], rowTracking: true, maxRowsPerFile: 1 });
  const path = logPath(root);
  const original = await readActions(path);
  const scenarios = [
    ['incomplete file metadata', (actions) => { delete actions.find(({ add }) => add).add.defaultRowCommitVersion; }, /metadata is incomplete/],
    ['future commit version', (actions) => { actions.find(({ add }) => add).add.defaultRowCommitVersion = 1; }, /exceeds the snapshot version/],
    ['invalid base row ID', (actions) => { actions.find(({ add }) => add).add.baseRowId = 'invalid'; }, /Invalid Delta row tracking baseRowId/],
    ['overlapping file IDs', (actions) => {
      const files = actions.flatMap(({ add }) => add ? [add] : []);
      files[1].baseRowId = files[0].baseRowId;
    }, /ranges overlap/],
    ['invalid high water mark shape', (actions) => {
      const domain = actions.find(({ domainMetadata }) => domainMetadata?.domain === 'delta.rowTracking').domainMetadata;
      domain.configuration = '{"unexpected":1}';
    }, /Invalid Delta row ID high-water mark/],
    ['high water mark below existing rows', (actions) => {
      const domain = actions.find(({ domainMetadata }) => domainMetadata?.domain === 'delta.rowTracking').domainMetadata;
      domain.configuration = '{"rowIdHighWaterMark":-1}';
    }, /does not cover active file row IDs/],
    ['high water mark below the valid range', (actions) => {
      const domain = actions.find(({ domainMetadata }) => domainMetadata?.domain === 'delta.rowTracking').domainMetadata;
      domain.configuration = '{"rowIdHighWaterMark":-2}';
    }, /Invalid Delta row ID high-water mark/],
  ];

  for (const [, edit, message] of scenarios) {
    const actions = structuredClone(original);
    edit(actions);
    await writeActions(path, actions);
    await assert.rejects(openTable(root).then((table) => table.read({ includeRowTracking: true })), message);
  }
});

test('rejects a future tracking commit version during a legacy backfill plan', async (t) => {
  const root = await directory(t);
  await createTable(root, schema, { rows: [{ id: 1 }] });
  const actions = await readActions(logPath(root));
  actions.find(({ add }) => add).add.defaultRowCommitVersion = 2;
  await writeActions(logPath(root), actions);
  const legacy = await openTable(root);
  await assert.rejects(legacy.setProperties({ 'delta.enableRowTracking': 'enabled' }), /Invalid Delta boolean property/);
  await assert.rejects(legacy.setProperties({ 'delta.enableRowTracking': 'true' }), /exceeds the snapshot version/);
});

test('rejects a row ID range that would overflow during backfill', async (t) => {
  const root = await directory(t);
  await createTable(root, schema, { rows: [{ id: 1 }, { id: 2 }] });
  const actions = await readActions(logPath(root));
  actions.find(({ add }) => add).add.baseRowId = 9_223_372_036_854_775_807n;
  await writeFile(logPath(root), actions.map(json).join('\n') + '\n');
  await assert.rejects((await openTable(root)).setProperties({ 'delta.enableRowTracking': 'true' }), /Delta row IDs are exhausted/);
});

test('rechecks stored row ID ranges when tracking is re-enabled', async (t) => {
  const root = await directory(t);
  const tracked = await createTable(root, schema, { rows: [{ id: 1 }], rowTracking: true });
  await tracked.setProperties({ 'delta.enableRowTracking': 'false' });
  const path = logPath(root);
  const actions = await readActions(path);
  const domain = actions.find(({ domainMetadata }) => domainMetadata?.domain === 'delta.rowTracking').domainMetadata;
  domain.configuration = '{"rowIdHighWaterMark":-1}';
  await writeActions(path, actions);
  await assert.rejects((await openTable(root)).setProperties({ 'delta.enableRowTracking': 'true' }), /high-water mark does not cover existing file row IDs/);
});

test('rejects a future materialized row commit version during a tracked scan', async (t) => {
  const root = await directory(t);
  const storage = new FileStorage(root);
  let table = await createTable(storage, schema, { rows: [{ id: 1 }, { id: 2 }], rowTracking: true, maxRowsPerFile: 1 });
  table = await table.optimize();
  const file = table.files()[0];
  const idName = table.metadata.configuration['delta.rowTracking.materializedRowIdColumnName'];
  const versionName = table.metadata.configuration['delta.rowTracking.materializedRowCommitVersionColumnName'];
  const fields = [
    ...schema.fields,
    { name: idName, type: 'long', nullable: true, metadata: {} },
    { name: versionName, type: 'long', nullable: true, metadata: {} },
  ];
  const rows = await Array.fromAsync(readDataRows(storage, file, fields, [], 'none'));
  assert.equal(rows.length, 2);
  rows[0][versionName] = table.version + 1n;
  const bytes = writeDataRows(rows, fields, 'none').bytes;
  await storage.remove(file.path);
  assert.equal(await storage.create(file.path, bytes), true);

  const commit = join(root, '_delta_log', `${String(table.version).padStart(20, '0')}.json`);
  const actions = await readActions(commit);
  actions.find(({ add }) => add?.path === file.path).add.size = bytes.length;
  await writeActions(commit, actions);
  await assert.rejects((await openTable(root)).read({ includeRowTracking: true }), /row commit version exceeds the snapshot version/);
});

test('validates configured materialized tracking columns against each other and the table schema', async (t) => {
  await assert.rejects(createTable(await directory(t), {
    type: 'struct', fields: [...schema.fields, { name: '_metadata', type: 'string', nullable: true, metadata: {} }],
  }, { rowTracking: true }), /conflicts with the _metadata table column/);

  const idKey = 'delta.rowTracking.materializedRowIdColumnName';
  const versionKey = 'delta.rowTracking.materializedRowCommitVersionColumnName';
  const invalidConfigurations = [
    [(configuration) => { configuration[idKey] = configuration[versionKey].toUpperCase(); }, /Invalid Delta materialized row-tracking column names/],
    [(configuration) => { configuration[idKey] = ''; }, /Invalid Delta materialized row-tracking column names/],
    [(configuration) => { configuration[idKey] = 'id'; }, /distinct from table columns/],
  ];
  for (const [edit, message] of invalidConfigurations) {
    const root = await directory(t);
    await createTable(root, schema, { rowTracking: true });
    const actions = await readActions(logPath(root));
    edit(actions.find(({ metaData }) => metaData).metaData.configuration);
    await writeActions(logPath(root), actions);
    await assert.rejects((await openTable(root)).read({ includeRowTracking: true }), message);
  }
});

test('requires the row tracking feature for suspension and materialized columns', async (t) => {
  const suspendedRoot = await directory(t);
  await createTable(suspendedRoot, schema);
  const suspendedActions = await readActions(logPath(suspendedRoot));
  suspendedActions.find(({ metaData }) => metaData).metaData.configuration['delta.rowTrackingSuspended'] = 'true';
  await writeActions(logPath(suspendedRoot), suspendedActions);
  await assert.rejects((await openTable(suspendedRoot)).read({ includeRowTracking: true }),
    /row tracking requires the rowTracking writer feature/);

  const materializedRoot = await directory(t);
  await createTable(materializedRoot, schema);
  const materializedActions = await readActions(logPath(materializedRoot));
  const configuration = materializedActions.find(({ metaData }) => metaData).metaData.configuration;
  configuration['delta.rowTracking.materializedRowIdColumnName'] = '_row_id';
  configuration['delta.rowTracking.materializedRowCommitVersionColumnName'] = '_row_commit_version';
  await writeActions(logPath(materializedRoot), materializedActions);
  await assert.rejects((await openTable(materializedRoot)).append([{ id: 1 }]),
    /Row tracking metadata requires the Delta row-tracking writer feature/);
});

test('validates row tracking ranges on zero-row data files without advancing the high water mark', async (t) => {
  const root = await directory(t);
  const storage = new FileStorage(root);
  await createTable(storage, schema, { rowTracking: true });
  const bytes = writeDataRows([], schema.fields, 'none').bytes;
  assert.equal(await storage.create('empty.parquet', bytes), true);
  const actions = await readActions(logPath(root));
  actions.push({ add: {
    path: 'empty.parquet', size: bytes.length, modificationTime: 1, dataChange: false, partitionValues: {},
    baseRowId: 0, defaultRowCommitVersion: 0,
    stats: json({ numRecords: 0, nullCount: { id: 0 }, minValues: {}, maxValues: {} }),
  } });
  await writeActions(logPath(root), actions);
  const table = await openTable(root);
  assert.deepEqual(await table.read({ includeRowTracking: true }), []);
});
