import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable } from '../dist/index.js';
import { json } from '../dist/protocol.js';
import { tempDirectory } from './temp-directory.mjs';
import { editJsonLines } from './edit-json-lines.mjs';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };
const versionName = (version) => String(version).padStart(20, '0');

const directory = (t) => tempDirectory(t, 'delta-table-boundary-');

const editCommit = (root, version, edit) =>
  editJsonLines(join(root, '_delta_log', `${versionName(version)}.json`), edit, { trimEnd: true, stringify: json });

test('loads history without commit info and expires retained transaction IDs', async (t) => {
  const root = await directory(t);
  let table = await createTable(root, schema);
  table = await table.append([], { transaction: { appId: 'loader', version: 1 } });
  assert.equal(table.transactionVersion('loader'), 1n);
  await editCommit(root, table.version, (actions) => {
    const index = actions.findIndex(({ commitInfo }) => commitInfo);
    actions.splice(index, 1);
  });
  const reopened = await openTable(root);
  const history = await reopened.history({ limit: 1 });
  assert.deepEqual(history[0], { version: 1n });

  const expired = await reopened.setProperties({ 'delta.setTransactionRetentionDuration': 'interval 0 seconds' });
  assert.equal(expired.transactionVersion('loader'), undefined);
  const retried = await expired.append([], { transaction: { appId: 'loader', version: 1 } });
  assert.ok(retried.version > expired.version);
  assert.equal(retried.transactionVersion('loader'), undefined);
});

test('backfills row tracking by counting files without stats and detects exhausted ranges', async (t) => {
  const root = await directory(t);
  const legacy = await createTable(root, schema, { rows: [{ id: 1 }, { id: 2 }] });
  await editCommit(root, 0, (actions) => { delete actions.find(({ add }) => add).add.stats; });
  const tracked = await (await openTable(root)).setProperties({ 'delta.enableRowTracking': 'true' });
  assert.deepEqual((await tracked.read({ includeRowTracking: true })).map(({ _metadata }) => _metadata.row_id), [0n, 1n]);

  const overflowRoot = await directory(t);
  const overflow = await createTable(overflowRoot, schema, { rows: [{ id: 1 }, { id: 2 }], rowTracking: true });
  await editCommit(overflowRoot, 0, (actions) => {
    const add = actions.find(({ add }) => add).add;
    add.baseRowId = 9_223_372_036_854_775_807n;
    const domain = actions.find(({ domainMetadata }) => domainMetadata?.domain === 'delta.rowTracking').domainMetadata;
    domain.configuration = '{"rowIdHighWaterMark":9223372036854775807}';
  });
  await assert.rejects((await openTable(overflowRoot)).read({ includeRowTracking: true }), /row IDs are exhausted/);
  assert.equal(legacy.files().length, 1);
  assert.equal(overflow.files().length, 1);
});

test('keeps append-only tables read-only for row rewrites', async (t) => {
  const table = await createTable(await directory(t), schema, { appendOnly: true, rows: [{ id: 1 }] });
  await assert.rejects(table.delete({ where: () => true }), /append-only/);
  await assert.rejects(table.update({ where: () => true, values: { id: 2 } }), /append-only/);
  await assert.rejects(table.overwrite([]), /append-only/);
  for (const whenMatched of ['update', 'delete']) {
    await assert.rejects(table.merge([{ id: 1 }], { keys: ['id'], whenMatched }), /append-only/);
  }
  const merged = await table.merge([{ id: 1 }, { id: 3 }], { keys: ['id'], whenMatched: 'keep' });
  assert.deepEqual(await merged.read(), [{ id: 1 }, { id: 3 }]);
  const appended = await merged.append([{ id: 2 }]);
  assert.deepEqual(await appended.read(), [{ id: 1 }, { id: 3 }, { id: 2 }]);
});

test('refreshes stale append snapshots and keeps empty rewrites as no-ops', async (t) => {
  const root = await directory(t);
  const current = await createTable(root, schema, { rows: [{ id: 1 }] });
  const stale = await openTable(root);
  await current.append([{ id: 2 }]);
  const refreshed = await stale.append([{ id: 3 }]);
  assert.equal(refreshed.version, 2n);
  assert.deepEqual((await refreshed.read()).map(({ id }) => id), [1, 2, 3]);

  assert.strictEqual(await refreshed.delete({ where: { op: 'eq', column: 'id', value: 99 } }), refreshed);
  assert.strictEqual(await refreshed.update({ where: { op: 'eq', column: 'id', value: 99 }, values: { id: 100 } }), refreshed);
  assert.strictEqual(await refreshed.merge([], { keys: ['id'] }), refreshed);

  const empty = await createTable(await directory(t), schema);
  assert.strictEqual(await empty.optimize(), empty);
  await assert.rejects(empty.optimize({ maxRowsPerFile: 0 }), /positive safe integer/);
  await assert.rejects(refreshed.restore(refreshed.version), /older than the current snapshot/);
});

test('merges source rows without keys as unmatched inserts', async (t) => {
  const nullableSchema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: true, metadata: {} }] };
  const table = await createTable(await directory(t), nullableSchema, { rows: [{ id: 1 }] });
  const merged = await table.merge([{ id: null }], { keys: ['id'], whenNotMatched: 'insert' });
  assert.deepEqual(await merged.read(), [{ id: 1 }, { id: null }]);
});

test('creates Variant shredding metadata and refuses to replace an existing table', async (t) => {
  const root = await directory(t);
  const variantSchema = { type: 'struct', fields: [
    { name: 'id', type: 'integer', nullable: false, metadata: {} },
    { name: 'payload', type: 'variant', nullable: true, metadata: {} },
  ] };
  const table = await createTable(root, variantSchema, {
    rows: [{ id: 1, payload: { kind: 'plain', score: 1 } }], variantShredding: true,
  });
  assert.ok(table.protocol.readerFeatures.includes('variantShredding'));
  assert.ok(table.protocol.writerFeatures.includes('variantShredding'));
  assert.deepEqual(await table.read(), [{ id: 1, payload: { kind: 'plain', score: 1 } }]);
  await assert.rejects(createTable(root, variantSchema), /already exists/);
});

test('walks array and map types while binding a nested table schema invariant', async (t) => {
  const invariant = JSON.stringify({ expression: { expression: 'id > 0' } });
  const mapType = { type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: true };
  const invariantSchema = { type: 'struct', fields: [
    { name: 'items', type: { type: 'array', elementType: mapType, containsNull: true }, nullable: true, metadata: {} },
    { name: 'id', type: 'integer', nullable: false, metadata: { 'delta.invariants': invariant } },
  ] };
  const table = await createTable(await directory(t), invariantSchema, {
    rows: [{ items: [new Map([['one', 1]])], id: 1 }],
  });
  assert.ok(await table.protocol.minWriterVersion >= 2);
  await assert.rejects(table.append([{ items: [], id: 0 }]), /CHECK constraint failed/);
});

test('refuses to restore a different table identity or a newer reader protocol', async (t) => {
  const identityRoot = await directory(t);
  const identityTable = await (await createTable(identityRoot, schema, { rows: [{ id: 1 }] })).append([{ id: 2 }]);
  await editCommit(identityRoot, 0, (actions) => {
    actions.find(({ metaData }) => metaData).metaData.id = 'another-table';
  });
  await assert.rejects(identityTable.restore(0), /Cannot restore a different Delta table/);

  const protocolRoot = await directory(t);
  const protocolTable = await (await createTable(protocolRoot, schema, { rows: [{ id: 1 }] })).append([{ id: 2 }]);
  await editCommit(protocolRoot, 0, (actions) => {
    const protocol = actions.find(({ protocol }) => protocol).protocol;
    protocol.minReaderVersion = 2;
  });
  await assert.rejects(protocolTable.restore(0), /cannot read the restored snapshot/);
});

test('preserves identity high-water marks when replacement schemas omit them', async (t) => {
  const identityField = {
    name: 'id', type: 'long', nullable: false, metadata: {
      'delta.identity.start': 10, 'delta.identity.step': 2, 'delta.identity.allowExplicitInsert': false,
    },
  };
  const identitySchema = { type: 'struct', fields: [identityField] };
  const empty = await createTable(await directory(t), identitySchema);
  const emptyReplacement = await empty.overwrite([], { schema: structuredClone(empty.schema) });
  assert.equal(emptyReplacement.schema.fields[0].metadata['delta.identity.highWaterMark'], undefined);

  const populated = await createTable(await directory(t), identitySchema, { rows: [{}] });
  const replacement = structuredClone(populated.schema);
  delete replacement.fields[0].metadata['delta.identity.highWaterMark'];
  const preserved = await populated.overwrite([{}], { schema: replacement });
  assert.equal(preserved.schema.fields[0].metadata['delta.identity.highWaterMark'], 12);
  assert.deepEqual(await preserved.read(), [{ id: 12n }]);
});

test('uses functional update patches and validates columnar source names', async (t) => {
  const tableSchema = { type: 'struct', fields: [
    { name: 'id', type: 'integer', nullable: false, metadata: {} },
  ] };
  const table = await createTable(await directory(t), tableSchema, { rows: [{ id: 1 }] });
  const updated = await table.update({ where: { op: 'eq', column: 'id', value: 1 }, values: (row) => ({ id: row.id + 1 }) });
  assert.deepEqual(await updated.read(), [{ id: 2 }]);
  await assert.rejects(updated.append({ rowCount: 1, columns: { other: [3] } }, {
    sourceSchema: tableSchema,
  }), /Unknown Delta source column/);

  const cdf = await createTable(await directory(t), tableSchema, { changeDataFeed: true, rows: [{ id: 1 }] });
  const replaced = await cdf.overwrite({ rowCount: 1, columns: { id: [2] } });
  assert.deepEqual((await Array.fromAsync(replaced.changes(1))).map(({ id, _change_type }) => [id, _change_type]),
    [[1, 'delete'], [2, 'insert']]);
});


test('prunes safely with Spark float stats after widening to double', async (t) => {
  const root = await directory(t);
  const floatSchema = {
    type: 'struct', fields: [{ name: 'v', type: 'float', nullable: false, metadata: {} }],
  };
  let table = await createTable(root, floatSchema, { rows: [{ v: 0.1 }] });
  await editCommit(root, 0, (actions) => {
    actions.find(({ add }) => add).add.stats =
      '{"numRecords":1,"minValues":{"v":0.1},"maxValues":{"v":0.1},"nullCount":{"v":0}}';
  });
  table = await openTable(root);
  table = await table.setProperties({ 'delta.enableTypeWidening': 'true' });
  table = await table.widenColumn('v', 'double');
  table = await table.append([{ v: 0.1 }]);
  assert.deepEqual(await table.read({ where: 'v > 0.1' }), [{ v: Math.fround(0.1) }]);
  assert.deepEqual(await table.read({ where: 'v = 0.1' }), [{ v: 0.1 }]);
});
