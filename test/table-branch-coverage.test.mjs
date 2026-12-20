import assert from 'node:assert/strict';
import { mkdir, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { openTable as openBrowserTable } from '../dist/browser.js';
import { changeField } from '../dist/writer.js';
import { writeDataRows } from '../dist/parquet.js';
import { tempDirectory } from './temp-directory.mjs';
import { editJsonLines } from './edit-json-lines.mjs';

const field = (name, type = 'integer', nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const schema = (...fields) => ({ type: 'struct', fields });
const versionName = (version) => String(version).padStart(20, '0');

const directory = (t) => tempDirectory(t, 'delta-table-branches-');

const editCommit = (root, version, edit) =>
  editJsonLines(join(root, '_delta_log', `${versionName(version)}.json`), edit);

test('validates table open, projection, history, append, and create options', async (t) => {
  const root = await directory(t);
  const layout = schema(field('id', 'integer', false));
  const table = await createTable(root, layout, { rows: [{ id: 1 }] });
  await assert.rejects(openTable(root, { version: 0, timestamp: Date.now() }), /either a version or a timestamp/);
  await assert.rejects(table.atVersion(-1), /version is outside its valid range/);
  await assert.rejects(table.atTimestamp('not a timestamp'), /Invalid Delta timestamp/);
  const invalidRoot = await directory(t);
  const invalid = await createTable(invalidRoot, layout);
  await writeFile(join(invalidRoot, '_delta_log', '00000000000000000001.json'), '{broken}\n');
  await assert.rejects(invalid.atTimestamp(Date.now()));
  await assert.rejects(openTable(invalidRoot, { timestamp: Date.now() }));
  await assert.rejects(openBrowserTable(new FileStorage(invalidRoot), { timestamp: Date.now() }));

  const unknownFeatureRoot = await directory(t);
  const before = 100_000;
  const timestamped = await createTable(unknownFeatureRoot, layout);
  const firstPath = join(unknownFeatureRoot, '_delta_log', '00000000000000000000.json');
  const secondPath = join(unknownFeatureRoot, '_delta_log', '00000000000000000001.json');
  await utimes(firstPath, before / 1000, before / 1000);
  await writeFile(secondPath, [
    JSON.stringify({ protocol: {
      minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ['futureFeature'], writerFeatures: ['futureFeature'],
    } }),
    JSON.stringify({ commitInfo: { timestamp: before + 10_000 } }),
    '',
  ].join('\n'));
  await utimes(secondPath, (before + 10_000) / 1000, (before + 10_000) / 1000);
  assert.equal((await timestamped.atTimestamp(before + 5_000)).version, 0n);
  assert.equal((await openTable(unknownFeatureRoot, { timestamp: before + 5_000 })).version, 0n);
  assert.equal((await openBrowserTable(new FileStorage(unknownFeatureRoot), { timestamp: before + 5_000 })).version, 0n);
  assert.deepEqual(await Array.fromAsync(timestamped.changesSince(timestamped.version)), []);
  await assert.rejects(table.read({ limit: -1 }), /Invalid Delta row limit/);
  await assert.rejects(table.read({ columns: ['id', 'id'] }), /projection contains duplicates/);
  await assert.rejects(table.read({ columns: ['missing'] }), /Unknown Delta column/);
  await assert.rejects(table.read({ includeRowTracking: true }), /delta.enableRowTracking to be true/);
  await assert.rejects(table.history({ limit: -1 }), /Invalid Delta history limit/);
  assert.deepEqual(await table.read({ limit: 0 }), []);
  assert.deepEqual(await Array.fromAsync(table.scan({ columns: ['id'], where: (row) => row.id === 1, limit: 1 })), [{ id: 1 }]);
  assert.strictEqual(await table.append([]), table);
  await assert.rejects(table.append([{ id: 2 }], { retries: -1 }), /Append retries/);
  await assert.rejects(table.append([], { transaction: { appId: 1, version: 1 } }), /transaction appId/);
  await assert.rejects(table.append([], { transaction: { appId: 'app', version: Number.MAX_SAFE_INTEGER + 1 } }), /safe integer/);
  await assert.rejects(table.append([], { transaction: { appId: 'app', version: 9_223_372_036_854_775_808n } }), /signed 64-bit range/);
  await assert.rejects(table.append([], { transaction: { appId: 'app', version: -9_223_372_036_854_775_809n } }), /signed 64-bit range/);
  const transaction = await table.append([], { transaction: { appId: 'app', version: 2n } });
  assert.equal(transaction.transactionVersion('app'), 2n);
  assert.strictEqual(await transaction.append([{ id: 9 }], { transaction: { appId: 'app', version: 2n } }), transaction);

  const identityTable = await createTable(await directory(t), layout);
  identityTable._sameSnapshot = () => ({
    _state: { ...identityTable._state,
      metadata: { ...identityTable._state.metadata, id: 'replacement-table' } },
  });
  await assert.rejects(identityTable.append([{ id: 1 }]), /identity changed during append/);

  await assert.rejects(createTable(await directory(t), layout, {
    constraints: { Positive: 'id > 0', positive: 'id < 100' },
  }), /Duplicate Delta constraint/);
  await assert.rejects(createTable(await directory(t), layout, { constraints: { '': 'id > 0' } }), /constraint name/);
  await assert.rejects(createTable(await directory(t), layout, { constraints: [] }), { deltaCode: 'INVALID_ARGUMENT' });
  const described = await createTable(await directory(t), layout, { name: 'events', description: 'source table' });
  assert.equal(described.metadata.name, 'events');
  assert.equal(described.metadata.description, 'source table');

  const nested = schema(
    field('items', { type: 'array', elementType: { type: 'struct', fields: [field('value', 'integer', false)] }, containsNull: true }),
    field('lookup', { type: 'map', keyType: 'string', valueType: { type: 'struct', fields: [field('amount', 'long', false)] }, valueContainsNull: true }),
  );
  const constrainedSchema = await createTable(await directory(t), nested, { inCommitTimestamps: true });
  assert.ok(constrainedSchema.protocol.writerFeatures.includes('invariants'));

  const evolving = await createTable(await directory(t), schema(field('id')), { rowTracking: true });
  const evolved = evolving._schemaChange(schema(
    ...evolving.schema.fields,
    field('required', 'integer', false),
    field('sequence', 'long', false, {
      'delta.identity.start': 1, 'delta.identity.step': 1, 'delta.identity.allowExplicitInsert': false,
    }),
  ));
  assert.ok(evolved.protocol.writerFeatures.includes('invariants'));
  assert.ok(evolved.protocol.writerFeatures.includes('identityColumns'));
});

test('covers no-op writes, rewrite metadata, and schema evolution guards', async (t) => {
  const root = await directory(t);
  const layout = schema(field('id', 'integer', false), field('region', 'string'));
  const table = await createTable(root, layout, { rows: [{ id: 1, region: 'west' }], partitionBy: ['region'] });
  assert.strictEqual(await table.delete({ where: { op: 'eq', column: 'id', value: 99 } }), table);
  assert.strictEqual(await table.update({ where: { op: 'eq', column: 'id', value: 99 }, values: { id: 9 } }), table);
  await assert.rejects(table.delete({ where: undefined }), /Expected a Delta delete predicate/);
  await assert.rejects(table.update({ where: undefined, values: { id: 1 } }), /Expected a Delta update predicate/);
  await assert.rejects(table.overwrite([], { where: () => true, dynamicPartitions: true }), /separate write modes/);
  await assert.rejects(table.overwrite([], { partitionBy: ['region'] }), /replacement schema/);
  await assert.rejects(table.optimize({ maxRowsPerFile: 0 }), /positive safe integer/);
  const empty = await createTable(await directory(t), layout);
  assert.strictEqual(await empty.optimize(), empty);
  assert.strictEqual(await table.addColumns([]), table);
  await assert.rejects(table.addColumns([field('required', 'integer', false)]), /must be nullable/);
  await assert.rejects(table.addColumns([field('id')]), /Duplicate Delta column/);
  await assert.rejects(table.renameColumn('id', 'new'), /requires column mapping/);
  await assert.rejects(table.dropColumn('id'), /requires column mapping/);
  await assert.rejects(table.widenColumn('region', 1), /primitive Delta type/);
  await assert.rejects(table.widenColumn('region', 'long'), /partition column type/);
  await assert.rejects(table.setColumnDefault('id', '  '), /column default SQL expression/);
  await assert.rejects(table.addConstraint('', 'id > 0'), /constraint name/);
  const checked = await table.addConstraint('positive', 'id > 0');
  await assert.rejects(checked.addConstraint('POSITIVE', 'id > 0'), /already exists/);
  await assert.rejects(checked.dropConstraint('missing'), /Unknown Delta constraint/);
  assert.strictEqual(await checked.setColumnDefault('id', null), checked);
  assert.strictEqual(await checked.setProperties({}), checked);

  const tracked = await createTable(await directory(t), layout, { rowTracking: true, rows: [{ id: 1, region: 'west' }] });
  const trackedFile = tracked._state.active.values().next().value;
  delete trackedFile.defaultRowCommitVersion;
  await assert.rejects(tracked.delete({ where: { op: 'eq', column: 'id', value: 1 } }), { deltaCode: 'INVALID_METADATA' });

  const mapped = await createTable(await directory(t), layout, { columnMapping: 'name', partitionBy: ['region'] });
  assert.strictEqual(await mapped.renameColumn('id', 'id'), mapped);
  await assert.rejects(mapped.dropColumn('region'), /partition column/);
  await assert.rejects(mapped.widenColumn('id', 'string'), /Cannot widen/);
});

test('enforces fixed write durability and installs reader features through properties', async (t) => {
  const layout = schema(field('id', 'integer', false));
  const bufferedRoot = await directory(t);
  await createTable(new FileStorage(bufferedRoot, { syncWrites: false }), layout);
  const reopened = await openTable(bufferedRoot);
  await assert.rejects(reopened.append([{ id: 1 }]), /requires buffered/);

  const invalidRoot = await directory(t);
  await createTable(invalidRoot, layout);
  await editCommit(invalidRoot, 0, (actions) => {
    actions.find(({ metaData }) => metaData).metaData.configuration['delta-lake-ts.writeDurability'] = 'fast';
  });
  await assert.rejects((await openTable(invalidRoot)).checkpoint(), /Invalid Delta table write durability policy/);

  const propertyTable = await createTable(await directory(t), layout);
  const enabled = await propertyTable.setProperties({ 'delta.enableDeletionVectors': 'true',
    'delta.enableTypeWidening': 'true', 'delta.checkpointPolicy': 'v2' });
  assert.ok(enabled.protocol.readerFeatures.includes('deletionVectors'));
  assert.ok(enabled.protocol.readerFeatures.includes('typeWidening'));
  assert.ok(enabled.protocol.readerFeatures.includes('v2Checkpoint'));
  const materialized = await enabled.setProperties({ 'delta.feature.materializePartitionColumns': 'supported' });
  assert.ok(materialized.protocol.writerFeatures.includes('materializePartitionColumns'));
  const timestamped = await createTable(await directory(t), layout, { inCommitTimestamps: true });
  await assert.rejects(timestamped.setProperties({ 'delta.enableInCommitTimestamps': null }), /removing the table feature/);
  await assert.rejects(timestamped.setProperties({ 'delta-lake-ts.writeDurability': 'synced' }), /fixed at creation/);
  assert.equal((await timestamped.setProperties({ custom: null })).metadata.configuration.custom, undefined);

  const changingWrite = await createTable(await directory(t), layout);
  changingWrite._storage = { syncWrites: true };
  const metadata = changingWrite.metadata;
  metadata.configuration['delta-lake-ts.writeDurability'] = 'synced';
  await assert.rejects(changingWrite._write('TEST', [], {}, {}, { metadata }), /cannot change in a commit/);
});

test('validates change-feed ranges, support, and decoded change types', async (t) => {
  const layout = schema(field('id', 'integer', false));
  const plain = await createTable(await directory(t), layout);
  await assert.rejects(Array.fromAsync(plain.changes(0)), /disabled at version/);
  await assert.rejects(Array.fromAsync(plain.changes(1, 0)), /Invalid Delta change feed version range/);
  await assert.rejects(Array.fromAsync(plain.changes(0, 1)), /Invalid Delta change feed version range/);

  const root = await directory(t);
  const table = await createTable(root, layout, { changeDataFeed: true });
  const appended = await table.append([{ id: 1 }]);
  const cdcPath = '_change_data/invalid-change.parquet';
  await mkdir(join(root, '_change_data'), { recursive: true });
  const bytes = writeDataRows([{ _change_type: 'unexpected', id: 1 }], [changeField, ...layout.fields], 'none').bytes;
  await writeFile(join(root, cdcPath), bytes);
  await editCommit(root, 1, (actions) => actions.push({ cdc: {
    path: cdcPath, size: bytes.length, dataChange: false, partitionValues: {},
  } }));
  await assert.rejects(Array.fromAsync(appended.changes(1)), /Invalid Delta change type/);
  const updated = await appended.append({ rowCount: 1, columns: { id: new Int32Array([2]) } });
  assert.deepEqual(await updated.read(), [{ id: 1 }, { id: 2 }]);
});
