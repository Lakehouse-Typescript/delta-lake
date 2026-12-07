import assert from 'node:assert/strict';
import { readFile, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type = 'integer', nullable = false) => ({ name, type, nullable, metadata: {} });
const schema = (...fields) => ({ type: 'struct', fields });
const versionName = (version) => String(version).padStart(20, '0');

const directory = (t) => tempDirectory(t, 'delta-table-coverage-');

test('validates the logical schema of the selected snapshot', async (t) => {
  const path = await directory(t);
  const initial = s.struct({ id: s.long(), labels: s.array(s.string().nullable()) });
  const table = await createTable(path, initial, { columnMapping: 'name', inCommitTimestamps: true, rows: [{ id: 1, labels: ['a', null] }] });
  await table.renameColumn('id', 'eventId');
  const current = s.struct({ labels: s.array(s.string().nullable()), eventId: s.long() });
  assert.deepEqual(await (await openTable(path, { schema: current })).read(), [{ eventId: 1n, labels: ['a', null] }]);
  await assert.rejects(table.latest({ schema: initial }), /schema mismatch.*\["id"\] is missing/);
  assert.equal((await table.latest({ schema: current })).version, 1n);
  assert.equal((await table.atVersion(0n, { schema: initial })).version, 0n);
  const [commit] = await table.history({ limit: 1 });
  assert.equal((await table.atTimestamp(commit.timestamp, { schema: initial })).version, 0n);
  const differentArray = s.struct({ labels: s.array(s.string()), eventId: s.long() });
  await assert.rejects(openTable(path, { schema: differentArray }), /labels.*element has different nullability/);
  await assert.rejects(openTable(path, { schema: s.struct({ eventId: s.long() }) }), /unexpected columns: "labels"/);
});

test('validates write behavior while ignoring generated identity counters', async (t) => {
  const path = await directory(t);
  const id = { ...field('id', 'long'), metadata: {
    'delta.identity.start': 1, 'delta.identity.step': 1, 'delta.identity.allowExplicitInsert': false,
  } };
  const input = schema(id, field('label', 'string'));
  let table = await createTable(path, input, { rows: [{ label: 'one' }] });
  assert.deepEqual(await (await openTable(path, { schema: input })).read(), [{ id: 1n, label: 'one' }]);
  table = await table.setColumnDefault('label', "'generated'");
  await assert.rejects(openTable(path, { schema: input }), /label.*different write behavior/);
  table = await table.append([{}]);
  assert.ok((await table.read()).some(({ id: generatedId, label }) => generatedId === 2n && label === 'generated'));
});

test('rejects an append retry that would return a handle with stale column types', async (t) => {
  const path = await directory(t);
  const initial = s.struct({ id: s.integer() });
  const table = await createTable(path, initial, { columnMapping: 'name' });
  await table.renameColumn('id', 'eventId');
  await assert.rejects(table.append([{ id: 2 }]), { deltaCode: 'COMMIT_CONFLICT', message: /schema changed during the write/ });
  const current = await table.latest({ schema: s.struct({ eventId: s.integer() }) });
  assert.equal(current.version, 1n);
  assert.deepEqual(await (await current.append([{ eventId: 2 }])).read(), [{ eventId: 2 }]);
});

test('supports time travel, history, checkpoints, scans, and transaction idempotency', async (t) => {
  const path = await directory(t);
  const layout = schema(field('id'), field('label', 'string', true));
  let table = await createTable(path, layout, {
    rows: [{ id: 1, label: 'one' }, { id: 2, label: 'two' }],
    maxRowsPerFile: 1,
    inCommitTimestamps: true,
  });
  assert.deepEqual(table.clusteringColumns, []);
  assert.throws(() => table.transactionVersions(''), { deltaCode: 'INVALID_ARGUMENT' });
  assert.deepEqual([...table.transactionVersions('no-match')], []);
  await assert.rejects(table.renameColumn('id', ''), { deltaCode: 'INVALID_ARGUMENT' });
  await assert.rejects(table.vacuumDryRun({ retentionHours: -1 }), /non-negative integer number of hours/);
  assert.equal(table.transactionVersion('missing'), undefined);
  assert.strictEqual(await table.append([]), table);
  assert.deepEqual(await table.read({ columns: ['label'], where: (row) => row.id === 2, limit: 1 }), [{ label: 'two' }]);
  assert.deepEqual(await Array.fromAsync(table.scan({ limit: 1 })), [{ id: 1, label: 'one' }]);
  assert.deepEqual(await table.read({ limit: 0 }), []);

  table = await table.append([{ id: 3, label: 'three' }], { transaction: { appId: 'loader', version: 4 } });
  assert.equal(table.transactionVersion('loader'), 4n);
  assert.deepEqual([...table.transactionVersions('load')], [['loader', 4n]]);
  assert.strictEqual(await table.append([{ id: 99, label: 'ignored' }], { transaction: { appId: 'loader', version: 4 } }), table);
  assert.equal(table.version, 1n);
  assert.deepEqual(await (await table.atVersion(0)).read(), [{ id: 1, label: 'one' }, { id: 2, label: 'two' }]);
  const [latestCommit] = await table.history({ limit: 1 });
  assert.equal((await table.atTimestamp(latestCommit.timestamp)).version, table.version);
  assert.deepEqual((await table.history({ limit: 2 })).map(({ version }) => version), [1n, 0n]);
  assert.match(await table.checkpoint(), /\.checkpoint\.parquet$/);
  assert.equal((await openTable(path, { timestamp: latestCommit.timestamp })).version, table.version);

  await assert.rejects(openTable(path, { version: 0, timestamp: latestCommit.timestamp }), /either a version or a timestamp/);
  await assert.rejects(table.history({ limit: -1 }), /Invalid Delta history limit/);
  await assert.rejects(table.append([{ id: 4, label: 'bad' }], { transaction: { appId: '', version: 1 } }), /transaction appId/);
  await assert.rejects(table.append([{ id: 4, label: 'bad' }], { transaction: { appId: 'loader', version: 1.5 } }), /safe integer or bigint/);
  await assert.rejects(table.append([{ id: 4, label: 'bad' }], { retries: -1 }), /non-negative integer/);
  const tracked = await createTable(join(path, 'tracked'), layout, { rowTracking: true });
  const changeFeed = await tracked.setProperties({ 'delta.enableChangeDataFeed': 'true' });
  assert.ok(changeFeed.protocol.writerFeatures.includes('changeDataFeed'));
});

test('uses the same commit clock for history and timestamp time travel', async (t) => {
  const root = await directory(t);
  const table = await createTable(root, schema(field('id')), { rows: [{ id: 1 }] });
  await table.append([{ id: 2 }]);
  const firstTime = 1_700_000_000_000;
  const secondTime = firstTime + 10_000;
  for (const [version, timestamp, modifiedAt] of [[0, firstTime - 10_000, firstTime], [1, firstTime + 5_000, secondTime]]) {
    const path = join(root, '_delta_log', `${versionName(version)}.json`);
    const actions = (await readFile(path, 'utf8')).trim().split('\n').map(JSON.parse);
    actions.find(({ commitInfo }) => commitInfo).commitInfo.timestamp = timestamp;
    await writeFile(path, `${actions.map(JSON.stringify).join('\n')}\n`);
    await utimes(path, modifiedAt / 1000, modifiedAt / 1000);
  }

  const reopened = await openTable(root);
  const [latest] = await reopened.history({ limit: 1 });
  assert.equal(latest.version, 1n);
  assert.equal(latest.timestamp, secondTime);
  assert.equal((await openTable(root, { timestamp: latest.timestamp })).version, latest.version);
});

test('handles source columnar writes, selected overwrite, schema replacement, merge, and constraints', async (t) => {
  const path = await directory(t);
  const initialSchema = schema(field('id'), field('label', 'string', true));
  let table = await createTable(path, initialSchema, { rows: [{ id: 1, label: 'a' }, { id: 2, label: 'b' }] });
  table = await table.appendColumnar({ rowCount: 1, columns: { id: new Int32Array([3]), label: ['c'] } }, { sourceSchema: initialSchema });
  assert.equal((await table.read()).length, 3);
  await assert.rejects(table.overwrite([{ id: 9, label: 'bad' }], { where: () => false }), /do not satisfy the overwrite predicate/);
  await assert.rejects(table.overwrite([], { where: () => true, dynamicPartitions: true }), /separate write modes/);
  await assert.rejects(table.overwrite([], { partitionBy: ['id'] }), /requires a replacement schema/);
  await assert.rejects(table.overwrite([], { dynamicPartitions: true }), /requires a partitioned table/);

  table = await table.overwrite([{ id: 4, label: 'd' }], { where: (row) => row.id === 2 || row.id === 4 });
  assert.deepEqual((await table.read()).map(({ id }) => id).toSorted(), [1, 3, 4]);
  await assert.rejects(table.overwrite([{ name: 'new', id: 1 }], { schema: schema(field('name', 'string', false)) }), /Unknown Delta column: id/);
  table = await table.overwrite([{ name: 'replacement' }], { schema: schema(field('name', 'string', false)) });
  assert.deepEqual(await table.read(), [{ name: 'replacement' }]);

  const mappedPath = await directory(t);
  const mapped = await createTable(mappedPath, schema(field('id'), field('label', 'string', true)), {
    rows: [{ id: 1, label: 'mapped' }], columnMapping: 'name', rowTracking: true,
  });
  const mappedReplacement = await mapped.overwrite([{ label: 'renamed' }], { schema: schema(field('label', 'string', false)) });
  assert.deepEqual(await mappedReplacement.read(), [{ label: 'renamed' }]);
  assert.equal((await mappedReplacement.read({ includeRowTracking: true }))[0]._metadata.row_id, 1n);

  const mergeTable = await createTable(await directory(t), schema(field('id', 'integer', true), field('group', 'string', true), field('value', 'string', true)), {
    rows: [{ id: 1, group: 'a', value: 'old' }, { id: 2, group: 'b', value: 'keep' }],
  });
  const merged = await mergeTable.merge([
    { id: 1, group: 'a', value: 'new' }, { id: 3, group: 'c', value: 'insert' }, { id: null, group: 'd', value: 'loose' },
  ], { keys: ['id', 'group'] });
  assert.deepEqual((await merged.read()).map(({ id, value }) => [id, value]).toSorted(([left], [right]) => (left ?? 99) - (right ?? 99)), [[1, 'new'], [2, 'keep'], [3, 'insert'], [null, 'loose']]);
  const deleted = await merged.merge([{ id: 1, group: 'a', value: 'ignored' }], { keys: ['id', 'group'], whenMatched: 'delete', whenNotMatched: 'ignore' });
  assert.deepEqual((await deleted.read()).map(({ id }) => id).toSorted((left, right) => (left ?? 99) - (right ?? 99)), [2, 3, null]);
  assert.strictEqual(await deleted.merge([{ id: 2, group: 'b', value: 'x' }], { keys: ['id', 'group'], whenMatched: 'keep', whenNotMatched: 'ignore' }), deleted);
  await assert.rejects(deleted.merge([], { keys: [] }), /at least one key/);
  await assert.rejects(deleted.merge([], { keys: ['id'], whenMatched: 'unknown' }), /Invalid Delta merge policy/);
  await assert.rejects(deleted.merge([{ id: 4, group: 'z' }, { id: 4, group: 'z' }], { keys: ['id', 'group'] }), /multiple source rows/);

  const constrained = await createTable(await directory(t), schema(field('id')), { rows: [{ id: 1 }] });
  const checked = await constrained.addConstraint('positive', 'id > 0');
  await assert.rejects(checked.addConstraint('positive', 'id > 0'), /already exists/);
  await assert.rejects(checked.setColumnDefault('id', 42), /column default SQL expression/);
  assert.equal((await checked.dropConstraint('positive')).metadata.configuration['delta.constraints.positive'], undefined);
  await assert.rejects(checked.dropConstraint('missing'), /Unknown Delta constraint/);
});

test('preserves row tracking through restores, predicate overwrites, and compaction', async (t) => {
  const path = await directory(t);
  let table = await createTable(path, schema(field('id')), {
    rows: [{ id: 1 }, { id: 2 }], maxRowsPerFile: 1, rowTracking: true, inCommitTimestamps: true,
  });
  assert.deepEqual((await table.read({ includeRowTracking: true })).map(({ _metadata }) => _metadata.row_id), [0n, 1n]);
  table = await table.append([{ id: 3 }]);
  table = await table.restore(0);
  assert.deepEqual((await table.read({ includeRowTracking: true })).map(({ _metadata }) => _metadata.row_id), [0n, 1n]);
  table = await table.overwrite([{ id: 9 }], { where: (row) => row.id === 1 || row.id === 9 });
  assert.deepEqual((await table.read({ includeRowTracking: true })).map(({ id, _metadata }) => [id, _metadata.row_id]).toSorted(([left], [right]) => left - right), [[2, 1n], [9, 3n]]);
  assert.deepEqual((await table.read({ includeRowTracking: true, where: { op: 'gt', column: 'id', value: 1 } })).map(({ id }) => id), [2, 9]);
  table = await table.update({ where: { op: 'eq', column: 'id', value: 2 }, values: { id: 20 } });
  assert.deepEqual((await table.read({ includeRowTracking: true })).map(({ id, _metadata }) => [id, _metadata.row_id]).toSorted(([left], [right]) => left - right), [[9, 3n], [20, 1n]]);
  table = await table.optimize();
  assert.deepEqual((await table.read({ includeRowTracking: true })).map(({ _metadata }) => _metadata.row_id).toSorted((left, right) => Number(left - right)), [1n, 3n]);
  assert.deepEqual((await table.history({ limit: 1 })).map(({ version }) => version), [5n]);
});

test('validates materialized row tracking names and walks nested types', async (t) => {
  const invalidPath = await directory(t);
  await assert.rejects(createTable(invalidPath, schema(field('_metadata', 'string', true)), { rowTracking: true }), /conflicts with the _metadata table column/);

  const path = await directory(t);
  await createTable(path, schema(field('id')), { rows: [{ id: 1 }], rowTracking: true });
  const logPath = join(path, '_delta_log', '00000000000000000000.json');
  const editConfiguration = async (edit) => {
    const actions = (await readFile(logPath, 'utf8')).trimEnd().split('\n').map(JSON.parse);
    edit(actions.find(({ metaData }) => metaData).metaData.configuration);
    await writeFile(logPath, actions.map(JSON.stringify).join('\n') + '\n');
  };
  const idColumn = 'delta.rowTracking.materializedRowIdColumnName';
  const commitColumn = 'delta.rowTracking.materializedRowCommitVersionColumnName';
  await editConfiguration((configuration) => { configuration[idColumn] = 'id'; });
  await assert.rejects((await openTable(path)).read({ includeRowTracking: true }), /distinct from table columns/);
  await editConfiguration((configuration) => { configuration[idColumn] = 'same'; configuration[commitColumn] = 'SAME'; });
  await assert.rejects((await openTable(path)).read({ includeRowTracking: true }), /Invalid Delta materialized row-tracking column names/);
  await editConfiguration((configuration) => { configuration['delta.rowTrackingSuspended'] = 'true'; });
  await assert.rejects((await openTable(path)).read({ includeRowTracking: true }), /cannot be enabled while row tracking is suspended/);

  const nested = schema(
    field('record', { type: 'struct', fields: [field('child')] }, true),
    field('items', { type: 'array', elementType: { type: 'struct', fields: [field('element')] }, containsNull: true }, true),
    field('lookup', { type: 'map', keyType: 'string', valueType: { type: 'struct', fields: [field('value')] }, valueContainsNull: true }, true),
  );
  const nestedTable = await createTable(await directory(t), nested, { rowTracking: true });
  assert.ok(nestedTable.protocol.writerFeatures.includes('rowTracking'));
});
