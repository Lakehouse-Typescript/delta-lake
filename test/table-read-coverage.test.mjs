import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = {
  type: 'struct',
  fields: [
    { name: 'id', type: 'integer', nullable: false, metadata: {} },
    { name: 'region', type: 'string', nullable: true, metadata: {} },
  ],
};

const storageFor = async (t, name) => new FileStorage(join(await tempDirectory(t, 'delta-read-columnar-'), name));

test('reads flat and partitioned columns through optimized and fallback paths', async (t) => {
  const flat = await createTable(await storageFor(t, 'flat'), schema, {
    maxRowsPerFile: 2,
    rows: [
      { id: 1, region: 'west' },
      { id: 2, region: 'east' },
      { id: 3, region: null },
    ],
  });
  assert.deepEqual(await flat.readColumnar(), {
    columns: { id: new Int32Array([1, 2, 3]), region: ['west', 'east', null] }, rowCount: 3,
  });
  assert.deepEqual(await flat.readColumnar({ columns: ['id'] }), { columns: { id: new Int32Array([1, 2, 3]) }, rowCount: 3 });
  assert.deepEqual(await flat.readColumnar({
    columns: ['id'], where: { op: 'gt', column: 'id', value: 1 },
  }), { columns: { id: new Int32Array([2, 3]) }, rowCount: 2 });
  assert.deepEqual(await flat.readColumnar({
    columns: ['id'], where: (row) => row.id > 1,
  }), { columns: { id: new Int32Array([2, 3]) }, rowCount: 2 });
  assert.deepEqual(await flat.readColumnar({ columns: ['id'], limit: 1 }), { columns: { id: new Int32Array([1]) }, rowCount: 1 });

  const partitioned = await createTable(await storageFor(t, 'partitioned'), schema, {
    partitionBy: ['region'],
    rows: [
      { id: 1, region: 'west' },
      { id: 2, region: 'east' },
      { id: 3, region: null },
    ],
  });
  assert.deepEqual(await partitioned.readColumnar({ columns: ['id', 'region'] }), {
    columns: { id: new Int32Array([1, 2, 3]), region: ['west', 'east', null] }, rowCount: 3,
  });
  assert.deepEqual(await partitioned.readColumnar({
    columns: ['id'], where: { op: 'is-null', column: 'region' },
  }), { columns: { id: new Int32Array([3]) }, rowCount: 1 });

  const empty = await createTable(await storageFor(t, 'empty'), schema, { rows: [] });
  assert.deepEqual(await empty.readColumnar({ columns: ['id'] }), { columns: { id: new Int32Array() }, rowCount: 0 });

  let tracked = await createTable(await storageFor(t, 'tracked'), schema, { rows: [{ id: 10, region: 'north' }] });
  tracked = await tracked.setProperties({ 'delta.enableRowTracking': 'true' });
  const trackingResult = await tracked.readColumnar({ includeRowTracking: true });
  assert.equal(trackingResult.rowCount, 1);
  assert.equal(trackingResult.columns.id[0], 10);
  assert.equal(trackingResult.columns._metadata[0].row_id, 0n);
  assert.deepEqual(await tracked.read({
    columns: ['id'], includeRowTracking: true, where: (row) => row.id === 10,
  }), [{ id: 10, _metadata: { row_id: 0n, row_commit_version: 1n } }]);
  const fallbackEmpty = await empty.readColumnar({ where: 'id > 0' });
  assert.deepEqual(fallbackEmpty, { columns: { id: new Int32Array(), region: [] }, rowCount: 0 });

  empty._prepareScan = async () => undefined;
  assert.deepEqual(await empty._readFlatColumnar({}), { columns: { id: new Int32Array(), region: [] }, rowCount: 0 });

  const nestedSchema = {
    type: 'struct',
    fields: [schema.fields[0], {
      name: 'profile', type: { type: 'struct', fields: [
        { name: 'name', type: 'string', nullable: true, metadata: {} },
      ] }, nullable: true, metadata: {},
    }],
  };
  const nested = await createTable(await storageFor(t, 'nested'), nestedSchema, {
    rows: [{ id: 1, profile: { name: 'User01' } }],
  });
  assert.deepEqual(await nested.readColumnar(), {
    columns: { id: new Int32Array([1]), profile: [{ name: 'User01' }] }, rowCount: 1,
  });
});

test('covers read limits, SQL projections, progress, collected batches, and corrupt partitions', async (t) => {
  const files = await createTable(await storageFor(t, 'many-files'), schema, {
    maxRowsPerFile: 1,
    rows: [
      { id: 1, region: 'west' }, { id: 2, region: 'east' }, { id: 3, region: 'west' }, { id: 4, region: 'north' },
    ],
  });
  assert.deepEqual(await files.read({ columns: ['id'], where: 'region = \'west\'' }), [{ id: 1 }, { id: 3 }]);
  assert.deepEqual(await files.read({ columns: ['id'], limit: 0 }), []);
  assert.deepEqual(await Array.fromAsync(files.scan({ columns: ['id'], limit: 1 })), [{ id: 1 }]);
  await assert.rejects(files.read({ limit: -1 }), { deltaCode: 'INVALID_ARGUMENT' });
  await assert.rejects(files.readColumnar({ limit: Number.POSITIVE_INFINITY }), { deltaCode: 'INVALID_ARGUMENT' });
  await assert.rejects(files.read({ where: 'id + 1' }), { deltaCode: 'INVALID_ARGUMENT' });

  const progress = [];
  assert.deepEqual(await files.read({ columns: ['id'], onProgress: (event) => progress.push(event) }), [
    { id: 1 }, { id: 2 }, { id: 3 }, { id: 4 },
  ]);
  assert.ok(progress.some(({ filesTotal }) => filesTotal === 4));

  const partitionOnly = await createTable(await storageFor(t, 'partition-only'), schema, {
    partitionBy: ['region'], rows: [{ id: 1, region: 'west' }, { id: 2, region: 'east' }],
  });
  assert.deepEqual(await partitionOnly.readColumnar({ columns: ['region'] }), {
    columns: { region: ['west', 'east'] }, rowCount: 2,
  });
  const firstFile = partitionOnly._state.active.values().next().value;
  firstFile.partitionValues = {};
  await assert.rejects(partitionOnly.readColumnar(), { deltaCode: 'CORRUPT_DATA' });
  await assert.rejects(partitionOnly.read({ columns: ['region'] }), { deltaCode: 'CORRUPT_DATA' });

  const mapped = await createTable(await storageFor(t, 'mapped-columnar'), schema, {
    columnMapping: 'name', rows: [{ id: 1, region: 'west' }, { id: 2, region: 'east' }],
  });
  assert.deepEqual(await mapped.readColumnar({ columns: ['id'] }), { columns: { id: new Int32Array([1, 2]) }, rowCount: 2 });

  let withDeletionVector = await createTable(await storageFor(t, 'deletion-vector-columnar'), schema, {
    deletionVectors: true, rows: [{ id: 1, region: 'west' }, { id: 2, region: 'east' }],
  });
  withDeletionVector = await withDeletionVector.delete({ where: { op: 'eq', column: 'id', value: 1 } });
  assert.ok([...withDeletionVector._state.active.values()].some(({ deletionVector }) => deletionVector));
  assert.deepEqual(await withDeletionVector.readColumnar(), {
    columns: { id: new Int32Array([2]), region: ['east'] }, rowCount: 1,
  });

  const tracked = await createTable(await storageFor(t, 'missing-row-tracking'), schema, { rows: [{ id: 1, region: 'west' }] });
  const trackedTable = await tracked.setProperties({ 'delta.enableRowTracking': 'true' });
  const trackedFile = trackedTable._state.active.values().next().value;
  delete trackedFile.baseRowId;
  delete trackedFile.defaultRowCommitVersion;
  await assert.rejects(trackedTable.read({ includeRowTracking: true }), { deltaCode: 'INVALID_METADATA' });

  const ahead = await tracked.setProperties({ 'delta.enableRowTracking': 'true' });
  const aheadFile = ahead._state.active.values().next().value;
  aheadFile.baseRowId = 0n;
  aheadFile.defaultRowCommitVersion = ahead.version + 1n;
  await assert.rejects(ahead.read({ includeRowTracking: true }), { deltaCode: 'INVALID_METADATA' });
});

test('flushes collected reads when pending file bytes exceed the batch budget', async (t) => {
  const largeSchema = {
    type: 'struct',
    fields: [
      { name: 'id', type: 'integer', nullable: false, metadata: {} },
      { name: 'payload', type: 'string', nullable: false, metadata: {} },
    ],
  };
  const rows = Array.from({ length: 3 }, (_, id) => ({ id,
    payload: randomBytes(750_000).toString('base64'),
  }));
  const table = await createTable(await storageFor(t, 'large-collected'), largeSchema, { maxRowsPerFile: 1, rows });
  const fileSizes = [...table._state.active.values()].map(({ size }) => Number(size));
  assert.equal(fileSizes.length, 3);
  const limit = 2 * 1024 * 1024;
  assert.ok(fileSizes[0] + fileSizes[1] < limit);
  assert.ok(fileSizes.reduce((sum, size) => sum + size, 0) > limit);
  assert.deepEqual(await table.read({ columns: ['id'] }), [{ id: 0 }, { id: 1 }, { id: 2 }]);
});
