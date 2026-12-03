import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage } from '../dist/index.js';

const schema = {
  type: 'struct',
  fields: [
    { name: 'id', type: 'integer', nullable: false, metadata: {} },
    { name: 'region', type: 'string', nullable: true, metadata: {} },
  ],
};

async function storageFor(t, name) {
  const root = await mkdtemp(join(tmpdir(), 'delta-read-columnar-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return new FileStorage(join(root, name));
}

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
    columns: { id: [1, 2, 3], region: ['west', 'east', null] }, length: 3,
  });
  assert.deepEqual(await flat.readColumnar({ columns: ['id'] }), { columns: { id: [1, 2, 3] }, length: 3 });
  assert.deepEqual(await flat.readColumnar({
    columns: ['id'], where: { op: 'gt', column: 'id', value: 1 },
  }), { columns: { id: [2, 3] }, length: 2 });
  assert.deepEqual(await flat.readColumnar({
    columns: ['id'], where: (row) => row.id > 1,
  }), { columns: { id: [2, 3] }, length: 2 });
  assert.deepEqual(await flat.readColumnar({ columns: ['id'], limit: 1 }), { columns: { id: [1] }, length: 1 });

  const partitioned = await createTable(await storageFor(t, 'partitioned'), schema, {
    partitionBy: ['region'],
    rows: [
      { id: 1, region: 'west' },
      { id: 2, region: 'east' },
      { id: 3, region: null },
    ],
  });
  assert.deepEqual(await partitioned.readColumnar({ columns: ['id', 'region'] }), {
    columns: { id: [1, 2, 3], region: ['west', 'east', null] }, length: 3,
  });
  assert.deepEqual(await partitioned.readColumnar({
    columns: ['id'], where: { op: 'is-null', column: 'region' },
  }), { columns: { id: [3] }, length: 1 });

  const empty = await createTable(await storageFor(t, 'empty'), schema, { rows: [] });
  assert.deepEqual(await empty.readColumnar({ columns: ['id'] }), { columns: { id: [] }, length: 0 });

  let tracked = await createTable(await storageFor(t, 'tracked'), schema, { rows: [{ id: 10, region: 'north' }] });
  tracked = await tracked.setProperties({ 'delta.enableRowTracking': 'true' });
  const trackingResult = await tracked.readColumnar({ includeRowTracking: true });
  assert.equal(trackingResult.length, 1);
  assert.equal(trackingResult.columns.id[0], 10);
  assert.equal(trackingResult.columns._metadata[0].row_id, 0n);
  const fallbackEmpty = await empty.readColumnar({ where: 'id > 0' });
  assert.deepEqual(fallbackEmpty, { columns: { id: [], region: [] }, length: 0 });
});
