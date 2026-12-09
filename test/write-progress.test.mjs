import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

test('reports completed data files for table writes', async (t) => {
  const storage = new FileStorage(
    join(await tempDirectory(t, 'delta-write-progress-'), 'table'),
  );
  const schema = {
    type: 'struct',
    fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }],
  };
  const table = await createTable(storage, schema, { rows: [] });
  const progress = [];

  await table.append([{ id: 1 }, { id: 2 }, { id: 3 }], {
    maxRowsPerFile: 1,
    onProgress: (update) => progress.push(update),
  });

  assert.deepEqual(progress, [1, 2, 3].map((count) => ({
    operation: 'write',
    phase: 'writing',
    filesProcessed: count,
    rowsProcessed: count,
  })));
});
