import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, DeltaCommitConflictError, FileStorage, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

async function conflictingTable(t) {
  const local = new FileStorage(await tempDirectory(t, 'delta-optimize-retry-'));
  await createTable(local, schema, { rows: [{ id: 1 }, { id: 2 }], maxRowsPerFile: 1 });
  let conflict = true;
  const storage = {
    list: (...args) => local.list(...args),
    read: (...args) => local.read(...args),
    remove: (...args) => local.remove(...args),
    async create(key, contents) {
      if (conflict && /^_delta_log\/\d{20}\.json$/.test(key)) {
        conflict = false;
        await (await openTable(local)).append([{ id: 3 }], { retries: 0 });
      }
      return local.create(key, contents);
    },
  };
  return { table: await openTable(storage), local };
}

test('optimize replans after a concurrent append', async (t) => {
  const { table, local } = await conflictingTable(t);
  const optimized = await table.optimize({ maxRowsPerFile: 100 });
  assert.equal(optimized.version, 2n);
  assert.deepEqual((await optimized.read()).sort((a, b) => a.id - b.id), [{ id: 1 }, { id: 2 }, { id: 3 }]);
  assert.equal((await openTable(local)).version, 2n);
});

test('optimize can return the first conflict', async (t) => {
  const { table, local } = await conflictingTable(t);
  await assert.rejects(table.optimize({ retries: 0 }), DeltaCommitConflictError);
  assert.equal((await openTable(local)).version, 1n);
});
