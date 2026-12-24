import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, s } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

test('skips files excluded by overwrite predicates', async (t) => {
  class ObservedStorage extends FileStorage {
    reads = new Set();
    async read(key, ...args) {
      if (key.startsWith('part-')) {this.reads.add(key);}
      return super.read(key, ...args);
    }
  }
  const storage = new ObservedStorage(join(await tempDirectory(t, 'delta-overwrite-scan-'), 'table'));
  const table = await createTable(storage, s.struct({ id: s.integer() }), {
    rows: [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }], maxRowsPerFile: 1,
  });
  const expected = new Set(table.files().filter(({ stats }) => JSON.parse(stats).minValues.id >= 3).map(({ path }) => path));
  storage.reads.clear();
  const overwritten = await table.overwrite([{ id: 5 }], { where: 'id >= 3' });
  assert.deepEqual(storage.reads, expected);
  assert.deepEqual((await overwritten.read()).map(({ id }) => id).sort(), [1, 2, 5]);
});

test('writes column vectors for nested schemas and change-enabled tables', async (t) => {
  const path = join(await tempDirectory(t, 'delta-columnar-schema-'), 'table');
  const schema = s.struct({
    id: s.integer(), enabled: s.boolean(), detail: s.struct({ name: s.string() }),
  });
  const table = await createTable(path, schema, {
    changeDataFeed: true,
    columnar: { rowCount: 1, columns: { id: [1], enabled: [true], detail: [{ name: 'one' }] } },
  });
  const appended = await table.append({
    rowCount: 1, columns: { id: new Int32Array([2]), enabled: [false], detail: [{ name: 'two' }] },
  });
  assert.deepEqual(await appended.read(), [
    { id: 1, enabled: true, detail: { name: 'one' } },
    { id: 2, enabled: false, detail: { name: 'two' } },
  ]);
  const overwritten = await appended.overwrite({
    rowCount: 1, columns: { id: [3], enabled: [true], detail: [{ name: 'three' }] },
  });
  assert.deepEqual((await Array.fromAsync(overwritten.changes(2))).map(({ id, _change_type }) => [id, _change_type]).sort(),
    [[1, 'delete'], [2, 'delete'], [3, 'insert']]);
});

test('validates columnar overwrite options like row overwrite options', async (t) => {
  const path = join(await tempDirectory(t, 'delta-columnar-options-'), 'table');
  const table = await createTable(path, s.struct({ id: s.integer() }), { rows: [{ id: 1 }] });
  await assert.rejects(table.overwrite({ rowCount: 1, columns: { id: [2] } }, { partitionBy: ['id'] }),
    /requires a replacement schema/);
  assert.equal((await table.latest()).version, 0n);
});

test('validates static updates even when no rows match and keeps callbacks lazy', async (t) => {
  const path = join(await tempDirectory(t, 'delta-update-validation-'), 'table');
  const table = await createTable(path, s.struct({ id: s.integer() }), { rows: [{ id: 1 }] });
  const where = 'id = 2';
  await assert.rejects(table.update({ where, values: { missing: 2 } }), /Unknown Delta column: missing/);
  await assert.rejects(table.update({ where, values: { id: 'bad' } }), /Column id/);
  await table.update({ where, values: () => assert.fail('unexpected callback') });
  assert.deepEqual(await table.read(), [{ id: 1 }]);
});
