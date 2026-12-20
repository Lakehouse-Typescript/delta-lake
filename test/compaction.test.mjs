import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { parquetMetadata } from './parquet-utils.mjs';
import { fastCompactionBatch } from '../dist/compaction.js';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

const directory = (t) => tempDirectory(t, 'delta-compaction-');

test('compaction leaves full files and the current version in place', async (t) => {
  const options = { maxRowsPerFile: 2 };
  const rows = Array.from({ length: 8 }, (_, id) => ({ id }));
  const table = await createTable(await directory(t), schema, { rows, ...options });
  const compacted = await table.optimize(options);
  assert.equal(compacted, table);
  assert.deepEqual(compacted.files(), table.files());
  assert.deepEqual(await compacted.read(), rows);
});

test('compaction stages one bounded bin before decoding the next', async (t) => {
  class ObserveStorage extends FileStorage {
    inputFiles = new Set();
    reads = new Set();
    staged = [];

    read(key, range) {
      if (this.inputFiles.has(key)) {this.reads.add(key);}
      return super.read(key, range);
    }

    async create(key, contents) {
      if (this.inputFiles.size && key.endsWith('.parquet')) {this.staged.push(this.reads.size);}
      return super.create(key, contents);
    }
  }
  const storage = new ObserveStorage(await directory(t));
  const rows = Array.from({ length: 6 }, (_, id) => ({ id }));
  const table = await createTable(storage, schema, { rows, maxRowsPerFile: 1 });
  for (const { path } of table.files()) {storage.inputFiles.add(path);}
  const compacted = await table.optimize({ maxRowsPerFile: 2 });
  assert.deepEqual(storage.staged, [2, 4, 6]);
  assert.equal(compacted.version, 1n);
  assert.ok(compacted.files().every((file) => file.dataChange === false));
  assert.deepEqual(await (await compacted.latest()).read(), rows);
});

test('compaction falls back to Parquet counts and copies compatible row groups', async (t) => {
  const path = await directory(t);
  const rows = [{ id: 1 }, { id: 2 }];
  await createTable(path, schema, { rows, maxRowsPerFile: 1 });
  const commit = join(path, '_delta_log', '00000000000000000000.json');
  const actions = (await readFile(commit, 'utf8')).trimEnd().split('\n').map(JSON.parse);
  for (const { add } of actions) {if (add) {delete add.stats;}}
  await writeFile(commit, actions.map(JSON.stringify).join('\n') + '\n');

  const table = await openTable(path);
  const compacted = await table.optimize({ copyRowGroups: true });
  assert.equal(compacted.files().length, 1);
  assert.deepEqual(await compacted.read(), rows);
  const bytes = await readFile(join(path, compacted.files()[0].path));
  assert.deepEqual(parquetMetadata(bytes).row_groups.map(({ num_rows }) => num_rows), [1n, 1n]);

  const [file] = compacted.files();
  await assert.rejects(fastCompactionBatch(compacted._storage, [file], compacted.schema.fields,
    undefined, true, false, 1, {}), /Compaction input exceeds the planned row limit/);

  const nestedSchema = { type: 'struct', fields: [{
    name: 'profile', type: { type: 'struct', fields: [{ name: 'name', type: 'string', nullable: true, metadata: {} }] },
    nullable: true, metadata: {},
  }] };
  const nested = await createTable(await directory(t), nestedSchema, { rows: [
    { profile: { name: 'User01' } }, { profile: { name: 'User17' } },
  ] });
  const [nestedFile] = nested.files();
  await assert.rejects(Array.fromAsync(nested._compactionBatches([[nestedFile]], false, 1)),
    /Compaction input exceeds the planned row limit/);
});
