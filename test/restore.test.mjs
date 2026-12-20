import assert from 'node:assert/strict';
import { readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { crc32 } from 'node:zlib';
import { createTable, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type = 'integer', nullable = false) => ({ name, type, nullable, metadata: {} });
const struct = (...fields) => ({ type: 'struct', fields });
const schema = struct(field('id'));

const directory = (t) => tempDirectory(t, 'delta-restore-');

test('validates the restored schema before publishing a commit', async (t) => {
  const original = await createTable(await directory(t), schema, { rows: [{ id: 1 }] });
  const current = await original.addColumns([field('label', 'string', true)]);

  await assert.rejects(current.restore(0, { schema: current.schema }), {
    deltaCode: 'INVALID_OPERATION', message: /schema mismatch/,
  });
  const unchanged = await current.latest();
  assert.equal(unchanged.version, current.version);
  assert.deepEqual(unchanged.schema, current.schema);
  assert.deepEqual(await unchanged.read(), [{ id: 1, label: null }]);

  const restored = await current.restore(0, { schema });
  assert.equal(restored.version, current.version + 1n);
  assert.deepEqual(restored.schema, schema);
  assert.deepEqual(await restored.read(), [{ id: 1 }]);
});

test('restore preserves mapped column names and the column ID high-water mark', async (t) => {
  for (const columnMapping of ['name', 'id']) {
    let table = await createTable(await directory(t), schema, { columnMapping, rows: [{ id: 1 }] });
    const initialField = table.schema.fields[0];
    table = await table.addColumns([field('nested', struct(field('child')), true)]);
    assert.equal(table.metadata.configuration['delta.columnMapping.maxColumnId'], '3');

    table = await table.restore(0n);
    assert.deepEqual(table.schema.fields, [initialField]);
    assert.equal(table.metadata.configuration['delta.columnMapping.maxColumnId'], '3');

    table = await table.addColumns([field('new_column', 'integer', true)]);
    assert.equal(table.schema.fields[1].metadata['delta.columnMapping.id'], 4);
    assert.deepEqual(await (await table.latest()).read(), [{ id: 1, new_column: null }]);
  }
});

const inlineVector = '^Bg9^0rr910000000000iXQKl0rr91000c45c8Xg>l6]I@%]8v(>ov0';

async function tableWithDeletionVector(t) {
  const root = await directory(t);
  await createTable(root, schema, { rows: Array.from({ length: 6_000 }, (_, id) => ({ id })) });
  const log = join(root, '_delta_log', '00000000000000000000.json');
  const actions = (await readFile(log, 'utf8')).trimEnd().split('\n').map(JSON.parse);
  actions.find((action) => action.protocol).protocol = {
    minReaderVersion: 3, minWriterVersion: 7,
    readerFeatures: ['deletionVectors'], writerFeatures: ['deletionVectors'],
  };
  const alphabet = '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#';
  const bitmap = Buffer.alloc(44);
  for (let index = 0; index < inlineVector.length; index += 5) {
    let word = 0;
    for (const digit of inlineVector.slice(index, index + 5)) {word = word * 85 + alphabet.indexOf(digit);}
    bitmap.writeUInt32BE(word, index / 5 * 4);
  }
  const payload = bitmap.subarray(0, 42);
  const bytes = Buffer.alloc(9 + payload.length);
  bytes[0] = 1;
  bytes.writeUInt32BE(payload.length, 1);
  payload.copy(bytes, 5);
  bytes.writeUInt32BE(crc32(payload), 5 + payload.length);
  const sidecar = join(root, 'deletion_vector_00000000-0000-0000-0000-000000000000.bin');
  await writeFile(sidecar, bytes);
  const { add } = actions.find((action) => action.add);
  add.deletionVector = { storageType: 'u', pathOrInlineDv: '0'.repeat(20), offset: 1, sizeInBytes: 42, cardinality: 5 };
  add.stats = JSON.stringify({ ...JSON.parse(add.stats), tightBounds: false });
  await writeFile(log, actions.map(JSON.stringify).join('\n') + '\n');
  return { root, sidecar, bytes, add, table: await openTable(root) };
}

test('restore rejects missing and corrupt deletion vectors before publishing', async (t) => {
  const { sidecar, bytes, table } = await tableWithDeletionVector(t);
  assert.equal((await table.read()).length, 5995);
  const current = await table.overwrite([{ id: 7000 }]);

  await rm(sidecar);
  await assert.rejects(current.restore(0), { code: 'ENOENT' });
  bytes[5] ^= 1;
  await writeFile(sidecar, bytes);
  await assert.rejects(current.restore(0), /deletion vector checksum mismatch/);
  const latest = await current.latest();
  assert.equal(latest.version, current.version);
  assert.deepEqual(await latest.read(), [{ id: 7000 }]);
});

test('restore distinguishes two deletion vectors on the same Parquet path', async (t) => {
  const { root, add, table } = await tableWithDeletionVector(t);
  const previousRows = await table.read();
  const { path, size, partitionValues, deletionVector } = add;
  const actions = [
    { remove: { path, size, partitionValues, deletionVector, dataChange: true } },
    { add: { ...add, deletionVector: { storageType: 'i', pathOrInlineDv: inlineVector, sizeInBytes: 42, cardinality: 5 } } },
  ];
  await writeFile(join(root, '_delta_log', '00000000000000000001.json'), actions.map(JSON.stringify).join('\n') + '\n');

  const restored = await (await table.latest()).restore(0);
  assert.equal(restored.version, 2n);
  assert.deepEqual(restored.files().map((file) => file.deletionVector), [deletionVector]);
  assert.deepEqual(await restored.read(), previousRows);
});

test('compaction preserves rows masked by deletion vectors', async (t) => {
  const { table } = await tableWithDeletionVector(t);
  const before = await table.append([{ id: 7_000 }]);
  const compacted = await before.optimize({ copyRowGroups: true });
  assert.equal(compacted.files().length, 1);
  assert.deepEqual(await compacted.read(), await before.read());
});
