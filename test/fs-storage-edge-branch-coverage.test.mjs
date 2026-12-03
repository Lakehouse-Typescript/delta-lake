import assert from 'node:assert/strict';
import { unlinkSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { FileStorage, stageFiles } from '../dist/fs-storage.js';

test('covers ranged reads, directory identity, walks, and staged files', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'delta-fs-edges-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  assert.throws(() => new FileStorage(''), /must not be empty/);
  const storage = new FileStorage(root);

  assert.equal(await storage.create('nested/keep.bin', Uint8Array.of(1, 2, 3, 4)), true);
  assert.equal(await storage.create('nested/keep.bin', Uint8Array.of(9)), false);
  assert.deepEqual([...await storage.read('nested/keep.bin', { start: 1, end: 3 })], [2, 3]);
  assert.deepEqual([...await storage.read('nested/keep.bin', { start: 2, end: 2 })], []);
  assert.deepEqual([...await storage.read('nested/keep.bin', { start: 4, end: 2 })], []);
  assert.deepEqual([...await storage.read('nested/keep.bin', { start: 2, end: 20 })], [3, 4]);
  assert.deepEqual(await storage.list('absent'), []);
  assert.ok(await storage.directoryIdentity('nested'));
  assert.equal(await storage.directoryIdentity('absent'), undefined);
  await assert.rejects(storage.directoryIdentity('nested/keep.bin'), { code: 'ENOTDIR' });
  await assert.rejects(storage.list('nested/keep.bin'), { code: 'ENOTDIR' });
  await assert.rejects(storage.read('../outside'), /Invalid storage key/);
  await assert.rejects(storage.read('/outside'), /Invalid storage key/);

  const staged = await storage[stageFiles]([
    ['nested/first.txt', Buffer.from('first')],
    ['nested/second.txt', Buffer.from('second')],
  ]);
  assert.equal(await staged[0].publish(), true);
  await staged[1].discard();
  assert.deepEqual((await storage.list('nested')).map(({ name }) => name).sort(), ['first.txt', 'keep.bin']);

  const visited = [];
  for await (const file of storage.walk('', (key, directory) => directory || !key.endsWith('keep.bin'), true)) {
    visited.push(file.key);
  }
  assert.deepEqual(visited.sort(), ['nested/first.txt']);
  assert.deepEqual(await Array.fromAsync(storage.walk('missing')), []);

  await storage.create('nested/race.bin', Uint8Array.of(7));
  const raced = await Array.fromAsync(storage.walk('nested', (key) => {
    if (key === 'nested/race.bin') {unlinkSync(join(root, key));}
    return true;
  }, true));
  assert.deepEqual(raced.map(({ key }) => key).sort(), ['nested/first.txt', 'nested/keep.bin']);

  const externalPath = join(root, 'external.txt');
  await writeFile(externalPath, 'outside');
  const externalUrl = pathToFileURL(externalPath).href;
  assert.throws(() => storage.readExternal(externalUrl), /External Delta data path is disabled/);
  const external = new FileStorage(root, { allowExternalFiles: true, syncWrites: false });
  assert.deepEqual([...await external.readExternal(externalUrl, { start: 0, end: 3 })], [111, 117, 116]);
  assert.equal((await external.statExternal(externalUrl)).size, 7);
  assert.equal(external.syncWrites, false);
});
