import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { FileStorage, stageFiles } from '../dist/fs-storage.js';

async function directory(t) {
  const path = await mkdtemp(join(tmpdir(), 'delta-storage-edges-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return path;
}

test('reads partial ranges, walks nested files, and resolves external file URLs', async (t) => {
  const root = await directory(t);
  assert.throws(() => new FileStorage(''), /must not be empty/);
  const storage = new FileStorage(root);
  assert.deepEqual(await storage.list('missing'), []);
  assert.equal(await storage.directoryIdentity('missing'), undefined);

  const bytes = Uint8Array.from([1, 2, 3, 4, 5]);
  await storage.create('nested/value.bin', bytes);
  assert.equal(await storage.create('nested/value.bin', Uint8Array.of(8)), false);
  assert.deepEqual([...await storage.read('nested/value.bin', { start: 2, end: 20 })], [3, 4, 5]);
  assert.deepEqual([...await storage.read('nested/value.bin', { start: 0, end: 9 * 1024 * 1024 })], [1, 2, 3, 4, 5]);
  assert.equal((await storage.stat('nested/value.bin')).size, 5);
  assert.deepEqual(await Array.fromAsync(storage.walk('missing-directory')), []);

  const walkRoot = join(root, 'walk');
  await mkdir(walkRoot);
  await Promise.all(Array.from({ length: 9 }, (_, index) => writeFile(join(walkRoot, `${index}.txt`), String(index))));
  await writeFile(join(walkRoot, 'ignored.tmp'), 'skip');
  const walked = await Array.fromAsync(storage.walk('walk', (key, isDirectory) => isDirectory || !key.endsWith('.tmp'), true));
  assert.equal(walked.length, 9);
  assert.ok(walked.every(({ key, modifiedAt }) => key.startsWith('walk/') && Number.isFinite(modifiedAt)));

  const externalRoot = await directory(t);
  const externalPath = join(externalRoot, 'external.bin');
  await writeFile(externalPath, bytes);
  assert.throws(() => storage.readExternal(pathToFileURL(externalPath).href), /External Delta data path is disabled/);
  const externalStorage = new FileStorage(root, { allowExternalFiles: true });
  assert.deepEqual([...await externalStorage.readExternal(pathToFileURL(externalPath).href, { start: 1, end: 3 })], [2, 3]);
});

test('rejects storage paths that follow symlinks outside the table root', async (t) => {
  const root = await directory(t);
  const outside = await directory(t);
  const secret = join(outside, 'secret.txt');
  await writeFile(secret, 'outside');
  await symlink(outside, join(root, 'escape'), process.platform === 'win32' ? 'junction' : 'dir');
  const storage = new FileStorage(root);

  await assert.rejects(storage.read('escape/secret.txt'), /escapes the table directory/);
  await assert.rejects(storage.create('escape/new.txt', Uint8Array.of(1)), /escapes the table directory/);
  await assert.rejects(storage.remove('escape/secret.txt'), /escapes the table directory/);
  assert.equal(await readFile(secret, 'utf8'), 'outside');
});

test('stages batches atomically and discards opened temporary files after a batch failure', async (t) => {
  const root = await directory(t);
  const storage = new FileStorage(root, { syncWrites: false });
  const staged = await storage[stageFiles]([
    ['batch/one', Uint8Array.of(1)],
    ['batch/two', Uint8Array.of(2)],
  ]);
  assert.equal(staged.length, 2);
  assert.equal(await staged[0].publish(), true);
  assert.equal(await staged[1].publish(), true);
  assert.deepEqual([...await readFile(join(root, 'batch/one'))], [1]);

  await assert.rejects(storage[stageFiles]([
    ['failed/kept', Uint8Array.of(3)],
    ['../outside', Uint8Array.of(4)],
  ]), /Invalid storage key/);
  assert.deepEqual(await storage.list('failed'), []);
});
