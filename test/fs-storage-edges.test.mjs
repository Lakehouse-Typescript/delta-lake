import assert from 'node:assert/strict';
import { unlinkSync } from 'node:fs';
import { mkdir, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { FileStorage, stageFile, stageFiles } from '../dist/fs-storage.js';
import { tempDirectory } from './temp-directory.mjs';

const directory = (t) => tempDirectory(t, 'delta-storage-edges-');

test('reads partial ranges, walks nested files, and resolves external file URLs', async (t) => {
  const root = await directory(t);
  const urlRoot = new FileStorage(pathToFileURL(root));
  assert.equal(urlRoot.root, root);
  assert.throws(() => new FileStorage('https://example.test/table'), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => new FileStorage(''), /must not be empty/);
  const storage = new FileStorage(root);
  assert.deepEqual(await storage.list('missing'), []);
  assert.equal(await storage.directoryIdentity('missing'), undefined);
  await assert.rejects(storage.stat('missing'), {
    code: 'ENOENT', deltaCode: 'FILE_NOT_FOUND',
  });

  const bytes = Uint8Array.from([1, 2, 3, 4, 5]);
  await storage.create('nested/value.bin', bytes);
  assert.equal(await storage.create('nested/value.bin', Uint8Array.of(8)), false);
  assert.equal((await storage.stat('nested/value.bin')).size, bytes.length);
  await assert.rejects(storage.directoryIdentity('nested/value.bin'), { code: 'ENOTDIR' });
  assert.deepEqual([...await storage.read('nested/value.bin', { start: 2, end: 20 })], [3, 4, 5]);
  assert.deepEqual([...await storage.read('nested/value.bin', { start: 2, end: 2 })], []);
  assert.deepEqual([...await storage.read('nested/value.bin', { start: 0, end: 9 * 1024 * 1024 })], [...bytes]);
  await assert.rejects(storage.read('nested/value.bin/child'), { code: 'ENOTDIR' });
  const abortWithReason = new AbortController();
  abortWithReason.abort(new Error('file read cancelled'));
  await assert.rejects(storage.read('nested/value.bin', undefined, abortWithReason.signal), /file read cancelled/);
  const alreadyAborted = new AbortController();
  alreadyAborted.abort();
  await assert.rejects(storage.read('nested/value.bin', { start: 0, end: 1 }, alreadyAborted.signal),
    (error) => error.name === 'AbortError');
  assert.deepEqual(await Array.fromAsync(storage.walk('missing-directory')), []);

  const walkRoot = join(root, 'walk');
  await mkdir(walkRoot);
  await Promise.all(Array.from({ length: 9 }, (_, index) => writeFile(join(walkRoot, `${index}.txt`), String(index))));
  await writeFile(join(walkRoot, 'ignored.tmp'), 'skip');
  const walked = await Array.fromAsync(storage.walk('walk', (key, isDirectory) => isDirectory || !key.endsWith('.tmp'), true));
  assert.equal(walked.length, 9);
  assert.ok(walked.every(({ key, modifiedAt }) => key.startsWith('walk/') && Number.isFinite(modifiedAt)));

  await storage.create('walk/race.bin', Uint8Array.of(7));
  const raced = await Array.fromAsync(storage.walk('walk', (key) => {
    if (key === 'walk/race.bin') {unlinkSync(join(root, key));}
    return true;
  }, true));
  assert.equal(raced.some(({ key }) => key === 'walk/race.bin'), false);

  const externalRoot = await directory(t);
  const externalPath = join(externalRoot, 'external.bin');
  await writeFile(externalPath, bytes);
  await assert.rejects(
    storage.readExternal(pathToFileURL(externalPath).href),
    /External Delta data path is disabled/,
  );
  const externalStorage = new FileStorage(root, { allowExternalFiles: true });
  assert.deepEqual([...await externalStorage.readExternal(externalPath)], [...bytes]);
  assert.deepEqual([...await externalStorage.readExternal(pathToFileURL(externalPath).href, { start: 1, end: 3 })], [2, 3]);
  assert.equal((await externalStorage.statExternal(pathToFileURL(externalPath).href)).size, bytes.length);

  const batch = await storage[stageFiles]([
    ['batch/one', Uint8Array.of(1)], ['batch/two', Uint8Array.of(2)],
  ]);
  assert.equal(await batch[0].publish(), true);
  assert.equal(await batch[1].publish(), true);
  assert.deepEqual([...await readFile(join(root, 'batch/one'))], [1]);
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

  await assert.rejects(storage[stageFiles]([['bad/content', null]]));
  const stagedFile = await storage[stageFile]('staged/file', Uint8Array.of(9));
  await rm(join(root, 'staged'), { recursive: true });
  await assert.rejects(stagedFile.publish(), { code: 'ENOENT' });
});
