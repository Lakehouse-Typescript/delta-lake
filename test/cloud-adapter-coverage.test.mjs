import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import {
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
} from '@aws-sdk/client-s3';
import { test } from 'node:test';
import { AzureBlobStorage } from '../dist/azure-storage.js';
import { GcsStorage } from '../dist/gcs-storage.js';
import { R2Storage } from '../dist/r2-storage.js';
import { S3Storage } from '../dist/s3-storage.js';

const timestamp = new Date('2025-02-03T04:05:06.000Z');

function cloudError(name, statusCode) {
  const error = new Error(name);
  error.name = name;
  error.$metadata = { httpStatusCode: statusCode };
  return error;
}

function gcsClient({ files = [], makeFile = () => ({}) } = {}) {
  const calls = { buckets: [], lists: [], files: [] };
  const client = {
    bucket(name) {
      calls.buckets.push(name);
      return {
        async getFiles(options) {
          calls.lists.push(options);
          return [options.startOffset ? files.filter(({ name: key }) => key >= options.startOffset) : files];
        },
        file(name) {calls.files.push(name); return makeFile(name);},
      };
    },
  };
  return { client, calls };
}

function azureContainer({ items = [], file = () => ({}) } = {}) {
  const calls = { lists: [], blockFiles: [], blobs: [] };
  return {
    calls,
    container: {
      async *listBlobsFlat(options) {
        calls.lists.push(options);
        yield* items;
      },
      getBlockBlobClient(key) {calls.blockFiles.push(key); return file(key);},
      getBlobClient(key) {calls.blobs.push(key); return file(key);},
    },
  };
}

function s3Client(handler, probeMode = 'enforced') {
  let probeWrites = 0;
  const calls = [];
  const client = {
    async send(command, options) {
      calls.push({ command, options });
      const key = command.input?.Key ?? '';
      if (key.includes('.delta-lake-ts-condition-check-')) {
        if (command instanceof DeleteObjectCommand) {return {};}
        if (command instanceof PutObjectCommand) {
          probeWrites++;
          if (probeMode === 'unsupported' || probeWrites === 1) {return {};}
          throw cloudError('PreconditionFailed', 412);
        }
      }
      return handler(command, options);
    },
  };
  return { client, calls, get probeWrites() {return probeWrites;} };
}

test('covers GCS listings, reads, writes, metadata, and external HTTP', async (t) => {
  const calls = { streams: [], saves: [], deletes: [], metadata: [] };
  const files = [
    { name: 'table/dir/one', metadata: { updated: timestamp.toISOString() } },
    { name: 'table/dir/nested/two', metadata: {} },
    { name: 'wrong/dir/three', metadata: {} },
    { name: 'table/dir/', metadata: {} },
    { name: 'table/dir/two', metadata: { updated: 'invalid' } },
  ];
  const { client, calls: clientCalls } = gcsClient({ files, makeFile: (name) => ({
    createReadStream(options) {
      calls.streams.push([name, options]);
      if (name.endsWith('missing')) {return Readable.from((async function* () {
        yield Buffer.alloc(0);
        throw cloudError('NotFound', 404);
      })());}
      if (name.endsWith('text')) {return Readable.from(['not binary']);}
      if (name.endsWith('short')) {return Readable.from([Buffer.from([1])]);}
      if (options?.start !== undefined) {return Readable.from([Buffer.from([2, 3])]);}
      return Readable.from([Buffer.from([1, 2]), Buffer.from([3])]);
    },
    async getMetadata() {
      calls.metadata.push(name);
      if (name.endsWith('missing')) {throw Object.assign(new Error('missing'), { code: 404 });}
      if (name.endsWith('bad-size')) {return [{ size: 'not-a-size' }];}
      return [{ size: '3', updated: timestamp.toISOString() }];
    },
    async save(contents, options) {
      calls.saves.push([name, Uint8Array.from(contents), options]);
      if (name.endsWith('exists')) {throw cloudError('PreconditionFailed', 412);}
      if (name.endsWith('failure')) {throw new Error('upload failed');}
    },
    async delete(options) {calls.deletes.push([name, options]);},
  }) });
  const storage = new GcsStorage({ bucket: 'bucket', prefix: '/table/', client });
  assert.deepEqual(await storage.list('dir'), [
    { name: 'one', modifiedAt: timestamp.getTime() }, { name: 'two' },
  ]);
  assert.deepEqual(await storage.listFrom('dir', 'two'), [{ name: 'two' }]);
  assert.deepEqual(clientCalls.lists[1], { prefix: 'table/dir/', startOffset: 'table/dir/two' });
  assert.deepEqual(await storage.read('dir/part'), Uint8Array.of(1, 2, 3));
  assert.deepEqual(await storage.read('dir/part', { start: 4, end: 4 }), new Uint8Array());
  assert.deepEqual(await storage.read('dir/part', { start: 1, end: 3 }), Uint8Array.of(2, 3));
  assert.deepEqual(calls.streams.at(-1)[1], { start: 1, end: 2 });
  await assert.rejects(storage.read('dir/short', { start: 0, end: 2 }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(storage.read('dir/text'), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(storage.read('dir/missing'), { code: 'ENOENT' });
  await assert.rejects(storage.stat('dir/missing'), { code: 'ENOENT' });
  assert.deepEqual(await storage.stat('dir/part'), { size: 3, modifiedAt: timestamp.getTime() });
  await assert.rejects(storage.stat('dir/bad-size'), { deltaCode: 'IO_FAILURE' });
  assert.equal(await storage.create('dir/new', Uint8Array.of(1, 2, 3)), true);
  assert.equal(await storage.create('dir/exists', Uint8Array.of(1)), false);
  await assert.rejects(storage.create('dir/failure', Uint8Array.of(1)), /upload failed/);
  await storage.replace('dir/replaced', Uint8Array.of(9));
  await storage.remove('dir/removed');
  assert.deepEqual(calls.saves.at(-1)[2], { resumable: false });
  assert.deepEqual(calls.deletes, [['table/dir/removed', { ignoreNotFound: true }]]);
  const goodWalkFiles = [{ name: 'table/dir/one', metadata: { updated: timestamp } }];
  assert.deepEqual(await Array.fromAsync(new GcsStorage({ bucket: 'bucket', prefix: 'table', client: gcsClient({ files: goodWalkFiles }).client }).walk('dir')),
    [{ key: 'dir/one', modifiedAt: timestamp.getTime() }]);

  const walkFiles = [
    { name: 'table/dir/no-time', metadata: {}, async getMetadata() {return [{ updated: timestamp }];} },
    { name: 'table/dir/no-time-2', metadata: {}, async getMetadata() {return [{}];} },
  ];
  const walkStorage = new GcsStorage({ bucket: 'bucket', prefix: 'table', client: gcsClient({ files: walkFiles }).client });
  const generator = walkStorage.walk('dir');
  assert.deepEqual(await generator.next(), { value: { key: 'dir/no-time', modifiedAt: timestamp.getTime() }, done: false });
  await assert.rejects(generator.next(), { deltaCode: 'IO_FAILURE' });

  const controller = new AbortController();
  const aborting = new GcsStorage({ bucket: 'bucket', client: gcsClient({ makeFile: () => ({
    createReadStream() {return Readable.from((async function* () {await new Promise((resolve) => setTimeout(resolve, 10)); yield Buffer.from([1]);})());},
  }) }).client });
  const pending = aborting.read('slow', undefined, controller.signal);
  controller.abort(new Error('GCS read cancelled'));
  await assert.rejects(pending, /GCS read cancelled/);
  const alreadyAborted = { aborted: true, reason: undefined };
  await assert.rejects(aborting.read('never', undefined, alreadyAborted), (error) => error.name === 'AbortError');

  let response = new Response('external', { status: 200 });
  t.mock.method(globalThis, 'fetch', async (_url, init) => {
    if (init?.method === 'HEAD') {return response;}
    return new Response('external', { status: 200 });
  });
  const allowed = new GcsStorage({ bucket: 'bucket', client, allowExternalFiles: true });
  await assert.rejects(storage.statExternal('https://example.test/file'), { deltaCode: 'INVALID_ARGUMENT' });
  assert.deepEqual(await allowed.readExternal('https://example.test/file'), new TextEncoder().encode('external'));
  response = new Response(null, { status: 200, headers: { 'content-length': '5' } });
  assert.deepEqual(await allowed.statExternal('https://example.test/file'), { size: 5 });
  response = new Response(null, { status: 200 });
  await assert.rejects(allowed.statExternal('https://example.test/no-length'), { deltaCode: 'IO_FAILURE' });
  response = new Response(null, { status: 404 });
  await assert.rejects(allowed.statExternal('https://example.test/missing'), { code: 'ENOENT' });
});

test('covers Azure constructors, directory filters, CRUD operations, and external HTTP', async (t) => {
  const calls = { downloads: [], properties: [], uploads: [], deletes: [] };
  const items = [
    { name: 'table/dir/one', properties: { lastModified: timestamp } },
    { name: 'table/dir/nested/two', properties: {} },
    { name: 'table/dir/folder/', properties: {} },
    { name: 'table/dir/hdi-folder', properties: {}, metadata: { hdi_isfolder: 'TRUE' } },
    { name: 'table/dir/resource-folder', resourceType: 'Directory', properties: {} },
    { name: 'table/dir/properties-folder', properties: { resourceType: 'directory' } },
    { name: 'wrong/dir/off-prefix', properties: {} },
    { name: 'table/dir/no-time', properties: {} },
  ];
  const { container, calls: containerCalls } = azureContainer({ items, file: (name) => ({
    async downloadToBuffer(offset, count, options) {
      calls.downloads.push([name, offset, count, options]);
      if (name.endsWith('missing')) {throw cloudError('BlobNotFound', 404);}
      if (name.endsWith('short')) {return Buffer.from([1]);}
      return Buffer.from(count === undefined ? [1, 2, 3] : [1, 2]);
    },
    async getProperties() {
      calls.properties.push(name);
      if (name.endsWith('missing')) {throw cloudError('BlobNotFound', 404);}
      if (name.endsWith('bad-size')) {return { contentLength: undefined };}
      return { contentLength: 3, lastModified: timestamp };
    },
    async uploadData(contents, options) {
      calls.uploads.push([name, Uint8Array.from(contents), options]);
      if (name.endsWith('exists')) {throw cloudError('ConditionNotMet', 412);}
      if (name.endsWith('failure')) {throw new Error('upload failed');}
    },
    async deleteIfExists() {calls.deletes.push(name);},
  }) });
  const storage = new AzureBlobStorage({ containerClient: container, prefix: '/table/' });
  assert.deepEqual(await storage.list('dir'), [
    { name: 'one', modifiedAt: timestamp.getTime() }, { name: 'no-time' },
  ]);
  assert.deepEqual(await storage.listFrom('dir', 'one'), [
    { name: 'one', modifiedAt: timestamp.getTime() }, { name: 'no-time' },
  ]);
  assert.equal(containerCalls.lists[1].startFrom, 'table/dir/one');
  assert.deepEqual(await storage.read('dir/file'), Uint8Array.of(1, 2, 3));
  assert.deepEqual(await storage.read('dir/file', { start: 1, end: 3 }), Uint8Array.of(1, 2));
  assert.equal(calls.downloads.at(-1)[1], 1);
  assert.equal(calls.downloads.at(-1)[2], 2);
  assert.deepEqual(await storage.read('dir/file', { start: 4, end: 4 }), new Uint8Array());
  await assert.rejects(storage.read('dir/short', { start: 0, end: 2 }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(storage.read('dir/missing'), { code: 'ENOENT' });
  const controller = new AbortController();
  controller.abort(new Error('Azure read cancelled'));
  await assert.rejects(storage.read('dir/file', undefined, controller.signal), /Azure read cancelled/);
  assert.deepEqual(await storage.stat('dir/file'), { size: 3, modifiedAt: timestamp.getTime() });
  await assert.rejects(storage.stat('dir/bad-size'), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(storage.stat('dir/missing'), { code: 'ENOENT' });
  assert.equal(await storage.create('dir/new', Uint8Array.of(1)), true);
  assert.equal(await storage.create('dir/exists', Uint8Array.of(1)), false);
  await assert.rejects(storage.create('dir/failure', Uint8Array.of(1)), /upload failed/);
  await storage.replace('dir/replaced', Uint8Array.of(9));
  await storage.remove('dir/removed');
  assert.deepEqual(calls.uploads[0][2], { conditions: { ifNoneMatch: '*' } });
  const walkItems = items.filter(({ name }) => name === 'table/dir/one' || name.endsWith('/folder/'));
  const walkStorage = new AzureBlobStorage({ containerClient: azureContainer({ items: walkItems }).container, prefix: 'table' });
  assert.deepEqual(await Array.fromAsync(walkStorage.walk('dir')), [
    { key: 'dir/one', modifiedAt: timestamp.getTime() },
  ]);
  const noTimeStorage = new AzureBlobStorage({ containerClient: azureContainer({
    items: [{ name: 'dir/no-time', properties: {} }],
  }).container });
  await assert.rejects(Array.fromAsync(noTimeStorage.walk('dir')), { deltaCode: 'IO_FAILURE' });

  const containerUrl = new AzureBlobStorage({ containerUrl: 'https://account.example.test/container' });
  assert.ok(containerUrl);
  assert.throws(() => new AzureBlobStorage({ connectionString: 'bad', container: 'table' }));
  let response = new Response(null, { status: 200, headers: { 'content-length': '8' } });
  t.mock.method(globalThis, 'fetch', async () => response);
  const allowed = new AzureBlobStorage({ containerClient: container, allowExternalFiles: true });
  await assert.rejects(storage.statExternal('https://example.test/file'), { deltaCode: 'INVALID_ARGUMENT' });
  assert.deepEqual(await allowed.statExternal('https://example.test/file'), { size: 8 });
  response = new Response(null, { status: 200 });
  await assert.rejects(allowed.statExternal('https://example.test/no-length'), { deltaCode: 'IO_FAILURE' });
  response = new Response(null, { status: 404 });
  await assert.rejects(allowed.statExternal('https://example.test/missing'), { code: 'ENOENT' });
});

test('covers S3 paginated listing, reads, stats, publication, and external HTTP', async (t) => {
  const listCalls = [];
  const getCalls = [];
  let listMode = 'page';
  const fake = s3Client(async (command, options) => {
    if (command instanceof ListObjectsV2Command) {
      listCalls.push(command.input);
      if (listMode === 'walk') {
        return { Contents: [
          { Key: 'table/dir/', LastModified: timestamp },
          { Key: 'wrong/dir/off-prefix', LastModified: timestamp },
          { Key: 'table/dir/nested/file', LastModified: timestamp },
          { Key: 'table/dir/file', LastModified: timestamp },
        ], IsTruncated: false };
      }
      if (command.input.ContinuationToken) {
        return { Contents: [
          { Key: 'table/dir/two', LastModified: 'invalid' },
          { Key: 'table/dir/three', LastModified: timestamp },
        ], IsTruncated: false };
      }
      if (command.input.StartAfter) {
        return { Contents: [{ Key: 'table/dir/three', LastModified: timestamp }], IsTruncated: false };
      }
      return { Contents: [
        { Key: 'table/dir/one', LastModified: timestamp },
        { Key: 'table/dir/nested/child', LastModified: timestamp },
        { Key: 'wrong/dir/off-prefix', LastModified: timestamp },
        { Key: 'table/dir/', LastModified: timestamp },
      ], IsTruncated: true, NextContinuationToken: 'next' };
    }
    if (command instanceof HeadObjectCommand) {
      if (command.input.Key.endsWith('/missing')) {throw cloudError('NotFound', 404);}
      if (command.input.Key.endsWith('/bad-size')) {return { ContentLength: -1 };}
      return { ContentLength: 3, LastModified: timestamp };
    }
    if (command instanceof GetObjectCommand) {
      getCalls.push([command.input, options]);
      if (command.input.Key.endsWith('/missing')) {throw cloudError('NoSuchKey', 404);}
      if (command.input.Key.endsWith('/empty')) {return {};}
      if (command.input.Key.endsWith('/short')) {return { Body: { async transformToByteArray() {return Uint8Array.of(1);} } };}
      return { Body: { async transformToByteArray() {
        return command.input.Range ? Uint8Array.of(1, 2) : Uint8Array.of(1, 2, 3);
      } } };
    }
    if (command instanceof PutObjectCommand) {
      if (command.input.Key.endsWith('/exists')) {throw cloudError('PreconditionFailed', 412);}
      if (command.input.Key.endsWith('/failure')) {throw new Error('upload failed');}
      if (command.input.Key.endsWith('/conflict')) {throw cloudError('ConditionalRequestConflict', 409);}
      return {};
    }
    if (command instanceof DeleteObjectCommand) {return {};}
    throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
  });
  const storage = new S3Storage({ bucket: 'bucket', prefix: '/table/', client: fake.client });
  assert.deepEqual(await storage.list('dir'), [
    { name: 'one', modifiedAt: timestamp.getTime() },
    { name: 'two' },
    { name: 'three', modifiedAt: timestamp.getTime() },
  ]);
  assert.equal(listCalls[1].ContinuationToken, 'next');
  assert.deepEqual(await storage.listFrom('dir', 'two'), [
    { name: 'two', modifiedAt: timestamp.getTime() }, { name: 'three', modifiedAt: timestamp.getTime() },
  ]);
  assert.equal(listCalls.at(-1).StartAfter, 'table/dir/two');
  assert.deepEqual(await storage.read('dir/file'), Uint8Array.of(1, 2, 3));
  const controller = new AbortController();
  await storage.read('dir/file', { start: 2, end: 4 }, controller.signal);
  assert.equal(getCalls.at(-1)[0].Range, 'bytes=2-3');
  assert.equal(getCalls.at(-1)[1].abortSignal, controller.signal);
  assert.deepEqual(await storage.read('dir/file', { start: 5, end: 5 }), new Uint8Array());
  assert.deepEqual(await storage.read('dir/empty'), new Uint8Array());
  await assert.rejects(storage.read('dir/empty', { start: 0, end: 1 }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(storage.read('dir/short', { start: 0, end: 2 }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(storage.read('dir/missing'), { code: 'ENOENT' });
  assert.deepEqual(await storage.stat('dir/file'), { size: 3, modifiedAt: timestamp.getTime() });
  await assert.rejects(storage.stat('dir/bad-size'), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(storage.stat('dir/missing'), { code: 'ENOENT' });
  assert.equal(await storage.create('dir/new', Uint8Array.of(1)), true);
  assert.equal(await storage.create('dir/exists', Uint8Array.of(1)), false);
  await assert.rejects(storage.create('dir/failure', Uint8Array.of(1)), /upload failed/);
  await storage.replace('dir/replaced', Uint8Array.of(9));
  await storage.remove('dir/removed');
  listMode = 'walk';
  assert.deepEqual(await Array.fromAsync(storage.walk('dir')), [
    { key: 'dir/nested/file', modifiedAt: timestamp.getTime() },
    { key: 'dir/file', modifiedAt: timestamp.getTime() },
  ]);
  const missingTime = new S3Storage({ bucket: 'bucket', client: s3Client(async (command) => {
    if (command instanceof ListObjectsV2Command) {return { Contents: [{ Key: 'dir/no-time' }] };}
    return {};
  }).client });
  await assert.rejects(Array.fromAsync(missingTime.walk('dir')), { deltaCode: 'IO_FAILURE' });

  let response = new Response(null, { status: 200, headers: { 'content-length': '3' } });
  t.mock.method(globalThis, 'fetch', async () => response);
  const allowed = new S3Storage({ bucket: 'bucket', client: fake.client, allowExternalFiles: true });
  await assert.rejects(storage.statExternal('https://example.test/file'), { deltaCode: 'INVALID_ARGUMENT' });
  assert.deepEqual(await allowed.statExternal('https://example.test/file'), { size: 3 });
  response = new Response(null, { status: 200 });
  await assert.rejects(allowed.statExternal('https://example.test/no-length'), { deltaCode: 'IO_FAILURE' });
  response = new Response(null, { status: 404 });
  await assert.rejects(allowed.statExternal('https://example.test/missing'), { code: 'ENOENT' });
});

test('retries S3 conditional writes and reports unsupported conditional endpoints', async () => {
  const fake = s3Client(async (command) => {
    if (command instanceof PutObjectCommand) {
      if (command.input.Key.endsWith('exists')) {throw cloudError('PreconditionFailed', 412);}
      if (command.input.Key.endsWith('conflict')) {
        throw cloudError('ConditionalRequestConflict', 409);
      }
      return {};
    }
    if (command instanceof HeadObjectCommand) {
      if (command.input.Key.endsWith('absent-conflict')) {throw cloudError('NotFound', 404);}
      return { ContentLength: 1 };
    }
    if (command instanceof ListObjectsV2Command) {return { Contents: [] };}
    if (command instanceof GetObjectCommand) {return { Body: { async transformToByteArray() {return new Uint8Array();} } };}
    if (command instanceof DeleteObjectCommand) {return {};}
    throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
  });
  const storage = new S3Storage({ bucket: 'bucket', client: fake.client });
  assert.equal(await storage.create('new', Uint8Array.of(1)), true);
  assert.equal(await storage.create('exists', Uint8Array.of(1)), false);
  assert.equal(await storage.create('conflict', Uint8Array.of(1)), false);
  await assert.rejects(storage.create('absent-conflict', Uint8Array.of(1)), (error) => error.name === 'ConditionalRequestConflict');
  assert.equal(fake.probeWrites, 2);
  assert.equal(new S3Storage({ bucket: 'bucket' }).bucket, 'bucket');
  assert.throws(() => new S3Storage({ bucket: '' }), { deltaCode: 'INVALID_ARGUMENT' });

  const unsupported = s3Client(async (command) => {
    if (command instanceof PutObjectCommand) {return {};}
    if (command instanceof DeleteObjectCommand) {return {};}
    throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
  }, 'unsupported');
  await assert.rejects(new S3Storage({ bucket: 'bucket', client: unsupported.client }).create('file', Uint8Array.of(1)), {
    deltaCode: 'UNSUPPORTED_FEATURE',
  });
  await assert.rejects(new S3Storage({ bucket: 'bucket', client: unsupported.client }).create('file', Uint8Array.of(1)), {
    deltaCode: 'UNSUPPORTED_FEATURE',
  });
  assert.ok(unsupported.probeWrites >= 4);
});

test('covers R2 binding and S3-compatible storage paths', async (t) => {
  assert.throws(() => new R2Storage({ bucket: 'bucket' }), { deltaCode: 'INVALID_ARGUMENT' });
  const bindingCalls = [];
  const binding = {
    async list(options) {bindingCalls.push(['list', options]); return { objects: [
      { key: 'prefix/dir/a', uploaded: timestamp, size: 1 },
      { key: 'prefix/dir/nested/b', uploaded: timestamp, size: 1 },
      { key: 'wrong/dir/x', uploaded: timestamp, size: 1 },
    ], truncated: false };},
    async get(key, options) {
      bindingCalls.push(['get', key, options]);
      if (key.endsWith('missing')) {return null;}
      return { key, size: 3, uploaded: timestamp, async arrayBuffer() {return Uint8Array.of(1, 2, 3).buffer;} };
    },
    async head(key) {bindingCalls.push(['head', key]); return key.endsWith('missing') ? null : { key, size: 3, uploaded: timestamp };},
    async put(key, value, options) {bindingCalls.push(['put', key, value, options]); return { key, size: value.length, uploaded: timestamp };},
    async delete(key) {bindingCalls.push(['delete', key]);},
  };
  const storage = new R2Storage({ binding, prefix: '/prefix/' });
  assert.deepEqual(await storage.list('dir'), [{ name: 'a', modifiedAt: timestamp.getTime() }]);
  assert.deepEqual(await storage.listFrom('dir', 'a'), [{ name: 'a', modifiedAt: timestamp.getTime() }]);
  assert.deepEqual(await storage.read('dir/file'), Uint8Array.of(1, 2, 3));
  assert.deepEqual(await storage.read('dir/file', { start: 0, end: 0 }), new Uint8Array());
  assert.deepEqual(await storage.stat('dir/file'), { size: 3, modifiedAt: timestamp.getTime() });
  await assert.rejects(storage.read('dir/missing'), { code: 'ENOENT' });
  await assert.rejects(storage.stat('dir/missing'), { code: 'ENOENT' });
  assert.equal(await storage.create('dir/new', Uint8Array.of(1)), true);
  await storage.replace('dir/new', Uint8Array.of(2));
  await storage.remove('dir/new');
  assert.deepEqual(await Array.fromAsync(storage.walk('dir')), [
    { key: 'dir/a', modifiedAt: timestamp.getTime() }, { key: 'dir/nested/b', modifiedAt: timestamp.getTime() },
  ]);
  assert.deepEqual(bindingCalls.filter(([method]) => method === 'put')[0][3], { onlyIf: { etagDoesNotMatch: '*' } });
  assert.throws(() => storage.readExternal('https://example.test/file'), { deltaCode: 'INVALID_ARGUMENT' });

  const s3fake = s3Client(async (command) => {
    if (command instanceof ListObjectsV2Command) {return { Contents: [{ Key: 'table/file', LastModified: timestamp }], IsTruncated: false };}
    if (command instanceof HeadObjectCommand) {return { ContentLength: 1, LastModified: timestamp };}
    if (command instanceof GetObjectCommand) {return { Body: { async transformToByteArray() {return Uint8Array.of(7);} } };}
    if (command instanceof PutObjectCommand) {return {};}
    if (command instanceof DeleteObjectCommand) {return {};}
    throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
  });
  const compatible = new R2Storage({ bucket: 'bucket', prefix: 'table', client: s3fake.client, allowExternalFiles: true });
  assert.deepEqual(await compatible.list(''), [{ name: 'file', modifiedAt: timestamp.getTime() }]);
  assert.deepEqual(await compatible.read('file'), Uint8Array.of(7));
  assert.deepEqual(await compatible.stat('file'), { size: 1, modifiedAt: timestamp.getTime() });
  assert.equal(await compatible.create('new', Uint8Array.of(7)), true);
  await compatible.replace('file', Uint8Array.of(8));
  await compatible.remove('file');
  assert.deepEqual(await Array.fromAsync(compatible.walk('')), [{ key: 'file', modifiedAt: timestamp.getTime() }]);
  let response = new Response(null, { status: 200, headers: { 'content-length': '2' } });
  t.mock.method(globalThis, 'fetch', async () => response);
  assert.deepEqual(await compatible.statExternal('https://example.test/file'), { size: 2 });
  response = new Response(null, { status: 200 });
  await assert.rejects(compatible.statExternal('https://example.test/no-length'), { deltaCode: 'IO_FAILURE' });
  const accountClient = new R2Storage({ bucket: 'bucket', accountId: 'account', accessKeyId: 'id', secretAccessKey: 'secret', sessionToken: 'session' });
  assert.ok(accountClient);
});
