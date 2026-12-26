import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, openTable } from '../dist/index.js';
import { AzureBlobStorage } from '../dist/azure-storage.js';
import { GcsStorage } from '../dist/gcs-storage.js';
import { HttpStorage } from '../dist/http-storage.js';
import { R2Storage } from '../dist/r2-storage.js';
import { S3Storage } from '../dist/s3-storage.js';
import { removeVacuumCandidates } from '../dist/maintenance.js';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };
const commitKey = '_delta_log/00000000000000000000.json';

class MemoryStorage {
  files = new Map();

  constructor(walkable = false) {
    if (walkable) {
      this.walk = async function* (directory) {
        const prefix = directory ? `${directory}/` : '';
        for (const [key, entry] of this.files) {
          if (key.startsWith(prefix)) {yield { key, modifiedAt: entry.modifiedAt };}
        }
      };
    }
  }

  async list(directory) {
    const prefix = directory ? `${directory}/` : '';
    const entries = new Map();
    for (const [key, file] of this.files) {
      if (!key.startsWith(prefix)) {continue;}
      const rest = key.slice(prefix.length);
      if (!rest) {continue;}
      const name = rest.split('/')[0];
      entries.set(name, { name, modifiedAt: file.modifiedAt });
    }
    return [...entries.values()];
  }

  async read(key, range) {
    const file = this.files.get(key);
    if (!file) {throw Object.assign(new Error(`Missing ${key}`), { code: 'ENOENT' });}
    return file.bytes.slice(range?.start ?? 0, range?.end ?? file.bytes.length);
  }

  async create(key, bytes) {
    if (this.files.has(key)) {return false;}
    this.files.set(key, { bytes: bytes.slice(), modifiedAt: Date.now() });
    return true;
  }

  async replace(key, bytes) {
    this.files.set(key, { bytes: bytes.slice(), modifiedAt: Date.now() });
  }

  async stat(key) {
    const file = this.files.get(key);
    if (!file) {throw Object.assign(new Error(`Missing ${key}`), { code: 'ENOENT' });}
    return { size: file.bytes.length, modifiedAt: file.modifiedAt };
  }

  async remove(key) {
    if (!this.files.delete(key)) {throw Object.assign(new Error(`Missing ${key}`), { code: 'ENOENT' });}
  }
}

test('uses the generic scan path and reports missing vacuum capabilities', async () => {
  const storage = new MemoryStorage();
  const table = await createTable(storage, schema, { rows: [{ id: 1 }, { id: 2 }] });
  assert.deepEqual(await table.read(), [{ id: 1 }, { id: 2 }]);
  await assert.rejects(table.vacuumDryRun(), /does not support enumerating data files/);
  await assert.rejects(removeVacuumCandidates({}, []), /does not support safe file removal/);
});

test('keeps opaque external data references safe during vacuum planning', async () => {
  const storage = new MemoryStorage(true);
  await createTable(storage, schema, { rows: [{ id: 1 }] });
  const actions = new TextDecoder().decode(await storage.read(commitKey)).trim().split('\n').map(JSON.parse);
  actions.find(({ add }) => add).add.path = 's3://bucket/partition/file.parquet';
  await storage.replace(commitKey, Buffer.from(`${actions.map(JSON.stringify).join('\n')}\n`));

  const table = await openTable(storage);
  assert.deepEqual(await table.vacuumDryRun(), []);
});

test('does not walk ADLS Gen2 directory markers as files', async () => {
  const modifiedAt = new Date('2020-01-01T00:00:00Z');
  const calls = [];
  const storage = new AzureBlobStorage({ containerClient: {
    async *listBlobsFlat(options) {
      calls.push(options);
      yield { name: 'region=west', resourceType: 'directory', properties: { lastModified: modifiedAt } };
      yield { name: 'empty-directory', metadata: { hdi_isfolder: 'true' }, properties: { lastModified: modifiedAt } };
      yield { name: 'trailing-marker/', properties: { lastModified: modifiedAt } };
      yield { name: 'region=west/part-000.parquet', properties: { lastModified: modifiedAt } };
      yield { name: 'part-001.parquet', properties: { lastModified: modifiedAt } };
    },
  } });

  assert.deepEqual((await Array.fromAsync(storage.walk(''))).map(({ key }) => key), [
    'region=west/part-000.parquet', 'part-001.parquet',
  ]);
  assert.deepEqual((await storage.list('')).map(({ name }) => name), ['part-001.parquet']);
  assert.ok(calls.every(({ includeMetadata }) => includeMetadata === true));
  assert.equal(calls[0].includeMetadata, true);
});

test('starts Azure, S3, and GCS listings at the requested name', async () => {
  const azureCalls = [];
  const azure = new AzureBlobStorage({ containerClient: {
    async *listBlobsFlat(options) {
      azureCalls.push(options);
      yield { name: 'table/_delta_log/00000000000000000007.json', properties: {} };
    },
  }, prefix: 'table' });
  assert.deepEqual(await azure.listFrom('_delta_log', '00000000000000000007.json'), [
    { name: '00000000000000000007.json' },
  ]);
  assert.equal(azureCalls[0].startFrom, 'table/_delta_log/00000000000000000007.json');

  const s3Calls = [];
  const s3 = new S3Storage({ bucket: 'bucket', prefix: 'table', client: {
    async send(command) {
      s3Calls.push(command.input);
      if (command.input.Key) {return { LastModified: new Date('2025-01-01T00:00:00Z') };}
      return { Contents: [{
        Key: 'table/_delta_log/00000000000000000008.json', LastModified: new Date('2025-01-02T00:00:00Z'),
      }], IsTruncated: false };
    },
  } });
  assert.deepEqual((await s3.listFrom('_delta_log', '00000000000000000007.json')).map(({ name }) => name), [
    '00000000000000000007.json', '00000000000000000008.json',
  ]);
  assert.equal(s3Calls.find(({ StartAfter }) => StartAfter)?.StartAfter, 'table/_delta_log/00000000000000000007.json');

  const gcsCalls = [];
  const gcs = new GcsStorage({ bucket: 'bucket', prefix: 'table', client: {
    bucket(name) {
      assert.equal(name, 'bucket');
      return { async getFiles(options) {
        gcsCalls.push(options);
        return [[{ name: 'table/_delta_log/00000000000000000007.json', metadata: { updated: '2025-01-01T00:00:00Z' } }]];
      } };
    },
  } });
  assert.deepEqual(await gcs.listFrom('_delta_log', '00000000000000000007.json'), [
    { name: '00000000000000000007.json', modifiedAt: Date.parse('2025-01-01T00:00:00Z') },
  ]);
  assert.equal(gcsCalls[0].startOffset, 'table/_delta_log/00000000000000000007.json');
});

test('keeps HTTP storage redirects on the safe manual flow with the legacy option', async () => {
  const redirects = [];
  const storage = new HttpStorage({
    baseUrl: 'https://data.example.test/table/',
    list: async () => [],
    followOpaqueRedirects: true,
    fetch: async (_url, init) => {
      redirects.push(init.redirect);
      if (init.method === 'HEAD') {
        return new Response(null, { status: 200, headers: { 'content-length': '7' } });
      }
      return new Response('payload', { status: 200 });
    },
  });
  assert.deepEqual(new TextDecoder().decode(await storage.read('part-000.parquet')), 'payload');
  assert.deepEqual(await storage.stat('part-000.parquet'), { size: 7 });
  assert.deepEqual(redirects, ['manual', 'manual']);
});


test('refreshes a recreated object-storage table without replaying against stale files', async () => {
  const storage = new MemoryStorage();
  storage.verifyLogIdentity = true;
  const old = await createTable(storage, schema, { rows: [{ id: 1 }] });
  storage.files.clear();
  const replacement = await createTable(storage, schema, { rows: [{ id: 2 }] });
  await replacement.append([{ id: 3 }]);
  assert.deepEqual(await (await old.latest()).read(), [{ id: 2 }, { id: 3 }]);
});

test('a paused change feed rechecks object storage identity on resume', async () => {
  const storage = new MemoryStorage();
  storage.verifyLogIdentity = true;
  const create = async (id) => (await createTable(storage, schema, {
    changeDataFeed: true, rows: [{ id }],
  })).append([{ id: id + 1 }]);
  const original = await create(1);
  const feed = original.changes(0);
  assert.equal((await feed.next()).value.id, 1);
  storage.files.clear();
  const replacement = await create(101);
  assert.equal(original.version, replacement.version);
  await assert.rejects(feed.next(), { deltaCode: 'VERSION_ERROR', message: /identity changed/ });
  await assert.rejects(original.history(), { deltaCode: 'VERSION_ERROR', message: /identity changed/ });
});

test('rejects partial R2 credentials and incomplete S3 listings', async () => {
  assert.throws(() => new R2Storage({ bucket: 'table', accountId: 'account', accessKeyId: 'key' }), /both an access key/);
  const storage = new S3Storage({ bucket: 'bucket', client: {
    async send() {return { IsTruncated: true };},
  } });
  await assert.rejects(storage.list('_delta_log'), /without a new continuation token/);
  await assert.rejects(Array.fromAsync(storage.walk('')), /without a new continuation token/);
});

test('revalidates S3 vacuum candidates and batches their deletes', async () => {
  const deletes = [];
  const storage = new S3Storage({ bucket: 'bucket', prefix: 'table', client: {
    async send({ input }) {
      if (input.Delete) {deletes.push(input.Delete.Objects); return {};}
      return { ContentLength: 1, LastModified: new Date(input.Key.endsWith('/changed') ? 2 : 1) };
    },
  } });
  const removed = await removeVacuumCandidates(storage, [
    { key: 'a', modifiedAt: 1 }, { key: 'changed', modifiedAt: 1 }, { key: 'b', modifiedAt: 1 },
  ]);
  assert.deepEqual(removed, ['a', 'b']);
  assert.deepEqual(deletes, [[{ Key: 'table/a' }, { Key: 'table/b' }]]);
});
