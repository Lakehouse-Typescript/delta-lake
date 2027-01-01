import assert from 'node:assert/strict';
import { test } from 'node:test';

import { createTable, FileStorage } from '../dist/index.js';
import { UnityCatalogClient } from '../dist/unity-catalog.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };

async function storageFor(t) {
  const path = await tempDirectory(t, 'delta-unity-coverage-');

  await createTable(path, schema, { rows: [{ id: 7 }] });
  return { path, storage: new FileStorage(path) };
}

function tablePayload(extra = {}) {
  return { table_id: 'table-id', storage_location: '/table/path', data_source_format: 'DELTA', ...extra };
}

test('validates Unity Catalog requests, credentials, responses, and errors', async () => {
  const requests = [];
  const client = new UnityCatalogClient({
    endpoint: 'https://catalog.example.test/root/',
    token: 'secret-token',
    headers: { 'X-Client': 'test', Authorization: 'Basic ignored' },
    fetch: async (input, init) => {
      const url = new URL(input);
      requests.push({ url, init });
      if (url.pathname.endsWith('/tables/main.default.items')) {return Response.json(tablePayload({ full_name: 'main.default.items' }));}
      return Response.json({ gcp_oauth_token: { oauth_token: 'short-lived' } });
    },
  });
  await assert.rejects(client.getTable('bad-name'), { deltaCode: 'INVALID_ARGUMENT' });
  const table = await client.getTable('main.default.items');
  assert.equal(table.table_id, 'table-id');
  assert.equal(table.full_name, 'main.default.items');
  assert.equal(requests[0].url.pathname, '/root/api/2.1/unity-catalog/tables/main.default.items');
  assert.equal(requests[0].init.method, 'GET');
  assert.equal(requests[0].init.headers.get('authorization'), 'Bearer secret-token');
  assert.equal(requests[0].init.headers.get('x-client'), 'test');
  assert.throws(() => new UnityCatalogClient({ endpoint: 'file:///catalog' }), { deltaCode: 'INVALID_ARGUMENT' });
  assert.ok(new UnityCatalogClient({ endpoint: 'https://catalog.example.test/api/2.1/unity-catalog///' }));

  await assert.rejects(client.getTemporaryCredentials(''), { deltaCode: 'INVALID_ARGUMENT' });
  const credentials = await client.getTemporaryCredentials('table-id', 'READ_WRITE');
  assert.deepEqual(credentials, { gcp_oauth_token: { oauth_token: 'short-lived' } });
  const credentialRequest = requests.at(-1);
  assert.equal(credentialRequest.init.method, 'POST');
  assert.equal(credentialRequest.init.headers.get('content-type'), 'application/json');
  assert.deepEqual(JSON.parse(credentialRequest.init.body), { table_id: 'table-id', operation: 'READ_WRITE' });
  assert.deepEqual(await client.resolveTable('main.default.items'), {
    table: tablePayload({ full_name: 'main.default.items' }), credentials,
  });

  const invalidTable = new UnityCatalogClient({ endpoint: 'https://catalog.example.test', fetch: async () => Response.json({}) });
  await assert.rejects(invalidTable.getTable('main.default.items'), { deltaCode: 'INVALID_METADATA' });
  const invalidPayload = new UnityCatalogClient({ endpoint: 'https://catalog.example.test', fetch: async () => Response.json([]) });
  await assert.rejects(invalidPayload.getTable('main.default.items'), { deltaCode: 'INVALID_METADATA' });
  await assert.rejects(invalidPayload.getTemporaryCredentials('id'), { deltaCode: 'INVALID_METADATA' });
  const failed = new UnityCatalogClient({ endpoint: 'https://catalog.example.test', fetch: async () => new Response('denied', { status: 403 }) });
  await assert.rejects(failed.getTable('main.default.items'), /Unity Catalog request failed \(403\): denied/);
  const emptyFailure = new UnityCatalogClient({ endpoint: 'https://catalog.example.test', fetch: async () => new Response(null, { status: 500 }) });
  await assert.rejects(emptyFailure.getTable('main.default.items'), /Unity Catalog request failed \(500\):/);
});

test('rejects non-Delta Unity Catalog tables before creating storage', async () => {
  const client = new UnityCatalogClient({
    endpoint: 'https://catalog.example.test',
    fetch: async (input) => new URL(input).pathname.endsWith('/tables/main.default.items')
      ? Response.json(tablePayload({ data_source_format: 'CSV' })) : Response.json({}),
  });
  await assert.rejects(client.openTable('main.default.items', {
    storage: () => assert.fail('storage must not be opened for non-Delta tables'),
  }), { deltaCode: 'INVALID_OPERATION' });
});

test('refreshes expiring credentials and forwards storage operations', async (t) => {
  const { path, storage } = await storageFor(t);
  const requests = [];
  let credentialCalls = 0;
  const client = new UnityCatalogClient({
    endpoint: 'https://catalog.example.test',
    fetch: async (input, init) => {
      const url = new URL(input);
      requests.push({ url, init });
      if (url.pathname.endsWith('/tables/main.default.items')) {return Response.json(tablePayload({ storage_location: path }));}
      credentialCalls++;
      return Response.json({ expiration_time: credentialCalls === 1 ? 1 : Date.now() + 60_000, token: `token-${credentialCalls}` });
    },
  });
  const factories = [];
  const table = await client.openTable('main.default.items', {
    operation: 'READ_WRITE',
    table: { schema },
    storage: (metadata, credentials) => {factories.push([metadata.table_id, credentials.token]); return storage;},
  });
  assert.deepEqual(await table.read(), [{ id: 7 }]);
  assert.equal(credentialCalls, 2);
  assert.deepEqual(factories, [['table-id', 'token-1'], ['table-id', 'token-2']]);
  assert.deepEqual(JSON.parse(requests.find(({ url }) => url.pathname.endsWith('temporary-table-credentials')).init.body), {
    table_id: 'table-id', operation: 'READ_WRITE',
  });
  const visited = [];
  assert.deepEqual(await Array.fromAsync(table._storage.walk('_delta_log', (key, isDirectory) => {
    visited.push({ key, isDirectory });
    return false;
  }, true)), []);
  assert.ok(visited.some(({ key, isDirectory }) => key.endsWith('.json') && !isDirectory));
  assert.deepEqual(await table.vacuumDryRun(), []);
});

test('refreshes Unity Catalog credentials before batch removal', async (t) => {
  const { path, storage } = await storageFor(t);
  let credentialCalls = 0;
  const client = new UnityCatalogClient({
    endpoint: 'https://catalog.example.test',
    fetch: async (input) => {
      const url = new URL(input);
      if (url.pathname.endsWith('/tables/main.default.items')) {
        return Response.json(tablePayload({ storage_location: path }));
      }
      credentialCalls++;
      return Response.json({
        expiration_time: credentialCalls === 1 ? 1 : Date.now() + 60_000,
        token: `token-${credentialCalls}`,
      });
    },
  });
  const removed = [];
  const withBatchRemoval = (token) => new Proxy(storage, {
    get(target, property, receiver) {
      if (property === 'removeBatch') {
        return async (keys) => removed.push([token, ...keys]);
      }
      const value = Reflect.get(target, property, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  const table = await client.openTable('main.default.items', {
    storage: (_metadata, credentials) => withBatchRemoval(credentials.token),
  });

  await table._storage.removeBatch(['old-file.parquet']);

  assert.equal(credentialCalls, 2);
  assert.deepEqual(removed, [['token-2', 'old-file.parquet']]);
});

test('retains usable credentials after a near-expiry refresh failure', async (t) => {
  const { path, storage } = await storageFor(t);
  let credentialCalls = 0;
  const client = new UnityCatalogClient({
    endpoint: 'https://catalog.example.test',
    fetch: async (input) => {
      const url = new URL(input);
      if (url.pathname.endsWith('/tables/main.default.items')) {return Response.json(tablePayload({ storage_location: path }));}
      credentialCalls++;
      if (credentialCalls === 1) {return Response.json({ expiration_time: Date.now() + 10_000, token: 'still-valid' });}
      return new Response('refresh failed', { status: 503 });
    },
  });
  let factories = 0;
  const table = await client.openTable('main.default.items', { storage: () => {factories++; return storage;} });
  assert.deepEqual(await table.read(), [{ id: 7 }]);
  assert.equal(factories, 1);
  assert.ok(credentialCalls >= 2);
});

test('surfaces expired credential failures and refreshed storage capability changes', async (t) => {
  const { path, storage } = await storageFor(t);
  let failRefresh = true;
  const failedRefresh = new UnityCatalogClient({
    endpoint: 'https://catalog.example.test',
    fetch: async (input) => {
      const url = new URL(input);
      if (url.pathname.endsWith('/tables/main.default.items')) {return Response.json(tablePayload({ storage_location: path }));}
      if (failRefresh) {failRefresh = false; return Response.json({ expiration_time: 1 });}
      return new Response('expired credentials', { status: 403 });
    },
  });
  await assert.rejects(failedRefresh.openTable('main.default.items', { storage: () => storage }), /Unity Catalog request failed \(403\)/);

  const storageWithMissingRead = new Proxy(storage, {
    get(target, property, receiver) {
      if (property === 'read') {return undefined;}
      const value = Reflect.get(target, property, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  let credentials = 0;
  const changedStorage = new UnityCatalogClient({
    endpoint: 'https://catalog.example.test',
    fetch: async (input) => {
      const url = new URL(input);
      if (url.pathname.endsWith('/tables/main.default.items')) {return Response.json(tablePayload({ storage_location: path }));}
      credentials++;
      return Response.json({ expiration_time: credentials === 1 ? 1 : Date.now() + 60_000 });
    },
  });
  await assert.rejects(changedStorage.openTable('main.default.items', {
    storage: (_table, creds) => creds.expiration_time === 1 ? storage : storageWithMissingRead,
  }), { deltaCode: 'INTERNAL_ERROR' });
});

test('reports a storage factory that loses walk support after credential refresh', async (t) => {
  const { path, storage } = await storageFor(t);
  let credentialCalls = 0;
  const noWalk = new Proxy(storage, {
    get(target, property, receiver) {
      if (property === 'walk') {return undefined;}
      const value = Reflect.get(target, property, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  const client = new UnityCatalogClient({
    endpoint: 'https://catalog.example.test',
    fetch: async (input) => {
      const url = new URL(input);
      if (url.pathname.endsWith('/tables/main.default.items')) {return Response.json(tablePayload({ storage_location: path }));}
      credentialCalls++;
      return Response.json({ expiration_time: credentialCalls === 1 ? 1 : Date.now() + 60_000 });
    },
  });
  const table = await client.openTable('main.default.items', {
    storage: (_metadata, credentials) => credentials.expiration_time === 1 ? storage : noWalk,
  });
  await assert.rejects(Array.fromAsync(table._storage.walk('_delta_log')), { deltaCode: 'UNSUPPORTED_FEATURE' });
});

test('origin-only Unity endpoints use one slash before the API path', async () => {
  for (const suffix of ['', '/', '/api/2.1/unity-catalog/']) {
    const paths = [];
    const client = new UnityCatalogClient({
      endpoint: 'https://catalog.example.test' + suffix,
      fetch: async input => {
        paths.push(new URL(input).pathname);
        return Response.json(tablePayload({ full_name: 'main.default.items' }));
      },
    });
    await client.getTable('main.default.items');
    assert.deepEqual(paths, ['/api/2.1/unity-catalog/tables/main.default.items']);
  }
});
