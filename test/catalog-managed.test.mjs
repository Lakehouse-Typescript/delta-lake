import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, FileStorage, openCatalogTable, openTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }] };
const logName = (version) => `_delta_log/${String(version).padStart(20, '0')}.json`;

class TestCatalog {
  latestVersion = 0n;
  commits = new Map();
  proposals = [];
  allowed = new Set();
  id = 'table-id';
  mode = 'inline';
  failure;

  constructor(storage) {this.storage = storage;}

  async resolveTable(name) {
    assert.equal(name, 'catalog.schema.table');
    return { id: this.id, storage: this.storage, latestVersion: this.latestVersion, commits: [...this.commits.values()] };
  }

  async commit(id, proposal) {
    assert.equal(id, this.id);
    this.proposals.push(proposal);
    if (this.failure === 'conflict' || proposal.version !== this.latestVersion + 1n) {return 'conflict';}
    if (this.mode === 'staged') {
      const path = `_delta_log/_staged_commits/${String(proposal.version).padStart(20, '0')}.${randomUUID()}.json`;
      assert.equal(await this.storage.create(path, proposal.contents), true);
      this.commits.set(proposal.version, { version: proposal.version, path });
    } else {this.commits.set(proposal.version, { version: proposal.version, contents: proposal.contents });}
    this.latestVersion = proposal.version;
    if (this.failure === 'unknown') {throw new Error('Response lost');}
    return 'committed';
  }

  async authorizeMaintenance(_id, operation) {return this.allowed.has(operation);}

  async publish(version) {
    const commit = this.commits.get(version);
    const bytes = commit.contents ?? await this.storage.read(commit.path);
    assert.equal(await this.storage.create(logName(version), bytes), true);
    this.commits.delete(version);
  }
}

async function fixture(t) {
  const root = await tempDirectory(t, 'delta-catalog-managed-');
  await createTable(root, schema, { inCommitTimestamps: true, rows: [{ id: 1 }] });
  const path = join(root, logName(0));
  const actions = (await readFile(path, 'utf8')).trim().split('\n').map((line) => JSON.parse(line));
  const protocol = actions.find((action) => action.protocol).protocol;
  protocol.minReaderVersion = 3;
  protocol.readerFeatures = [...(protocol.readerFeatures ?? []), 'catalogManaged'];
  protocol.writerFeatures = [...new Set([...(protocol.writerFeatures ?? []), 'catalogManaged'])];
  await writeFile(path, actions.map((action) => JSON.stringify(action)).join('\n') + '\n');
  const storage = new FileStorage(root);
  return { root, storage, catalog: new TestCatalog(storage) };
}

test('reads inline and staged ratifications and commits only through the catalog', async (t) => {
  const { storage, catalog } = await fixture(t);
  await assert.rejects(openTable(storage), /catalog is required/);
  let table = await openCatalogTable(catalog, 'catalog.schema.table', { schema });
  table = await table.append([{ id: 2 }]);
  assert.equal(catalog.proposals[0].version, 1n);
  assert.ok(catalog.proposals[0].transactionId);
  await assert.rejects(storage.read(logName(1)), { code: 'ENOENT' });
  catalog.mode = 'staged';
  table = await table.append([{ id: 3 }]);
  assert.equal(table.version, 2n);
  await assert.rejects(storage.read(logName(2)), { code: 'ENOENT' });
  await storage.create(logName(1), new TextEncoder().encode('untrusted published copy'));
  await storage.create(logName(9), new TextEncoder().encode('unratified future version'));
  const reopened = await openCatalogTable(catalog, 'catalog.schema.table');
  assert.equal(reopened.version, 2n);
  assert.deepEqual((await reopened.read()).toSorted((a, b) => a.id - b.id), [{ id: 1 }, { id: 2 }, { id: 3 }]);
  assert.equal((await reopened.atVersion(1)).version, 1n);
  assert.equal((await reopened.history({ limit: 1 }))[0].version, 2n);
});

test('handles conflicts and unknown outcomes without deleting committed data', async (t) => {
  const { catalog } = await fixture(t);
  const table = await openCatalogTable(catalog, 'catalog.schema.table');
  catalog.failure = 'conflict';
  await assert.rejects(table.append([{ id: 2 }], { retries: 0 }), { deltaCode: 'COMMIT_CONFLICT' });
  assert.equal(catalog.latestVersion, 0n);
  catalog.failure = 'unknown';
  await assert.rejects(table.append([{ id: 3 }]), { deltaCode: 'COMMIT_STATE_UNKNOWN' });
  const reopened = await openCatalogTable(catalog, 'catalog.schema.table');
  assert.deepEqual((await reopened.read()).toSorted((a, b) => a.id - b.id), [{ id: 1 }, { id: 3 }]);
});

test('requires catalog approval for maintenance and publication for checkpoints', async (t) => {
  const { catalog } = await fixture(t);
  let table = await openCatalogTable(catalog, 'catalog.schema.table');
  table = await table.append([{ id: 2 }]);
  await assert.rejects(table.optimize(), /not authorized/);
  await assert.rejects(table.vacuum(), /not authorized/);
  await assert.rejects(table.metadataCleanup(), /not authorized/);
  await assert.rejects(table.restore(0), /not authorized/);
  await assert.rejects(table.checkpoint(), /must be published/);
  await catalog.publish(1n);
  assert.match(await table.checkpoint(), /checkpoint/);
  catalog.allowed.add('restore');
  table = await table.restore(0);
  assert.deepEqual(await table.read(), [{ id: 1 }]);
});

test('rejects invalid ratifications and changed table identities', async (t) => {
  const { catalog } = await fixture(t);
  const table = await openCatalogTable(catalog, 'catalog.schema.table');
  catalog.commits.set(0n, { version: 0n, path: '../outside.json' });
  await assert.rejects(table.latest(), { deltaCode: 'INVALID_METADATA' });
  catalog.commits.clear();
  catalog.id = 'replacement';
  await assert.rejects(table.latest(), { deltaCode: 'COMMIT_CONFLICT' });
});

test('rejects a catalog response that omits its latest ratified version', async (t) => {
  const { catalog } = await fixture(t);
  const table = await openCatalogTable(catalog, 'catalog.schema.table');
  await table.append([{ id: 2 }]);
  catalog.latestVersion = 2n;
  await assert.rejects(openCatalogTable(catalog, 'catalog.schema.table'), /Latest ratified Delta version 2 is unavailable/);
  await assert.rejects(table.latest(), /Latest ratified Delta version 2 is unavailable/);
});

test('overlapping catalog listings retain commits published mid-list', async () => {
  const { CatalogStorage } = await import('../dist/catalog-storage.js');
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const name = logName(0).split('/')[1];
  let published = false;
  const catalog = new TestCatalog({
    async list() {
      if (published) {return [{ name }];}
      started.resolve();
      await release.promise;
      return [];
    },
  });
  catalog.commits.set(0n, { version: 0n, contents: new TextEncoder().encode('{}\n') });
  const storage = await CatalogStorage.open(catalog, 'catalog.schema.table');
  const first = storage.list('_delta_log');
  await started.promise;
  published = true;
  catalog.commits.clear();
  const second = await storage.list('_delta_log');
  release.resolve();
  assert.deepEqual(second, [{ name }]);
  assert.deepEqual(await first, second);
});
