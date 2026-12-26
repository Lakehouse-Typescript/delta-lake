import assert from 'node:assert/strict';
import { readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  createTable, DeltaCommitConflictError, DeltaCommitOutcomeUnknownError, FileStorage, openTable, s,
} from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = s.struct({ id: s.integer() });

async function tablePath(t) {
  return join(await tempDirectory(t, 'delta-write-reliability-'), 'table');
}

async function dataFiles(path) {
  return (await readdir(path, { recursive: true })).filter((name) => name.endsWith('.parquet')).sort();
}

for (const columnMapping of ['name', 'id']) {
  test(`rejects stale appends after a mapped column is replaced (${columnMapping})`, async (t) => {
    const path = await tablePath(t);
    const layout = s.struct({ id: s.integer(), label: s.string().nullable() });
    const original = await createTable(path, layout, { columnMapping, rows: [{ id: 1, label: 'old' }] });
    const untyped = await openTable(path);
    const dropped = await original.dropColumn('label');
    const current = await dropped.addColumns([layout.fields[1]]);
    const files = await dataFiles(path);
    const transaction = { appId: 'loader', version: 1 };
    for (const stale of [original, untyped]) {
      await assert.rejects(stale.append([{ id: 2, label: 'stale' }], { transaction }), { deltaCode: 'COMMIT_CONFLICT' });
    }
    const reopened = await openTable(path, { schema: layout });
    assert.equal(reopened.version, current.version);
    assert.equal(reopened.transactionVersion(transaction.appId), undefined);
    assert.deepEqual(await reopened.read(), [{ id: 1, label: null }]);
    assert.deepEqual(await dataFiles(path), files);
    const written = await reopened.append([{ id: 2, label: 'new' }], { transaction });
    assert.deepEqual(await written.read({ where: 'id = 2' }), [{ id: 2, label: 'new' }]);
  });
}

test('rejects swapped nested columns before consuming a transactional stream', async (t) => {
  const path = await tablePath(t);
  const layout = s.struct({ items: s.array(s.struct({ left: s.integer(), right: s.integer() })) });
  const original = await createTable(path, layout, { columnMapping: 'name' });
  const rename = (table, from, to) => table.renameColumn(['items', 'element', from], to);
  const first = await rename(original, 'left', 'tmp');
  const second = await rename(first, 'right', 'left');
  const current = await rename(second, 'tmp', 'right');
  let consumed = false;
  async function* input() {
    consumed = true;
    yield { rowCount: 1, columns: { items: [[{ left: 1, right: 2 }]] } };
  }
  await assert.rejects(original.appendBatches(input(), { transaction: { appId: 'stream', version: 1 } }),
    { deltaCode: 'COMMIT_CONFLICT' });
  assert.equal(consumed, false);
  assert.equal((await openTable(path)).version, current.version);
});

test('retries appends across compatible mapped column additions', async (t) => {
  const original = await createTable(await tablePath(t), schema, { columnMapping: 'id' });
  await original.addColumns(s.struct({ extra: s.string().nullable() }).fields);
  const written = await original.append([{ id: 1 }]);
  assert.equal(written.version, 2n);
  assert.deepEqual(await written.read(), [{ id: 1, extra: null }]);
});

test('honors cancellation before creating or writing a table', async (t) => {
  const path = await tablePath(t);
  const controller = new AbortController();
  const reason = new Error('cancelled');
  controller.abort(reason);
  await assert.rejects(createTable(path, schema, { rows: [{ id: 1 }], signal: controller.signal }), (error) => error === reason);
  await assert.rejects(stat(path), { code: 'ENOENT' });

  const table = await createTable(path, schema);
  await assert.rejects(table.append([], { signal: controller.signal }), (error) => error === reason);
  await assert.rejects(table.overwrite([], { signal: controller.signal }), (error) => error === reason);
  assert.equal((await table.latest()).version, 0n);
});

test('cleans staged files when progress cancels creation or mutation', async (t) => {
  const path = await tablePath(t);
  const controller = new AbortController();
  const reason = new Error('stop writing');
  let progress = 0;
  await assert.rejects(createTable(path, schema, {
    rows: [{ id: 1 }, { id: 2 }], maxRowsPerFile: 1, signal: controller.signal,
    onProgress: () => {progress++; controller.abort(reason);},
  }), (error) => error === reason);
  assert.ok(progress > 0);
  assert.deepEqual(await dataFiles(path), []);

  const table = await createTable(path, schema, { rows: [{ id: 1 }] });
  const originalFiles = await dataFiles(path);
  for (const operation of ['append', 'update', 'overwrite']) {
    const next = new AbortController();
    const options = {
      signal: next.signal, maxRowsPerFile: 1,
      onProgress: () => next.abort(reason),
    };
    let write;
    if (operation === 'append') {write = table.append([{ id: 2 }, { id: 3 }], options);}
    else if (operation === 'update') {write = table.update({ ...options, where: 'id = 1', values: { id: 2 } });}
    else {write = table.overwrite([{ id: 2 }], options);}
    await assert.rejects(write, (error) => error === reason);
    assert.equal((await table.latest()).version, 0n);
    assert.deepEqual(await dataFiles(path), originalFiles);
  }
});

test('reports a commit that has already been published when cancellation arrives', async (t) => {
  const path = await tablePath(t);
  const controller = new AbortController();
  class PublishingStorage extends FileStorage {
    async create(key, contents) {
      const result = await super.create(key, contents);
      if (key === '_delta_log/00000000000000000001.json' && result) {controller.abort();}
      return result;
    }
  }
  const table = await createTable(new PublishingStorage(path), schema, { rows: [{ id: 1 }] });
  const written = await table.append([{ id: 2 }], { signal: controller.signal });
  assert.equal(controller.signal.aborted, true);
  assert.equal(written.version, 1n);
  assert.deepEqual((await written.read()).map(({ id }) => id).sort(), [1, 2]);
});

test('replans opted-in mutations against the latest snapshot', async (t) => {
  const path = await tablePath(t);
  class CompetingStorage extends FileStorage {
    armed = false;
    async create(key, contents) {
      if (this.armed && key === '_delta_log/00000000000000000001.json') {
        this.armed = false;
        await (await openTable(path)).append([{ id: 2 }]);
      }
      return super.create(key, contents);
    }
  }
  const storage = new CompetingStorage(path);
  const table = await createTable(storage, schema, { rows: [{ id: 1 }] });
  storage.armed = true;
  const updated = await table.update({ where: 'id >= 1', values: { id: 9 }, retries: 2 });
  assert.equal(updated.version, 2n);
  assert.deepEqual(await updated.read(), [{ id: 9 }, { id: 9 }]);
  const committed = new Set();
  for (let version = 0; version <= 2; version++) {
    const bytes = await storage.read(`_delta_log/${String(version).padStart(20, '0')}.json`);
    for (const line of new TextDecoder().decode(bytes).trim().split('\n')) {
      const { add } = JSON.parse(line);
      if (add) {committed.add(add.path);}
    }
  }
  assert.deepEqual((await dataFiles(path)).filter((name) => name.startsWith('part-')), [...committed].sort());
});

test('requires explicit replanning and rejects unsafe retry inputs', async (t) => {
  const path = await tablePath(t);
  const original = await createTable(path, schema, { rows: [{ id: 1 }] });
  const latest = await original.append([{ id: 2 }]);
  await assert.rejects(original.delete({ where: 'id = 1' }), DeltaCommitConflictError);
  const removed = await original.delete({ where: 'id >= 1', retries: 1 });
  assert.equal(removed.version, 2n);
  assert.deepEqual(await removed.read(), []);
  const merged = await latest.merge([{ id: 3 }], { keys: ['id'], retries: 1 });
  assert.deepEqual(await merged.read(), [{ id: 3 }]);
  const replaced = await original.overwrite([{ id: 4 }], { retries: 1 });
  assert.deepEqual(await replaced.read(), [{ id: 4 }]);
  let calls = 0;
  await assert.rejects(replaced.delete({ where: () => {calls++; return true;}, retries: 1 }), /without callbacks/);
  await assert.rejects(replaced.update({ where: 'id = 4', values: () => {calls++; return {};}, retries: 1 }), /without callbacks/);
  await assert.rejects(replaced.overwrite([], { schema, retries: 1 }), /schema replacement/);
  await assert.rejects(replaced.delete({ where: 'id = 4', retries: -1 }), /non-negative integer/);
  assert.equal(calls, 0);
  await replaced.addColumns([{ name: 'label', type: 'string', nullable: true, metadata: {} }]);
  await assert.rejects(replaced.delete({ where: 'id = 4', retries: 1 }), { deltaCode: 'COMMIT_CONFLICT' });
});

test('does not retry an unknown publication outcome', async (t) => {
  const path = await tablePath(t);
  class UncertainStorage extends FileStorage {
    attempts = 0;
    async create(key, contents) {
      const result = await super.create(key, contents);
      if (key === '_delta_log/00000000000000000001.json') {
        this.attempts++;
        throw new Error('lost response');
      }
      return result;
    }
  }
  const storage = new UncertainStorage(path);
  const table = await createTable(storage, schema, { rows: [{ id: 1 }] });
  await assert.rejects(table.update({ where: 'id = 1', values: { id: 2 }, retries: 3 }), DeltaCommitOutcomeUnknownError);
  assert.equal(storage.attempts, 1);
  assert.deepEqual(await (await openTable(path)).read(), [{ id: 2 }]);
});

test('twelve retrying increments share a writer without redundant rewrites', async (t) => {
  const table = await createTable(await tablePath(t), schema, { rows: [{ id: 0 }] });
  let calls = 0;
  const writes = await Promise.all(Array.from({ length: 12 }, () => table.update({
    where: () => true,
    values: ({ id }) => {calls++; return { id: id + 1 };},
    retries: 1, retryCallbacks: true,
  })));
  assert.equal(calls, 12);
  assert.deepEqual(await writes.at(-1).read(), [{ id: 12 }]);
});

test('callback replay increments the value committed by a competing writer', async (t) => {
  const path = await tablePath(t);
  class CompetingStorage extends FileStorage {
    async create(key, contents) {
      if (key === '_delta_log/00000000000000000001.json') {
        await (await openTable(path)).update({ where: 'id = 1', values: { id: 10 } });
      }
      return super.create(key, contents);
    }
  }
  const table = await createTable(new CompetingStorage(path), schema, { rows: [{ id: 1 }] });
  const seen = [];
  const updated = await table.update({
    where: () => true, retries: 1, retryCallbacks: true,
    values: ({ id }) => {seen.push(id); return { id: id + 1 };},
  });
  assert.deepEqual(seen, [1, 10]);
  assert.deepEqual(await updated.read(), [{ id: 11 }]);
});

test('queued cancellation and a failed callback leave the next delete runnable', async (t) => {
  const table = await createTable(await tablePath(t), schema, { rows: [{ id: 1 }, { id: 2 }] });
  const controller = new AbortController();
  const options = { retries: 1, retryCallbacks: true };
  const failed = table.update({
    ...options, where: () => true, values: () => {throw new Error('failed patch');},
  });
  let calls = 0;
  const cancelled = table.delete({
    ...options, signal: controller.signal, where: () => {calls++; return true;},
  });
  const next = table.delete({ ...options, where: ({ id }) => id === 1 });
  controller.abort();
  await Promise.all([
    assert.rejects(cancelled, { name: 'AbortError' }),
    assert.rejects(failed, /failed patch/),
  ]);
  assert.equal(calls, 0);
  assert.deepEqual(await (await next).read(), [{ id: 2 }]);
});
