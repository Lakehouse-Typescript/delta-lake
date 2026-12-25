import assert from 'node:assert/strict';
import { readFile, readdir, stat, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, DeltaCommitConflictError, DeltaCommitOutcomeUnknownError, FileStorage, openTable, s } from '../dist/index.js';
import { assertParquetRowGroup, assertWritableParquetGroups, maxParquetGroupRows, parquetFileRowLimit, parquetRowCount } from '../dist/parquet-limits.js';
import { prepareCommitSettings } from '../dist/writer-commit-settings.js';
import { parquetWriterProperties } from '../dist/parquet-write-options.js';
import { stageRewriteEvents } from '../dist/writer-rewrite.js';
import { editJsonLines } from './edit-json-lines.mjs';
import { tempDirectory } from './temp-directory.mjs';

const log = (version) => `_delta_log/${String(version).padStart(20, '0')}.json`;
const directory = (t) => tempDirectory(t, 'delta-confirmed-');
const ordered = (rows) => rows.toSorted((a, b) => a.id - b.id);
const dataFiles = async (path) => (await readdir(path, { recursive: true })).filter((key) => key.startsWith('part-') && key.endsWith('.parquet'));

test('serializes only Delta schema fields, including nested builders', async (t) => {
  const path = await directory(t);
  const schema = s.struct({ id: s.integer(), profile: s.struct({ name: s.string().nullable() }).nullable() });
  let table = await createTable(path, schema, { rows: [{ id: 1, profile: { name: 'Ada' } }] });
  const actions = (await readFile(join(path, log(0)), 'utf8')).trim().split('\n').map(JSON.parse);
  const stored = JSON.parse(actions.find(({ metaData }) => metaData).metaData.schemaString);
  assert.deepEqual(Object.keys(stored), ['type', 'fields']);
  assert.deepEqual(Object.keys(stored.fields[1].type), ['type', 'fields']);
  table = await table.addColumns([{ name: 'extra', type: 'string', nullable: true, metadata: {} }]);
  assert.deepEqual(await table.read(), [{ id: 1, profile: { name: 'Ada' }, extra: null }]);
});

test('accepts Spark row-tracking domain metadata on append and update', async (t) => {
  const path = await directory(t);
  const schema = s.struct({ id: s.integer(), label: s.string() });
  await createTable(path, schema, { rowTracking: true, rows: [{ id: 1, label: 'one' }] });
  await editJsonLines(join(path, log(0)), (actions) => {
    const action = actions.find(({ domainMetadata }) => domainMetadata?.domain === 'delta.rowTracking');
    const configuration = JSON.parse(action.domainMetadata.configuration);
    action.domainMetadata.configuration = JSON.stringify({ ...configuration, domainName: 'delta.rowTracking' });
  });
  let table = await openTable(path);
  table = await table.append([{ id: 2, label: 'two' }]);
  table = await table.update({ where: 'id = 1', values: { label: 'updated' } });
  const rows = ordered(await table.read({ includeRowTracking: true }));
  assert.equal(rows[0].label, 'updated');
  assert.deepEqual(rows.map(({ _metadata }) => _metadata.row_id), [0n, 1n]);
  assert.deepEqual(rows.map(({ _metadata }) => _metadata.row_commit_version), [2n, 1n]);
});

test('merges omitted nullable values and preserves null structs in untouched rows', async (t) => {
  const schema = s.struct({
    id: s.integer(), date: s.date().nullable(), amount: s.decimal(8, 2).nullable(),
    items: s.array(s.string()).nullable(), labels: s.map(s.string(), s.string()).nullable(),
    profile: s.struct({ name: s.string().nullable() }).nullable(),
  });
  let table = await createTable(await directory(t), schema);
  table = await table.merge([{ id: 1 }], { keys: ['id'] });
  assert.deepEqual(await table.read(), [{ id: 1, date: null, amount: null, items: null, labels: null, profile: null }]);

  for (const mode of ['keys', 'expression']) {
    const target = s.struct({ id: s.integer(), value: s.integer() });
    const source = s.struct({ id: s.integer(), value: s.integer(), profile: s.struct({ name: s.string().nullable() }).nullable() });
    let evolving = await createTable(await directory(t), target, {
      rows: [{ id: 1, value: 1 }, { id: 2, value: 2 }], changeDataFeed: true, rowTracking: true,
    });
    const clause = mode === 'keys' ? { keys: ['id'] } : {
      on: 'source.id = target.id', whenMatched: [{ action: 'update' }], whenNotMatched: [{ action: 'insert' }],
    };
    evolving = await evolving.merge([{ id: 1, value: 3, profile: { name: 'updated' } }], {
      ...clause, sourceSchema: source, evolveSchema: true,
    });
    assert.deepEqual(ordered(await evolving.read()), [
      { id: 1, value: 3, profile: { name: 'updated' } }, { id: 2, value: 2, profile: null },
    ]);
    assert.deepEqual((await Array.fromAsync(evolving.changes(1, 1))).map(({ _change_type }) => _change_type).sort(),
      ['update_postimage', 'update_preimage']);
  }
});

test('reuses staged append files through repeated conflicts and assigns fresh row IDs', async (t) => {
  const path = await directory(t);
  class RacingStorage extends FileStorage {
    remaining = 0;
    dataWrites = 0;
    async create(key, bytes) {
      if (key.startsWith('part-')) {this.dataWrites++;}
      if (this.remaining && /^_delta_log\/\d{20}\.json$/.test(key)) {
        const id = 10 + this.remaining--;
        await (await openTable(path)).append([{ id }], { retries: 0 });
      }
      return super.create(key, bytes);
    }
  }
  const storage = new RacingStorage(path);
  const table = await createTable(storage, s.struct({ id: s.integer() }), { rowTracking: true, rows: [{ id: 0 }] });
  storage.dataWrites = 0;
  storage.remaining = 3;
  const appended = await table.append([{ id: 99 }], { retries: 4 });
  assert.equal(storage.dataWrites, 1);
  assert.equal(appended.version, 4n);
  const rows = await appended.read({ includeRowTracking: true });
  assert.deepEqual(rows.map(({ id }) => id).sort((a, b) => a - b), [0, 11, 12, 13, 99]);
  assert.equal(new Set(rows.map(({ _metadata }) => _metadata.row_id)).size, 5);
  assert.equal(rows.find(({ id }) => id === 99)._metadata.row_commit_version, 4n);
  assert.equal((await appended.operationMetrics()).insertedRows, 1);
  assert.equal((await dataFiles(path)).length, 5);
});

test('reuses files after a conflict during staging and replans when metadata changes', async (t) => {
  for (const changeMetadata of [false, true]) {
    const path = await directory(t);
    class RacingStorage extends FileStorage {
      armed = false;
      dataWrites = 0;
      async create(key, bytes) {
        if (key.startsWith('part-')) {
          this.dataWrites++;
          if (this.armed) {
            this.armed = false;
            const latest = await openTable(path);
            if (changeMetadata) {await latest.setProperties({ 'delta.logRetentionDuration': 'interval 20 days' });}
            else {await latest.append([{ id: 2 }]);}
          }
        }
        return super.create(key, bytes);
      }
    }
    const storage = new RacingStorage(path);
    const table = await createTable(storage, s.struct({ id: s.integer() }), { rows: [{ id: 1 }] });
    storage.dataWrites = 0;
    storage.armed = true;
    const written = await table.append([{ id: 9 }], { retries: 2 });
    assert.equal(storage.dataWrites, changeMetadata ? 2 : 1);
    assert.deepEqual(ordered(await written.read()).map(({ id }) => id), changeMetadata ? [1, 9] : [1, 2, 9]);
    assert.equal((await dataFiles(path)).length, changeMetadata ? 2 : 3);
  }
});

test('reuses optimized files across unrelated appends and preserves row tracking', async (t) => {
  const path = await directory(t);
  class RacingStorage extends FileStorage {
    remaining = 0;
    dataWrites = 0;
    async create(key, bytes) {
      if (key.startsWith('part-')) {this.dataWrites++;}
      if (this.remaining && /^_delta_log\/\d{20}\.json$/.test(key)) {
        const id = 10 + this.remaining--;
        await (await openTable(path)).append([{ id }]);
      }
      return super.create(key, bytes);
    }
  }
  const storage = new RacingStorage(path);
  const table = await createTable(storage, s.struct({ id: s.integer() }), {
    rows: [{ id: 1 }, { id: 2 }], maxRowsPerFile: 1, rowTracking: true, changeDataFeed: true,
  });
  storage.dataWrites = 0;
  storage.remaining = 3;
  const optimized = await table.optimize({ maxRowsPerFile: 100, retries: 4 });
  assert.equal(storage.dataWrites, 1);
  assert.equal(optimized.version, 4n);
  const rows = ordered(await optimized.read({ includeRowTracking: true }));
  assert.deepEqual(rows.map(({ id }) => id), [1, 2, 11, 12, 13]);
  assert.equal(new Set(rows.map(({ _metadata }) => _metadata.row_id)).size, 5);
  assert.deepEqual(rows.slice(0, 2).map(({ _metadata }) => _metadata.row_commit_version), [0n, 0n]);
  assert.equal((await optimized.operationMetrics()).removedFiles, 2);
});

test('replans optimization when a selected file changes', async (t) => {
  const path = await directory(t);
  class RacingStorage extends FileStorage {
    armed = false;
    dataWrites = 0;
    async create(key, bytes) {
      if (key.startsWith('part-')) {this.dataWrites++;}
      if (this.armed && /^_delta_log\/\d{20}\.json$/.test(key)) {
        this.armed = false;
        await (await openTable(path)).update({ where: 'id = 1', values: { id: 3 } });
      }
      return super.create(key, bytes);
    }
  }
  const storage = new RacingStorage(path);
  const table = await createTable(storage, s.struct({ id: s.integer() }), {
    rows: [{ id: 1 }, { id: 2 }], maxRowsPerFile: 1,
  });
  storage.dataWrites = 0;
  storage.armed = true;
  const optimized = await table.optimize({ maxRowsPerFile: 100, retries: 2 });
  assert.ok(storage.dataWrites >= 2);
  assert.deepEqual(ordered(await optimized.read()), [{ id: 2 }, { id: 3 }]);
  assert.deepEqual(ordered(await (await openTable(path)).read()), [{ id: 2 }, { id: 3 }]);
});

test('cleans staged append files after exhausted conflicts and preserves uncertain commits', async (t) => {
  for (const outcome of ['conflict', 'unknown']) {
    const path = await directory(t);
    class RacingStorage extends FileStorage {
      attempts = 0;
      async create(key, bytes) {
        if (/^_delta_log\/\d{20}\.json$/.test(key) && this.attempts >= 0) {
          this.attempts++;
          if (this.attempts === 1) {await (await openTable(path)).append([{ id: 2 }]);}
          else if (outcome === 'unknown') {await super.create(key, bytes); throw new Error('lost response');}
          else {await (await openTable(path)).append([{ id: 3 }]);}
        }
        return super.create(key, bytes);
      }
    }
    const storage = new RacingStorage(path);
    storage.attempts = -1;
    const table = await createTable(storage, s.struct({ id: s.integer() }), { rows: [{ id: 1 }] });
    storage.attempts = 0;
    await assert.rejects(table.append([{ id: 9 }], { retries: 1 }),
      outcome === 'unknown' ? DeltaCommitOutcomeUnknownError : DeltaCommitConflictError);
    const rows = ordered(await (await openTable(path)).read());
    assert.deepEqual(rows.map(({ id }) => id), outcome === 'unknown' ? [1, 2, 9] : [1, 2, 3]);
    assert.equal((await dataFiles(path)).length, 3);
  }
});

test('coalesces rewrite batches into larger files', async (t) => {
  const rows = Array.from({ length: 9000 }, (_, id) => ({ id, value: 0 }));
  let table = await createTable(await directory(t), s.struct({ id: s.integer(), value: s.integer() }), { rows });
  table = await table.update({ where: 'id = 1', values: { value: 1 } });
  assert.equal(table.files().length, 1);
  table = await table.delete({ where: 'id < 900' });
  assert.equal(table.files().length, 1);
  assert.equal((await table.read()).length, 8100);
});

test('bounds rewrite buffers for wide nested rows', async () => {
  const text = 'x'.repeat(9 * 1024 * 1024);
  const batches = [];
  const file = { path: 'part.parquet' };
  async function* events() {
    yield { type: 'begin', file };
    yield { type: 'rows', rows: [{ nested: [text] }, { nested: [text] }] };
    yield { type: 'finish', file, touched: true };
  }
  await stageRewriteEvents(events(), {
    maxRows: 100_000, signal: undefined,
    checkpoint: () => ({ created: 0, actions: 0, rowIdHighWaterMark: -1n, rows: 0, bytes: 0 }),
    discard: async () => {},
    write: async (rows) => {batches.push(rows.length);},
    finish: async () => {},
    markMutation: () => {},
  });
  assert.deepEqual(batches, [1, 1]);
});

test('validates Unicode and bounds UTF-8 strings on row and column writes', async (t) => {
  const schema = s.struct({ id: s.integer(), text: s.string(), nested: s.array(s.string()).nullable() });
  const path = await directory(t);
  await assert.rejects(createTable(path, schema, { maxStringBytes: 3, rows: [{ id: 0, text: '😀' }] }), /maxStringBytes/);
  let table = await createTable(path, schema, { rows: [{ id: 1, text: '😀' }], maxStringBytes: 4 });
  await assert.rejects(table.append([{ id: 2, text: '\ud800' }]), /valid Unicode/);
  await assert.rejects(table.append([{ id: 2, text: 'ok', nested: ['éé'] }], { maxStringBytes: 3 }), /maxStringBytes/);
  await assert.rejects(table.append([{ id: 2, text: 'ok' }], { maxStringBytes: 0 }), /maxStringBytes/);
  table = await table.append([{ id: 2, text: 'é', nested: ['abc'] }], { maxStringBytes: 3 });
  const flat = await createTable(await directory(t), s.struct({ id: s.integer(), text: s.string() }));
  await assert.rejects(flat.append({ rowCount: 1, columns: { id: [1], text: ['\udfff'] } }), /valid Unicode/);
  await assert.rejects(flat.append({ rowCount: 1, columns: { id: [1], text: ['😀'] } }, { maxStringBytes: 3 }), /maxStringBytes/);
  assert.equal((await table.read()).length, 2);
  assert.equal((await flat.latest()).version, 0n);
});

test('returns typed numeric column vectors and checks Parquet group limits', async (t) => {
  const table = await createTable(await directory(t), s.struct({ id: s.integer(), count: s.long(), optional: s.integer().nullable() }), {
    rows: [{ id: 1, count: 10n, optional: null }, { id: 2, count: 20n, optional: 3 }],
  });
  const { columns } = await table.readColumnar();
  assert.deepEqual(columns.id, Int32Array.of(1, 2));
  assert.deepEqual(columns.count, BigInt64Array.of(10n, 20n));
  assert.deepEqual(columns.optional, [null, 3]);
  const filtered = await table.readColumnar({ where: 'id = 2' });
  assert.deepEqual(filtered.columns.id, Int32Array.of(2));
  const batches = await Array.fromAsync(table.scanColumnar({ batchSize: 1 }));
  assert.equal(batches.length, 2);
  assert.deepEqual(batches[0].columns.id, Int32Array.of(1));
  assert.doesNotThrow(() => assertParquetRowGroup({ num_rows: 1n, columns: [] }));
  assert.throws(() => assertParquetRowGroup({ num_rows: 1_048_577n, columns: [] }), { deltaCode: 'CORRUPT_DATA' });
  assert.throws(() => assertWritableParquetGroups([{ num_rows: 1_048_577n, columns: [] }]), { deltaCode: 'INVALID_ARGUMENT' });
  assert.equal(parquetFileRowLimit(Array.from({ length: 32 }, () => ({ type: 'integer' }))), 524_288);
  assert.throws(() => parquetRowCount({ num_rows: 10n, row_groups: [{ num_rows: 1n }] }), { deltaCode: 'CORRUPT_DATA' });
  const settings = prepareCommitSettings({
    operation: 'WRITE', version: 1n, protocol: table.protocol, metadata: table.metadata,
    schema: table.schema, rows: [], maxRowsPerFile: maxParquetGroupRows + 1,
  });
  assert.equal(settings.maxRows, maxParquetGroupRows);
  assert.equal(parquetWriterProperties({ pageRowLimit: maxParquetGroupRows + 1 })['write.parquet.page-row-limit'], '1048576');
});

test('vacuum preserves files restored while candidates are being planned', async (t) => {
  const path = await directory(t);
  let restore;
  class RacingStorage extends FileStorage {
    async *walk(...args) {
      if (restore) {const run = restore; restore = undefined; await run();}
      yield* super.walk(...args);
    }
  }
  const storage = new RacingStorage(path);
  let table = await createTable(storage, s.struct({ id: s.integer() }), { rows: [{ id: 1 }] });
  const original = table.files()[0].path;
  table = await table.delete({ where: 'id = 1' });
  const old = new Date('2000-01-01T00:00:00Z');
  await utimes(join(path, original), old, old);
  await writeFile(join(path, 'orphan.parquet'), 'expired');
  await utimes(join(path, 'orphan.parquet'), old, old);
  await new Promise((resolve) => setTimeout(resolve, 10));
  restore = async () => {await (await openTable(path)).restore(0);};
  assert.deepEqual(await table.vacuum({ retentionHours: 0, enforceRetention: false }), ['orphan.parquet']);
  assert.ok((await stat(join(path, original))).isFile());
  assert.deepEqual(await (await openTable(path)).read(), [{ id: 1 }]);
});

test('reuses transactional columnar files and reports each conflict before publishing the marker', async (t) => {
  const path = await directory(t);
  class RacingStorage extends FileStorage {
    remaining = 0;
    async create(key, bytes) {
      if (this.remaining && key.endsWith('.json')) {
        await (await openTable(path)).append([{ id: this.remaining-- }]);
      }
      return super.create(key, bytes);
    }
  }
  const storage = new RacingStorage(path);
  const table = await createTable(storage, s.struct({ id: s.integer() }), { rowTracking: true });
  storage.remaining = 2;
  const transaction = { appId: 'orders:0', version: 9007199254740993n };
  const retries = [];
  let writes = 0;
  const result = await table.append({ columns: { id: Int32Array.of(3, 4) }, rowCount: 2 }, {
    transaction, maxRowsPerFile: 1, onProgress: () => writes++, onRetry: event => retries.push(event),
  });
  assert.equal(writes, 2);
  assert.deepEqual(retries.map(e => [e.retry, e.conflictVersion, e.reusedFiles, e.transactionSkipped]),
    [[1, 1n, 2, false], [2, 2n, 2, false]]);
  const metrics = await result.operationMetrics();
  assert.equal(metrics.insertedRows, 2);
  for (const event of retries) {
    assert.ok(event.refreshMs >= 0 && event.backoffMs >= 0 && event.backoffMs <= 20);
    assert.equal(event.reusedBytes, metrics.outputBytes);
  }
  const reopened = await openTable(path);
  assert.equal(reopened.transactionVersion(transaction.appId), transaction.version);
  assert.equal((await reopened.append([{ id: 99 }], { transaction })).version, 3n);
  const rows = ordered(await reopened.read({ includeRowTracking: true }));
  assert.deepEqual(rows.map(row => row.id), [1, 2, 3, 4]);
  assert.equal(new Set(rows.map(row => row._metadata.row_id)).size, 4);
  assert.deepEqual(rows.slice(2).map(row => row._metadata.row_commit_version), [3n, 3n]);
});

test('cleans losing transaction files when another writer commits the same or a higher version', async (t) => {
  for (const version of [7, 8]) {
    const path = await directory(t);
    const appId = 'orders:1';
    class RacingStorage extends FileStorage {
      async create(key, bytes) {
        if (key === log(1)) {
          await (await openTable(path)).append([{ id: 1 }], { transaction: { appId, version } });
        }
        return super.create(key, bytes);
      }
    }
    const table = await createTable(new RacingStorage(path), s.struct({ id: s.integer() }));
    const events = [];
    const result = await table.append([{ id: 2 }], {
      transaction: { appId, version: 7 }, onRetry: event => events.push(event),
    });
    assert.deepEqual(events.map(e => [e.transactionSkipped, e.reusedFiles, e.reusedBytes]), [[true, 0, 0]]);
    assert.equal(result.version, 1n);
    assert.equal(result.transactionVersion(appId), BigInt(version));
    assert.deepEqual(await result.read(), [{ id: 1 }]);
    assert.equal((await dataFiles(path)).length, 1);
  }
});
