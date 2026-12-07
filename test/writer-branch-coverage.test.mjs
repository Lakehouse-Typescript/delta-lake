import assert from 'node:assert/strict';
import { DeleteObjectCommand, GetObjectCommand, HeadObjectCommand, ListObjectsV2Command, PutObjectCommand } from '@aws-sdk/client-s3';
import { test } from 'node:test';
import {
  assignMapping, captureColumnarInput, checkChangeColumns, checkFieldNames, commitPlan,
  partitionValuesFor, preserveRowTracking, rowTrackingSymbol,
} from '../dist/writer.js';
import { S3Storage } from '../dist/s3-storage.js';
import { prepareCommitSettings } from '../dist/writer-commit-settings.js';

const field = (name, type = 'integer', nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const schema = (...fields) => ({ type: 'struct', fields });
const baseProtocol = { minReaderVersion: 1, minWriterVersion: 2 };
const baseSchema = schema(field('id', 'integer', false));

function plan(overrides = {}) {
  const tableSchema = overrides.schema ?? baseSchema;
  const metadata = overrides.metadata ?? {
    id: 'table', format: { provider: 'parquet', options: {} }, schemaString: JSON.stringify(tableSchema),
    partitionColumns: [], configuration: {},
  };
  return {
    operation: 'WRITE', version: 0n, protocol: baseProtocol, metadata, schema: tableSchema, rows: [], actions: [],
    ...overrides,
  };
}

function storage(options = {}) {
  const files = new Map();
  const calls = [];
  return {
    files,
    calls,
    async create(key, bytes) {
      calls.push(key);
      if (options.fail?.(key)) {return false;}
      if (files.has(key)) {return false;}
      files.set(key, Uint8Array.from(bytes));
      return true;
    },
    async remove(key) { files.delete(key); },
    async list(directory) {
      const prefix = directory ? `${directory}/` : '';
      return [...files.keys()].flatMap((key) => {
        if (!key.startsWith(prefix)) {return [];}
        const name = key.slice(prefix.length);
        return !name || name.includes('/') ? [] : [{ name }];
      });
    },
    async read(key) {
      if (!files.has(key) && options.read) {return options.read(key);}
      if (!files.has(key)) {throw Object.assign(new Error(`missing ${key}`), { code: 'ENOENT' });}
      return files.get(key);
    },
  };
}

function conditionalWriteProbe(command, state) {
  const key = command.input?.Key ?? '';
  if (!key.includes('.delta-lake-ts-condition-check-')) {return;}
  if (command instanceof DeleteObjectCommand) {return { result: {} };}
  if (!(command instanceof PutObjectCommand)) {return;}
  state.writes++;
  if (state.writes === 1) {return { result: {} };}
  const error = new Error('conditional writes are enforced');
  error.name = 'PreconditionFailed';
  error.$metadata = { httpStatusCode: 412 };
  return { error };
}

test('validates schema helpers and maps nested fields while preserving existing metadata', () => {
  const layout = schema(
    field('id', 'integer', false, { custom: 'keep' }),
    field('details', { type: 'struct', fields: [field('name', 'string')] }),
    field('items', { type: 'array', elementType: { type: 'map', keyType: 'string',
      valueType: { type: 'struct', fields: [field('value', 'long')] } } }),
  );
  checkChangeColumns(layout);
  assert.throws(() => checkChangeColumns(schema(field('_COMMIT_TIMESTAMP'))), /Reserved Change Data Feed column/);
  checkFieldNames(layout, false);
  checkFieldNames(schema(field('a b')), true);
  assert.throws(() => checkFieldNames(schema(field('a b')), false), /Invalid Delta write column name/);
  assert.throws(() => checkFieldNames(schema(field('__proto__')), false), /Invalid Delta write column name/);
  assert.throws(() => checkFieldNames(schema(field('bad\0name')), true), /Invalid Delta write column name/);

  const mapped = assignMapping(layout, 10);
  assert.equal(mapped.maxId, 15);
  assert.equal(mapped.schema.fields[0].metadata.custom, 'keep');
  assert.equal(mapped.schema.fields[0].metadata['delta.columnMapping.id'], 11);
  assert.equal(mapped.schema.fields[1].type.fields[0].metadata['delta.columnMapping.id'], 13);
  assert.equal(mapped.schema.fields[2].type.elementType.valueType.fields[0].metadata['delta.columnMapping.id'], 15);
  assert.throws(() => assignMapping(schema(field('id')), 2_147_483_647), /column IDs are exhausted/);

  const partition = field('region', 'string', true, { 'delta.columnMapping.physicalName': 'col-region' });
  assert.deepEqual(partitionValuesFor({ region: 'west' }, [partition], 'name'), { 'col-region': 'west' });
  assert.deepEqual(partitionValuesFor({}, [], 'none'), {});
  assert.deepEqual(partitionValuesFor({ id: 7 }, [field('id')], 'none'), { id: '7' });
});

test('captures typed and generic column inputs once and validates their shape', () => {
  const input = { rowCount: 2, columns: {
    id: new Int32Array([1, 2]), wide: new BigInt64Array([3n, 4n]), label: { 0: 'a', 1: null, length: 2 }, absent: undefined,
  } };
  const captured = captureColumnarInput(input);
  assert.notStrictEqual(captured, input);
  assert.notStrictEqual(captured.columns.id, input.columns.id);
  assert.notStrictEqual(captured.columns.wide, input.columns.wide);
  assert.deepEqual(captured.columns.label, ['a', null]);
  assert.equal(captured.columns.absent, undefined);
  assert.strictEqual(captureColumnarInput(captured), captured);
  assert.deepEqual(captureColumnarInput({ rowCount: 0, columns: {} }), { rowCount: 0, columns: {} });
  assert.throws(() => captureColumnarInput({ rowCount: -1, columns: {} }), /columnar row count/);
  assert.throws(() => captureColumnarInput({ rowCount: 1.5, columns: {} }), /columnar row count/);
  assert.throws(() => captureColumnarInput({ rowCount: 1, columns: [] }), /column vectors by name/);
  assert.throws(() => captureColumnarInput({ rowCount: 1, columns: { value: null } }), /invalid vector length/);
  assert.throws(() => captureColumnarInput({ rowCount: 1, columns: { value: [1, 2] } }), /invalid vector length/);

  const row = { id: 1 };
  preserveRowTracking(row, { rowId: 8n, rowCommitVersion: 3n });
  assert.deepEqual(row[rowTrackingSymbol], { rowId: 8n, rowCommitVersion: 3n });
  assert.equal(Object.keys(row).includes(String(rowTrackingSymbol)), false);
});

test('commits writer plans and rejects unsupported metadata before writing files', async () => {
  const output = storage();
  const actions = await commitPlan(output, plan({ rows: [{ id: 1 }], maxRowsPerFile: 1 }));
  assert.ok(actions.some(({ add }) => add));
  assert.ok(output.calls.some((key) => key.endsWith('.parquet')));
  assert.ok([...output.files.keys()].some((key) => key.endsWith('.json')));
  await assert.rejects(commitPlan({}, plan()), /read-only/);
  await assert.rejects(commitPlan(storage(), plan({ maxRowsPerFile: 0 })), /maxRowsPerFile/);
  await assert.rejects(commitPlan(storage(), plan({ rowIdHighWaterMark: -2n })), /row ID high-water mark/);
  await assert.rejects(commitPlan(storage(), plan({
    metadata: { ...plan().metadata, configuration: { 'delta.enableRowTracking': 'true' } },
  })), /requires the rowTracking writer feature/);
  await assert.rejects(commitPlan(storage(), plan({
    protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking', 'domainMetadata'] },
    metadata: { ...plan().metadata, configuration: { 'delta.enableRowTracking': 'true', 'delta.rowTrackingSuspended': 'true' } },
  })), /cannot be enabled while row tracking is suspended/);
  await assert.rejects(commitPlan(storage(), plan({
    protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking', 'domainMetadata'] },
    metadata: { ...plan().metadata, configuration: { 'delta.enableRowTracking': 'true',
      'delta.rowTracking.materializedRowIdColumnName': 'same', 'delta.rowTracking.materializedRowCommitVersionColumnName': 'SAME' } },
  })), /Invalid Delta materialized row-tracking column names/);
  await assert.rejects(commitPlan(storage(), plan({
    protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking', 'domainMetadata'] },
    metadata: { ...plan().metadata, configuration: { 'delta.enableRowTracking': 'true',
      'delta.rowTracking.materializedRowIdColumnName': 'id', 'delta.rowTracking.materializedRowCommitVersionColumnName': 'version' } },
  })), /distinct from table columns/);
  assert.throws(() => prepareCommitSettings(plan({
    metadata: { ...plan().metadata, configuration: { 'delta.dataSkippingNumIndexedCols': 'many' } },
  })), /greater than or equal to -1/);
  assert.throws(() => prepareCommitSettings(plan({
    protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['clustering', 'domainMetadata'] },
  })), /clustering metadata/);
  const statisticsSchema = schema(field('id'), field('label', 'string'));
  const unlimitedStatistics = prepareCommitSettings(plan({
    schema: statisticsSchema,
    metadata: { ...plan().metadata, schemaString: JSON.stringify(statisticsSchema),
      configuration: { 'delta.dataSkippingNumIndexedCols': '-1' } },
  }));
  assert.deepEqual(unlimitedStatistics.indexedNames, ['id', 'label']);
  const unknownStatistics = prepareCommitSettings(plan({
    metadata: { ...plan().metadata, configuration: { 'delta.dataSkippingStatsColumns': 'missing' } },
  }));
  assert.deepEqual(unknownStatistics.indexedNames, []);
  assert.throws(() => prepareCommitSettings(plan({
    protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['clustering', 'domainMetadata'] },
    metadata: { ...plan().metadata, partitionColumns: ['id'] },
    clusteringColumns: [],
  })), /cannot be combined with partition columns/);
});

test('handles partitions, row tracking ranges, and invalid or unavailable file counts', async () => {
  const partitionSchema = schema(field('id', 'integer', false), field('part', 'string', false));
  const partitionMetadata = { ...plan().metadata, schemaString: JSON.stringify(partitionSchema), partitionColumns: ['part'] };
  const partitioned = storage();
  const partitionActions = await commitPlan(partitioned, plan({ schema: partitionSchema, metadata: partitionMetadata,
    rows: [{ id: 1, part: 'a' }, { id: 2, part: 'b' }] }));
  assert.deepEqual(partitionActions.filter(({ add }) => add).map(({ add }) => add.partitionValues), [{ part: 'a' }, { part: 'b' }]);
  const partitionOnly = schema(field('part', 'string', false));
  const onlyMetadata = { ...plan().metadata, schemaString: JSON.stringify(partitionOnly), partitionColumns: ['part'] };
  assert.ok((await commitPlan(storage(), plan({ schema: partitionOnly, metadata: onlyMetadata, rows: [{ part: 'a' }] })))
    .some(({ add }) => add));

  const trackedProtocol = { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking', 'domainMetadata'] };
  const trackedMetadata = { ...plan().metadata, configuration: { 'delta.enableRowTracking': 'true',
    'delta.rowTracking.materializedRowIdColumnName': '_rid', 'delta.rowTracking.materializedRowCommitVersionColumnName': '_rver' } };
  const existing = { path: 'existing.parquet', size: 1, dataChange: false, partitionValues: {}, stats: '{"numRecords":2}' };
  const tracked = await commitPlan(storage(), plan({ protocol: trackedProtocol, metadata: trackedMetadata,
    actions: [{ add: existing }], rowIdHighWaterMark: 10n }));
  assert.equal(tracked.find(({ add }) => add)?.add.baseRowId, 11n);
  assert.equal(tracked.find(({ add }) => add)?.add.defaultRowCommitVersion, 0n);

  const range = { ...existing, baseRowId: 5n, defaultRowCommitVersion: 0n };
  await assert.rejects(commitPlan(storage(), plan({ protocol: trackedProtocol, metadata: trackedMetadata,
    actions: [{ add: range }] })), /high-water mark does not cover/);
  const advanced = await commitPlan(storage(), plan({ protocol: trackedProtocol, metadata: trackedMetadata,
    actions: [{ add: range }], allowRowTrackingHighWaterMarkAdvance: true }));
  assert.ok(advanced.some(({ domainMetadata }) => domainMetadata?.domain === 'delta.rowTracking'));

  const suspended = await commitPlan(storage(), plan({
    protocol: trackedProtocol,
    metadata: { ...plan().metadata, configuration: { 'delta.rowTrackingSuspended': 'true' } },
    actions: [{ add: { ...existing, baseRowId: 2n, defaultRowCommitVersion: 0n } }],
  }));
  assert.equal(suspended.find(({ add }) => add)?.add.baseRowId, undefined);
  const invalidCount = { ...existing, size: 12, stats: 'invalid-json' };
  await assert.rejects(commitPlan({ async create() { return true; }, async list() { return []; }, async read() { throw new Error('read failed'); } }, plan({
    protocol: trackedProtocol, metadata: trackedMetadata, actions: [{ add: invalidCount }],
  })), /read failed/);

  const exhaustedPlan = (rowIdHighWaterMark, count) => plan({
    protocol: trackedProtocol,
    metadata: { ...plan().metadata, id: 'coverage-row-id-limit' },
    rowIdHighWaterMark,
    actions: [{ add: {
      path: 'existing.parquet', size: 1, dataChange: false, partitionValues: {},
      stats: JSON.stringify({ numRecords: count }),
    } }],
  });
  await assert.rejects(commitPlan(storage(), exhaustedPlan(9_223_372_036_854_775_807n, 1)), /row IDs are exhausted/);
  await assert.rejects(commitPlan(storage(), exhaustedPlan(9_223_372_036_854_775_806n, 2)), /row IDs are exhausted/);

  const domainFiles = new Map();
  const domainActions = await commitPlan({
    async list() { return []; },
    async create(key, bytes) { domainFiles.set(key, Uint8Array.from(bytes)); return true; },
  }, plan({
    protocol: trackedProtocol,
    metadata: { ...plan().metadata, id: 'stale-row-tracking-domain' },
    actions: [{ domainMetadata: {
      domain: 'delta.rowTracking', configuration: '{"rowIdHighWaterMark":-1}', removed: false,
    } }],
    rowIdHighWaterMark: -1n,
    rowTrackingDomainMetadataPresent: true,
  }));
  assert.equal(domainActions.some(({ domainMetadata: domain }) => domain?.domain === 'delta.rowTracking'), false);
  assert.equal(domainFiles.size, 1);
});

test('supports columnar plans, sidecar collisions, and unknown publication outcomes', async () => {
  await assert.rejects(commitPlan(storage(), plan({ columnar: { rowCount: -1, columns: {} } })), /columnar row count/);
  await assert.rejects(commitPlan(storage(), plan({ columnar: { rowCount: 1, columns: { other: [1] } } })), /Unknown Delta column/);
  await assert.rejects(commitPlan(storage(), plan({ columnar: { rowCount: 1, columns: { id: [1, 2] } } })), /invalid vector length/);
  const failed = storage({ fail: (key) => key.endsWith('.json') });
  await assert.rejects(commitPlan(failed, plan({ rows: [{ id: 1 }] })), /may have been published/);
  assert.equal([...failed.files.keys()].some((key) => key.endsWith('.parquet')), true);
  const unsupported = plan({ columnar: { rowCount: 1, columns: { id: new Int32Array([1]) } }, changes: [{ id: 1 }] });
  await assert.rejects(commitPlan(storage(), unsupported), /Columnar append currently supports tables without change data feed/);

  const sidecarStorage = {
    async list() { return []; },
    async create() { return false; },
    async stat(key) {
      if (key === 'sidecar.dv') {return { size: 20 };}
      throw Object.assign(new Error(`missing ${key}`), { code: 'ENOENT' });
    },
    async read() { assert.fail('size mismatch should short circuit the content read'); },
  };
  await assert.rejects(commitPlan(sidecarStorage, plan({ sidecars: [{ key: 'sidecar.dv', bytes: Uint8Array.of(1) }] })),
    /deletion vector file path collision/);
});

test('accepts identical data-file bytes when create reports a lost upload response', async () => {
  const files = new Map();
  let loseResponse = true;
  const storage = {
    async create(key, bytes) {
      if (files.has(key)) {return false;}
      files.set(key, Uint8Array.from(bytes));
      if (key.endsWith('.parquet') && loseResponse) {loseResponse = false; return false;}
      return true;
    },
    async read(key) {
      const bytes = files.get(key);
      if (!bytes) {throw Object.assign(new Error(`missing ${key}`), { code: 'ENOENT' });}
      return bytes;
    },
    async list() {return [];},
    async stat(key) {
      const bytes = files.get(key);
      if (!bytes) {throw Object.assign(new Error(`missing ${key}`), { code: 'ENOENT' });}
      return { size: bytes.byteLength };
    },
    async remove(key) { files.delete(key); },
  };

  const actions = await commitPlan(storage, plan({ rows: [{ id: 1 }] }));
  assert.ok(actions.some(({ add }) => add));
  assert.equal([...files.keys()].filter((key) => key.endsWith('.parquet')).length, 1);
  assert.equal([...files.keys()].some((key) => key.endsWith('.json')), true);
});

test('retries an S3 conditional conflict and reports a concurrent Delta commit', async () => {
  const schemaValue = schema(field('id', 'integer', false));
  const metadata = {
    id: 'table', format: { provider: 'parquet', options: {} }, schemaString: JSON.stringify(schemaValue),
    partitionColumns: [], configuration: {},
  };
  const conflictingCommit = new TextEncoder().encode('{"commitInfo":{"txnId":"other-writer"}}\n');
  let puts = 0;
  const probe = { writes: 0 };
  const client = {
    async send(command) {
      const result = conditionalWriteProbe(command, probe);
      if (result) {
        if (result.error) {throw result.error;}
        return result.result;
      }
      if (command instanceof ListObjectsV2Command) {return { Contents: [], IsTruncated: false };}
      if (command instanceof PutObjectCommand) {
        if (command.input.Key.endsWith('.json')) {puts++;}
        const error = new Error('conditional request conflict');
        error.name = 'ConditionalRequestConflict';
        error.$metadata = { httpStatusCode: 409 };
        throw error;
      }
      if (command instanceof HeadObjectCommand) {
        if (puts < 3) {
          const error = new Error('not found');
          error.name = 'NotFound';
          error.$metadata = { httpStatusCode: 404 };
          throw error;
        }
        return { ContentLength: conflictingCommit.byteLength };
      }
      if (command instanceof GetObjectCommand) {
        return { Body: { async transformToByteArray() { return conflictingCommit; } } };
      }
      throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
    },
  };
  const s3 = new S3Storage({ bucket: 'bucket', client });

  await assert.rejects(commitPlan(s3, plan({ metadata, schema: schemaValue })), /already exists/);
  assert.equal(puts, 3);
});

test('preserves staged files when an S3 conditional conflict has unknown outcome', async () => {
  let logPuts = 0;
  const deleted = [];
  const probe = { writes: 0 };
  const client = {
    async send(command) {
      const result = conditionalWriteProbe(command, probe);
      if (result) {
        if (result.error) {throw result.error;}
        return result.result;
      }
      if (command instanceof ListObjectsV2Command) {return { Contents: [], IsTruncated: false };}
      if (command instanceof PutObjectCommand && command.input.Key.endsWith('.json')) {
        logPuts++;
        const error = new Error('conditional request conflict');
        error.name = 'ConditionalRequestConflict';
        error.$metadata = { httpStatusCode: 409 };
        throw error;
      }
      if (command instanceof PutObjectCommand) {return {};}
      if (command instanceof HeadObjectCommand) {
        const error = new Error('not found');
        error.name = 'NotFound';
        error.$metadata = { httpStatusCode: 404 };
        throw error;
      }
      if (command instanceof DeleteObjectCommand) {deleted.push(command.input.Key); return {};}
      throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
    },
  };
  const s3 = new S3Storage({ bucket: 'bucket', client });

  await assert.rejects(commitPlan(s3, plan({ rows: [{ id: 1 }] })), (error) => error.deltaCode === 'COMMIT_STATE_UNKNOWN');
  assert.equal(logPuts, 3);
  assert.deepEqual(deleted, []);
});

test('keeps data files when an S3 409 resolves to this writer commit', async () => {
  let logPuts = 0;
  const deleted = [];
  let ownCommit;
  const probe = { writes: 0 };
  const client = {
    async send(command) {
      const result = conditionalWriteProbe(command, probe);
      if (result) {
        if (result.error) {throw result.error;}
        return result.result;
      }
      if (command instanceof ListObjectsV2Command) {return { Contents: [], IsTruncated: false };}
      if (command instanceof PutObjectCommand && command.input.Key.endsWith('.json')) {
        logPuts++;
        ownCommit = Uint8Array.from(command.input.Body);
        const error = new Error('conditional request conflict');
        error.name = 'ConditionalRequestConflict';
        error.$metadata = { httpStatusCode: 409 };
        throw error;
      }
      if (command instanceof PutObjectCommand) {return {};}
      if (command instanceof HeadObjectCommand) {
        const error = new Error('not found');
        error.name = 'NotFound';
        error.$metadata = { httpStatusCode: 404 };
        throw error;
      }
      if (command instanceof GetObjectCommand) {
        return { Body: { async transformToByteArray() { return ownCommit; } } };
      }
      if (command instanceof DeleteObjectCommand) {deleted.push(command.input.Key); return {};}
      throw new Error(`Unexpected S3 command: ${command.constructor.name}`);
    },
  };
  const s3 = new S3Storage({ bucket: 'bucket', client });

  const actions = await commitPlan(s3, plan({ rows: [{ id: 1 }] }));
  assert.ok(actions.some(({ commitInfo }) => commitInfo?.txnId));
  assert.equal(logPuts, 3);
  assert.deepEqual(deleted, []);
});

test('writes multi-column partition values and retains numeric row tracking on removals', async () => {
  const partitionSchema = schema(
    field('id', 'integer', false), field('region', 'string', false), field('year', 'integer', false),
  );
  const partitionMetadata = { ...plan().metadata, schemaString: JSON.stringify(partitionSchema), partitionColumns: ['region', 'year'] };
  const written = await commitPlan(storage(), plan({
    schema: partitionSchema, metadata: partitionMetadata,
    rows: [{ id: 1, region: 'west', year: 2024 }, { id: 2, region: 'east', year: 2025 }],
  }));
  assert.deepEqual(written.filter(({ add }) => add).map(({ add }) => add.partitionValues).sort((a, b) => a.region.localeCompare(b.region)), [
    { region: 'east', year: '2025' }, { region: 'west', year: '2024' },
  ]);

  const trackingProtocol = { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking', 'domainMetadata'] };
  const removed = await commitPlan(storage(), plan({
    protocol: trackingProtocol,
    remove: [{ path: 'old.parquet', size: 1, dataChange: true, partitionValues: {}, baseRowId: 6, defaultRowCommitVersion: 0 }],
    rowTrackingDomainMetadataPresent: true,
  }));
  assert.equal(removed.find(({ remove }) => remove)?.remove.baseRowId, 6n);
  assert.equal(removed.find(({ remove }) => remove)?.remove.defaultRowCommitVersion, 0n);
});

test('omits removed tracking ranges while row tracking is suspended and permits absent vectors', async () => {
  const trackingProtocol = { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking', 'domainMetadata'] };
  const suspended = await commitPlan(storage(), plan({
    protocol: trackingProtocol,
    metadata: { ...plan().metadata, configuration: { 'delta.rowTrackingSuspended': 'true' } },
    remove: [{ path: 'old.parquet', size: 1, dataChange: true, partitionValues: {}, baseRowId: 6, defaultRowCommitVersion: 0 }],
    rowTrackingDomainMetadataPresent: true,
  }));
  const remove = suspended.find(({ remove }) => remove)?.remove;
  assert.equal(remove.baseRowId, undefined);
  assert.equal(remove.defaultRowCommitVersion, undefined);

  const optionalSchema = schema(field('label', 'string'));
  const written = await commitPlan(storage(), plan({
    schema: optionalSchema,
    metadata: { ...plan().metadata, schemaString: JSON.stringify(optionalSchema) },
    columnar: { rowCount: 1, columns: { label: undefined } },
  }));
  assert.equal(written.filter(({ add }) => add).length, 1);
});

test('rejects invalid tracking ranges and plans large typed column batches', async () => {
  const trackingProtocol = { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking', 'domainMetadata'] };
  await assert.rejects(commitPlan(storage(), plan({
    protocol: trackingProtocol,
    remove: [{ path: 'bad.parquet', size: 1, dataChange: true, partitionValues: {}, baseRowId: -1 }],
  })), /Invalid Delta row-tracking base row ID/);

  const rowCount = 65_536;
  const values = Int32Array.from({ length: rowCount }, (_, index) => index);
  const large = await commitPlan(storage(), plan({
    columnar: { rowCount, columns: { id: values } }, maxRowsPerFile: rowCount,
  }));
  assert.equal(large.filter(({ add }) => add).length, 1);
});

test('applies statistics limits, codec names, and data file collision handling', async () => {
  const layout = schema(field('id', 'integer', false), field('label', 'string'));
  const configured = await commitPlan(storage(), plan({
    schema: layout,
    metadata: { ...plan().metadata, schemaString: JSON.stringify(layout), configuration: {
      'delta.parquet.compression.codec': 'snappy', 'delta.dataSkippingStatsColumns': 'id',
    } },
    rows: [{ id: 7, label: 'seven' }],
  }));
  const add = configured.find(({ add }) => add)?.add;
  assert.match(add.path, /\.snappy\.parquet$/);
  assert.deepEqual(JSON.parse(add.stats), {
    numRecords: 1, nullCount: { id: 0 }, minValues: { id: 7 }, maxValues: { id: 7 },
  });

  const collision = {
    async create(key) { return !key.endsWith('.parquet'); },
    async list() {return [];},
    async remove() {},
  };
  await assert.rejects(commitPlan(collision, plan({ rows: [{ id: 1 }] })), /Delta data file path collision/);
});
