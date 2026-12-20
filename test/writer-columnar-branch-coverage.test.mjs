import assert from 'node:assert/strict';
import { test } from 'node:test';
import { commitPlan, preserveRowTracking } from '../dist/writer.js';
import { VARIANT_NULL } from '../dist/schema.js';

const field = (name, type = 'integer', nullable = true) => ({ name, type, nullable, metadata: {} });
const schema = (...fields) => ({ type: 'struct', fields });

function plan(layout, overrides = {}) {
  const metadata = {
    id: 'table', format: { provider: 'parquet', options: {} }, schemaString: JSON.stringify(layout),
    partitionColumns: [], configuration: {},
  };
  return { operation: 'WRITE', version: 1n, protocol: { minReaderVersion: 1, minWriterVersion: 2 },
    metadata, schema: layout, rows: [], ...overrides };
}

function storage() {
  const files = new Map();
  return {
    files,
    async create(key, bytes) {
      if (files.has(key)) {return false;}
      files.set(key, Uint8Array.from(bytes));
      return true;
    },
    async list(directory) {
      const prefix = directory ? `${directory}/` : '';
      const entries = [...files.keys()].flatMap((key) => {
        if (!key.startsWith(prefix)) {return [];}
        const name = key.slice(prefix.length);
        return !name || name.includes('/') ? [] : [{ name }];
      });
      if (directory === '_delta_log') {entries.push({ name: '00000000000000000000.json' });}
      return entries;
    },
    async remove(key) { files.delete(key); },
  };
}

test('copies supported typed columns and routes one or multiple partition keys', async () => {
  const longSchema = schema(field('id', 'long', false));
  const longStore = storage();
  await commitPlan(longStore, plan(longSchema, { columnar: {
    rowCount: 2, columns: { id: new BigInt64Array([9_007_199_254_740_993n, 7n]) },
  } }));
  assert.ok([...longStore.files.keys()].some((key) => key.endsWith('.parquet')));

  const singleSchema = schema(field('id', 'integer', false), field('region', 'string', false));
  const singlePlan = plan(singleSchema, {
    metadata: { ...plan(singleSchema).metadata, partitionColumns: ['region'] },
    columnar: { rowCount: 3, columns: { id: new Int32Array([1, 2, 3]), region: ['west', 'east', 'west'] } },
    maxRowsPerFile: 1,
  });
  const singleActions = await commitPlan(storage(), singlePlan);
  assert.deepEqual(singleActions.filter(({ add }) => add).map(({ add }) => add.partitionValues).toSorted((a, b) => a.region.localeCompare(b.region)),
    [{ region: 'east' }, { region: 'west' }, { region: 'west' }]);

  const multiSchema = schema(field('id', 'integer', false), field('region', 'string', false), field('bucket', 'integer', false));
  const multiPlan = plan(multiSchema, {
    metadata: { ...plan(multiSchema).metadata, partitionColumns: ['region', 'bucket'] },
    columnar: { rowCount: 2, columns: { id: [1, 2], region: ['west', 'west'], bucket: [1, 2] } },
  });
  const multiActions = await commitPlan(storage(), multiPlan);
  assert.deepEqual(multiActions.filter(({ add }) => add).map(({ add }) => add.partitionValues), [
    { region: 'west', bucket: '1' }, { region: 'west', bucket: '2' },
  ]);
});

test('validates columnar types and writes Variant columns with preserved JSON nulls', async () => {
  const doubles = await commitPlan(storage(), plan(schema(field('ratio', 'double')), {
    columnar: { rowCount: 1, columns: { ratio: [1.25] } },
  }));
  assert.equal(doubles.filter(({ add }) => add).length, 1);
  await assert.rejects(commitPlan(storage(), plan(schema(field('id')), {
    columnar: { rowCount: 1, columns: null },
  })), /column vectors by name/);
  await assert.rejects(commitPlan(storage(), plan(schema(field('id')), {
    columnar: { rowCount: 1, columns: { id: [1.5] } },
  })), /Column id/);

  const layout = schema(field('value', 'variant'));
  const protocol = { minReaderVersion: 3, minWriterVersion: 7,
    readerFeatures: ['variantType'], writerFeatures: ['variantType'] };
  const variantPlan = plan(layout, { protocol, columnar: { rowCount: 3, columns: {
    value: [VARIANT_NULL, { nested: true }, null],
  } } });
  const actions = await commitPlan(storage(), variantPlan);
  assert.equal(actions.find(({ add }) => add)?.add.stats.includes('"nullCount":{"value":1}'), true);
});

test('handles compaction batches that contain column vectors', async () => {
  async function* batches() {
    yield { columnar: { rowCount: 2, columns: { id: new Int32Array([4, 5]) } } };
  }
  const result = await commitPlan(storage(), plan(schema(field('id', 'integer', false)), { compaction: batches() }));
  assert.equal(result.filter(({ add }) => add).length, 1);
});

test('validates column vectors when compaction uses the row fallback', async () => {
  const layout = schema(field('id', 'integer'));
  const compact = (columnar, selectedSchema = layout) => commitPlan(storage(), plan(selectedSchema, {
    writeExpressions: { preserve: (row) => row, insert: (row) => row, identitySchema: () => undefined },
    compaction: (async function* () { yield { columnar }; })(),
  }));
  await assert.rejects(compact({ rowCount: -1, columns: {} }), /columnar row count/);
  await assert.rejects(compact({ rowCount: 1.5, columns: {} }), /columnar row count/);
  await assert.rejects(compact({ rowCount: 1, columns: null }), /column vectors by name/);
  const doubles = await compact({ rowCount: 1, columns: { ratio: [1.25] } }, schema(field('ratio', 'double')));
  assert.equal(doubles.filter(({ add }) => add).length, 1);
  await assert.rejects(compact({ rowCount: 1, columns: { unknown: [1] } }), /Unknown Delta column/);
  await assert.rejects(compact({ rowCount: 1, columns: { id: null } }), /invalid vector length/);
  await assert.rejects(compact({ rowCount: 1, columns: { id: 1 } }), /invalid vector length/);
  await assert.rejects(compact({ rowCount: 1, columns: { id: [1, 2] } }), /invalid vector length/);
  const omitted = await compact({ rowCount: 1, columns: { id: undefined } });
  assert.equal(omitted.filter(({ add }) => add).length, 1);
});

test('preserves materialized row tracking columns while removing a previously tracked file', async () => {
  const layout = schema(field('id', 'integer', false));
  const metadata = { ...plan(layout).metadata, configuration: {
    'delta.enableRowTracking': 'true',
    'delta.rowTracking.materializedRowIdColumnName': '_rid',
    'delta.rowTracking.materializedRowCommitVersionColumnName': '_rver',
  } };
  const row = { id: 9 };
  preserveRowTracking(row, { rowId: 8n, rowCommitVersion: 4n });
  const actions = await commitPlan(storage(), plan(layout, {
    protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['rowTracking', 'domainMetadata'] },
    metadata, rows: [row], rowIdHighWaterMark: 10n,
    remove: [{ path: 'old.parquet', size: 1, dataChange: true, partitionValues: {}, baseRowId: 5, defaultRowCommitVersion: 2 }],
  }));
  assert.equal(actions.find(({ remove }) => remove)?.remove.baseRowId, 5n);
  assert.equal(actions.find(({ remove }) => remove)?.remove.defaultRowCommitVersion, 2n);
  assert.equal(actions.find(({ add }) => add)?.add.baseRowId, 11n);
  assert.ok(actions.some(({ domainMetadata }) => domainMetadata?.domain === 'delta.rowTracking'));
});
