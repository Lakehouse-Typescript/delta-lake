import assert from 'node:assert/strict';
import { test } from 'node:test';
import { vectorFromArray } from 'apache-arrow';
import { RecordBatch } from 'apache-arrow/recordbatch';
import { Int32 } from 'apache-arrow/type';
import { createTable } from 'delta-typescript';
import { arrowBatchToColumnar } from '../dist/arrow-exchange-read.js';
import { tempDirectory } from './temp-directory.mjs';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });
const schema = {
  type: 'struct',
  fields: [
    field('id', 'long', false),
    field('amount', 'decimal(20,2)'),
    field('day', 'date'),
    field('ts', 'timestamp'),
    field('ntz', 'timestamp_ntz'),
    field('profile', {
      type: 'struct',
      fields: [
        field('city', 'string'),
        field('scores', { type: 'array', elementType: 'integer', containsNull: true }),
      ],
    }),
    field('tags', { type: 'map', keyType: 'string', valueType: 'long', valueContainsNull: true }),
    field('payload', 'variant'),
  ],
};

const inputRows = [
  {
    id: 9_007_199_254_740_993n,
    amount: '123456789012345.67',
    day: '1969-12-31',
    ts: 1_234_567_890_123_456n,
    ntz: -1_234_567_890_123_456n,
    profile: { city: 'Berlin', scores: [1, null, 3] },
    tags: new Map([['x', 4n], ['missing', null]]),
    payload: { ok: true, nested: [1, 'two'] },
  },
  {
    id: 2n,
    amount: '98765432109876.54',
    day: '2024-02-29',
    ts: 1n,
    ntz: 0n,
    profile: { city: null, scores: [7, 8] },
    tags: new Map([['z', 8n]]),
    payload: null,
  },
];

test('scanArrow emits typed RecordBatches and appendArrowBatches preserves Delta values', async (t) => {
  const root = await tempDirectory(t, 'delta-arrow-exchange-');
  const source = await createTable(`${root}/source`, schema, { rows: inputRows });
  const destination = await createTable(`${root}/destination`, schema, { rows: [] });
  const batches = await Array.fromAsync(source.scanArrow({ batchSize: 1 }));

  assert.equal(batches.length, 2);
  assert.deepEqual(batches[0].schema.fields.map(({ name }) => name), schema.fields.map(({ name }) => name));
  assert.equal(batches[0].schema.fields[1].type.toString(), 'Decimal[20e+2]');
  assert.equal(batches[0].schema.fields[2].type.toString(), 'Date32<DAY>');
  assert.equal(batches[0].getChild('id').data[0].values[0], inputRows[0].id);

  const copied = await destination.appendArrowBatches(batches);
  assert.deepEqual(await copied.read(), await source.read());
});

test('appendArrow accepts a RecordBatch with a source schema', async (t) => {
  const root = await tempDirectory(t, 'delta-arrow-single-');
  const source = await createTable(`${root}/source`, schema, { rows: inputRows.slice(0, 1) });
  const destination = await createTable(`${root}/destination`, schema, { rows: [] });
  const [batch] = await Array.fromAsync(source.scanArrow({ batchSize: 4 }));

  assert.ok(batch);
  const copied = await destination.appendArrow(batch, { sourceSchema: schema });
  assert.deepEqual(await copied.read(), inputRows.slice(0, 1));
});

test('appendArrow APIs preserve values from a sliced RecordBatch', async (t) => {
  const root = await tempDirectory(t, 'delta-arrow-sliced-');
  const source = await createTable(`${root}/source`, schema, { rows: inputRows });
  const columnarDestination = await createTable(`${root}/columnar-destination`, schema, { rows: [] });
  const rowDestination = await createTable(`${root}/row-destination`, schema, { rows: [] });
  const [batch] = await Array.fromAsync(source.scanArrow({ batchSize: inputRows.length }));

  assert.ok(batch);
  const sliced = batch.slice(1, 2);
  assert.equal(sliced.numRows, 1);
  const columnarCopy = await columnarDestination.appendArrowBatches([sliced]);
  const rowCopy = await rowDestination.appendArrow(sliced, { sourceSchema: schema });

  assert.deepEqual(await columnarCopy.read(), inputRows.slice(1));
  assert.deepEqual(await rowCopy.read(), inputRows.slice(1));
});

test('appendArrowBatches preserves undefined values for omitted table columns', async (t) => {
  const root = await tempDirectory(t, 'delta-arrow-omitted-column-');
  const compactSchema = {
    type: 'struct',
    fields: [field('id', 'long', false), field('label', 'string')],
  };
  const source = await createTable(`${root}/source`, compactSchema, { rows: [{ id: 1n, label: 'one' }] });
  const destination = await createTable(`${root}/destination`, compactSchema, { rows: [] });
  const [batch] = await Array.fromAsync(source.scanArrow({ columns: ['id'], batchSize: 4 }));

  assert.ok(batch);
  assert.deepEqual(arrowBatchToColumnar(batch, compactSchema).columns.label, [undefined]);
  const copied = await destination.appendArrowBatches([batch]);
  assert.deepEqual(await copied.read(), [{ id: 1n, label: null }]);
});

test('appendArrow rejects a RecordBatch whose Arrow type does not match Delta', async (t) => {
  const root = await tempDirectory(t, 'delta-arrow-type-check-');
  const table = await createTable(`${root}/table`, {
    type: 'struct',
    fields: [field('id', 'long', false)],
  }, { rows: [] });
  const vector = vectorFromArray([1, 2], new Int32());
  const batch = new RecordBatch({ id: vector.data[0] });

  await assert.rejects(table.appendArrow(batch), {
    deltaCode: 'INVALID_ARGUMENT',
    message: 'Arrow column id does not match its Delta type',
  });
});
