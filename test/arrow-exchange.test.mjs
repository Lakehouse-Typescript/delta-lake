import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decimal, field as arrowField, list, mapType, recordBatchFromArrays, struct, timestamp, vectorFromArray } from 'arrow-typescript';
import { createTable, s, VARIANT_NULL, variantScalarValue } from 'delta-typescript';
import { variantDecode, variantEncode } from 'parquet-typescript/internal';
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
  assert.deepEqual(batches[0].schema.fields[1].type, decimal(20, 2));
  assert.equal(batches[0].schema.fields[2].type, 'date32');
  assert.equal(batches[0].getChild('id').get(0), inputRows[0].id);

  const copied = await destination.appendArrowBatches(batches);
  assert.equal(copied.files().length, 1);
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
  const vector = vectorFromArray([1, 2], 'int32');
  const batch = recordBatchFromArrays({ id: vector });

  await assert.rejects(table.appendArrow(batch), {
    deltaCode: 'INVALID_ARGUMENT',
    message: 'Arrow column id does not match its Delta type',
  });
});

test('rejects malformed Arrow map entries before reading their values', () => {
  const type = { type: 'map', keyType: 'string', valueType: 'long', valueContainsNull: true };
  const schema = { type: 'struct', fields: [field('labels', type)] };
  const map = (fields) => ({ kind: 'map', child: { type: { kind: 'struct', fields } } });
  const key = { name: 'key', type: 'utf8' };
  const value = { name: 'value', type: 'int64' };
  for (const fields of [[key], [key, value, value]]) {
    const batch = {
      numRows: 1, columns: [{}], schema: { fields: [{ name: 'labels' }] },
      getChild: () => ({ type: map(fields), get: () => assert.fail('read invalid map') }),
    };
    assert.throws(() => arrowBatchToColumnar(batch, schema), { deltaCode: 'INVALID_ARGUMENT' });
  }
});

test('stops reading an Arrow vector as soon as staging is cancelled', async t => {
  const table = await createTable(await tempDirectory(t, 'delta-arrow-stop-'), {
    type: 'struct', fields: [field('id', 'integer', false)],
  });
  const controller = new AbortController();
  let reads = 0;
  const batch = {
    numRows: 10_000, columns: [{}], schema: {fields: [{name: 'id'}]},
    getChild: () => ({type: 'int32', get(i) {reads++; return i;}}),
  };
  await assert.rejects(table.appendArrowBatches([batch], {
    maxRowsPerFile: 2, signal: controller.signal, onProgress: () => controller.abort(),
  }), {name: 'AbortError'});
  assert.equal(reads, 2);
  assert.equal((await table.latest()).version, 0n);
});

test('Arrow scans preserve Variant scalar types while JavaScript reads expose their values', async (t) => {
  const root = await tempDirectory(t, 'delta-arrow-variant-');
  const uuid = variantScalarValue({ type: 'uuid', value: '123e4567-e89b-12d3-a456-426614174000' });
  const float = variantScalarValue({ type: 'float', value: 1.25 });
  const time = variantScalarValue({ type: 'time', value: 123456789n });
  const payloads = [uuid, float, time, { list: [uuid, float, time] }, VARIANT_NULL, null];
  const values = [uuid.value, float.value, time.value, { list: [uuid.value, float.value, time.value] }, VARIANT_NULL, null];
  const types = s.struct({
    id: s.integer(), payload: s.variant().nullable(), nested: s.array(s.variant()), profile: s.variant(),
  });
  const profile = { uuid, float, time };
  const source = await createTable(`${root}/source`, types, {
    rows: payloads.map((payload, id) => ({ id, payload, nested: [uuid, float, time], profile })),
    rowTracking: true, variantShredding: true,
  });
  assert.deepEqual((await source.read()).map((row) => row.payload), values);
  assert.deepEqual((await source.readColumnar()).columns.payload, values);
  const columnar = await Array.fromAsync(source.scanColumnar({ batchSize: 2 }));
  assert.deepEqual(columnar.flatMap((batch) => batch.columns.payload), values);
  assert.deepEqual(columnar[0].columns.nested[0], [uuid.value, float.value, time.value]);

  function check(batches) {
    const decoded = [];
    for (const batch of batches) {
      for (let i = 0; i < batch.numRows; i++) {
        const payload = batch.getChild('payload').get(i);
        assert.deepEqual(variantDecode.decodeVariant(batch.getChild('profile').get(i)), profile);
        decoded.push(payload === null ? null : variantDecode.decodeVariant(payload) ?? VARIANT_NULL);
        assert.deepEqual(batch.getChild('nested').get(i).map((v) => variantDecode.decodeVariant(v)), [uuid, float, time]);
      }
    }
    assert.deepEqual(decoded, payloads);
  }
  const batches = await Array.fromAsync(source.scanArrow({ batchSize: 2 }));
  check(batches);
  check(await Array.fromAsync(source.scanArrow({
    columns: ['payload', 'nested', 'profile'], includeRowTracking: true, where: (row) => row.id >= 0,
  })));
  const destination = await createTable(`${root}/destination`, types);
  const copied = await destination.appendArrowBatches(batches);
  check(await Array.fromAsync(copied.scanArrow()));
});

test('Arrow imports retain the original Variant integer widths', async (t) => {
  const root = await tempDirectory(t, 'delta-arrow-variant-widths-');
  const type = struct([arrowField('metadata', 'binary', false), arrowField('value', 'binary', false)]);
  const { metadata } = variantEncode.encodeVariant(null);
  // The same value encoded as INT8, INT16 and INT32.
  const values = [Uint8Array.of(12, 42), Uint8Array.of(16, 42, 0), Uint8Array.of(20, 42, 0, 0, 0)];
  const payload = vectorFromArray(values.map((value) => ({ metadata, value })), type);
  const batch = recordBatchFromArrays({ payload });
  const types = s.struct({ payload: s.variant() });
  const one = await createTable(`${root}/one`, types);
  const stream = await createTable(`${root}/stream`, types);
  for (const table of [await one.appendArrow(batch), await stream.appendArrowBatches([batch])]) {
    assert.deepEqual(await table.read(), values.map(() => ({ payload: 42n })));
    const [output] = await Array.fromAsync(table.scanArrow());
    assert.deepEqual(values.map((_, i) => output.getChild('payload').get(i).value), values);
  }
});

test('Arrow timestamp units convert exactly across Delta row and streaming writes', async (t) => {
  const root = await tempDirectory(t, 'delta-arrow-times-');
  const schema = { type: 'struct', fields: [
    field('instant', 'timestamp'), field('wall', 'timestamp_ntz'),
  ] };
  const batch = recordBatchFromArrays({
    instant: vectorFromArray([-1234n, null, 0n], timestamp('ms', 'America/New_York')),
    wall: vectorFromArray([123000n, -1000n, null], timestamp('ns')),
  });
  const expected = [
    { instant: -1234000n, wall: 123n },
    { instant: null, wall: -1n },
    { instant: 0n, wall: null },
  ];
  const table = await createTable(root + '/events', schema, { rows: [] });
  const first = await table.appendArrow(batch);
  assert.deepEqual(await first.read(), expected);
  const second = await createTable(root + '/stream', schema, { rows: [] });
  assert.deepEqual(await (await second.appendArrowBatches([batch])).read(), expected);
});

test('Arrow timestamps keep independent units in structs, lists and maps', () => {
  const nested = struct([
    arrowField('times', list(timestamp('s'))),
    arrowField('log', mapType('utf8', timestamp('ns', '+05:30'))),
  ]);
  const batch = recordBatchFromArrays({
    info: vectorFromArray([{ times: [-2n, null], log: [['a', 1000n]] }, null], nested),
  });
  const schema = { type: 'struct', fields: [field('info', { type: 'struct', fields: [
    field('log', { type: 'map', keyType: 'string', valueType: 'timestamp', valueContainsNull: true }),
    field('times', { type: 'array', elementType: 'timestamp_ntz', containsNull: true }),
  ] })] };
  assert.deepEqual(arrowBatchToColumnar(batch, schema).columns.info, [
    { times: [-2000000n, null], log: new Map([['a', 1n]]) }, null,
  ]);
});

test('Arrow timestamp conversion rejects precision loss, overflow and timezone mismatches', () => {
  const convert = (value, arrow, type = 'timestamp') => arrowBatchToColumnar(
    recordBatchFromArrays({ ts: vectorFromArray([value], arrow) }),
    { type: 'struct', fields: [field('ts', type)] },
  );
  for (const n of [-1001n, 1n]) {
    assert.throws(() => convert(n, timestamp('ns', 'UTC')), /microsecond/);
  }
  assert.throws(() => convert(1n << 62n, timestamp('s', 'UTC')), /64-bit/);
  assert.throws(() => convert(0n, timestamp('us')), /does not match/);
  assert.throws(() => convert(0n, timestamp('ms', 'UTC'), 'timestamp_ntz'), /does not match/);
});
