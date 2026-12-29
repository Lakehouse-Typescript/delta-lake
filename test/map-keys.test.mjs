import assert from 'node:assert/strict';
import { test } from 'node:test';
import { field, recordBatchFromArrays, struct, vectorFromArray } from 'arrow-typescript';
import { createTable, openTable, s } from 'delta-typescript';
import { writableDeltaSource } from 'delta-typescript/sql';
import { tempDirectory } from './temp-directory.mjs';

const duplicate = { deltaCode: 'INVALID_ARGUMENT', message: /Duplicate Delta map key/ };
const schema = s.struct({ labels: s.map(s.long(), s.string().nullable()) });
const original = { labels: new Map([[1n, 'one']]) };

test('map keys must stay unique after conversion to their Delta type', async t => {
  const root = await tempDirectory(t, 'delta-map-keys-');
  const bytes = Uint8Array.of(10, 20, 30);
  for (const [name, type, left, right] of [
    ['string', s.string(), '__proto__', '__proto__'],
    ['long', s.long(), 1, 1n],
    ['decimal', s.decimal(8, 2), '1.0', '01.00'],
    ['date', s.date(), '2026-1-1', new Date('2026-01-01')],
    ['timestamp', s.timestamp(), 0n, '1970-01-01T01:00:00+01:00'],
    ['float', s.float(), 16_777_216, 16_777_217],
    ['double', s.double(), -0, 0],
    ['nan', s.double(), NaN, NaN],
    ['binary', s.binary(), bytes.subarray(1), Uint8Array.of(20, 30)],
    ['array', s.array(s.long().nullable()), [1, null], [1n, undefined]],
    ['struct', s.struct({ id: s.long(), x: s.binary() }), { id: 1, x: bytes }, { x: bytes.slice(), id: 1n }],
    ['map', s.map(s.string(), s.long()), [['a', 1], ['b', 2]], [['b', 2n], ['a', 1n]]],
  ]) {
    const path = root + '/' + name;
    const table = await createTable(path, s.struct({ labels: s.map(type, s.string()) }));
    await assert.rejects(table.append([{ labels: [[left, 'first'], [right, 'second']] }]), duplicate, name);
    assert.equal((await openTable(path)).version, 0n, name);
  }
});

test('nested duplicate keys stop row, column, stream and mutation writes before commit', async t => {
  const path = await tempDirectory(t, 'delta-nested-map-');
  const nested = s.struct({ batches: s.array(schema) });
  const row = { batches: [original] };
  const table = await createTable(path, nested, { rows: [row] });
  const bad = { batches: [{ labels: new Map([[1, 'a'], [1n, 'b']]) }] };
  const batch = r => ({ rowCount: 1, columns: { batches: [r.batches] } });
  await assert.rejects(table.append([bad], { sourceSchema: nested }), duplicate);
  await assert.rejects(table.append(batch(bad)), duplicate);
  await assert.rejects(table.overwriteBatches([batch(row), batch(bad)], { maxRowsPerFile: 1 }), duplicate);
  await assert.rejects(table.update({ where: () => true, values: bad }), duplicate);
  const reopened = await openTable(path);
  assert.equal(reopened.version, table.version);
  assert.deepEqual(await reopened.read(), [row]);
});

test('Arrow and SQL preserve duplicate entries until map key validation', async t => {
  const path = await tempDirectory(t, 'delta-map-adapters-');
  const table = await createTable(path, schema, { rows: [original] });
  const type = { kind: 'map', keysSorted: false, child: field('entries', struct([
    field('key', 'int64', false), field('value', 'utf8', true),
  ]), false) };
  const entries = [[1n, 'first'], [1n, 'second']];
  const batch = recordBatchFromArrays({ labels: vectorFromArray([entries], type) });
  await assert.rejects(table.appendArrow(batch, { sourceSchema: schema }), duplicate);
  await assert.rejects(table.appendArrowBatches([batch]), duplicate);
  const sql = writableDeltaSource(table);
  const labels = { kind: 'map', entries };
  const rows = async function* () { yield [labels]; };
  await assert.rejects(sql.append({ columns: sql.columns, rows: rows() }), duplicate);
  await assert.rejects(sql.mutate({ type: 'update', where: { op: 'runtime', evaluate: () => true },
    update: () => ({ labels }) }), duplicate);
  assert.equal((await openTable(path)).version, table.version);
  assert.deepEqual(await table.read(), [original]);
  const valid = [[1n, 'first'], [2n, null]];
  await sql.append({ columns: sql.columns, rows: (async function* () { yield [{ kind: 'map', entries: valid }]; })() });
  assert.deepEqual((await (await openTable(path)).read()).find(row => row.labels.size === 2).labels, new Map(valid));
});

test('distinct composite keys keep their values and order through Parquet and Arrow', async t => {
  const root = await tempDirectory(t, 'delta-map-roundtrip-');
  const type = s.struct({ labels: s.map(s.struct({
    id: s.long(), parts: s.array(s.string()), bytes: s.binary(), score: s.double().nullable(),
  }), s.string().nullable()) });
  const base = { id: 9007199254740992n, parts: ['a,b', 'c'], bytes: Uint8Array.of(1, 2), score: null };
  const labels = new Map([
    [base, 'one'], [{ ...base, id: base.id + 1n }, 'two'], [{ ...base, parts: ['a', 'b,c'] }, 'three'],
    [{ ...base, bytes: Uint8Array.of(1, 3) }, 'four'], [{ ...base, score: NaN }, null],
  ]);
  const source = await createTable(root + '/source', type, { rows: [{ labels }] });
  const target = await createTable(root + '/target', type);
  await target.appendArrowBatches(source.scanArrow());
  const [row] = await (await openTable(root + '/target')).read();
  assert.deepEqual([...row.labels], [...labels]);
});
