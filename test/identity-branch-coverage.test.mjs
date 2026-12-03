import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable } from '../dist/index.js';
import { bindWriteExpressions, DEFAULT, hasIdentityMetadata } from '../dist/expressions.js';

const identity = (start = 10, step = 2, allowExplicitInsert = false, extra = {}) => ({
  'delta.identity.start': start,
  'delta.identity.step': step,
  'delta.identity.allowExplicitInsert': allowExplicitInsert,
  ...extra,
});
const field = (name, type = 'long', nullable = false, metadata = {}) => ({ name, type, nullable, metadata });
const schema = (...fields) => ({ type: 'struct', fields });
const protocol = { minReaderVersion: 3, minWriterVersion: 7, readerFeatures: [], writerFeatures: ['identityColumns'] };
const metadata = (partitionColumns = [], configuration = {}) => ({ partitionColumns, configuration });
const visible = (row) => Object.fromEntries(Object.entries(row));

async function directory(t) {
  const root = await mkdtemp(join(tmpdir(), 'delta-identity-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test('generates positive and negative identities and preserves trusted values', () => {
  const tableSchema = schema(field('id', 'long', false, identity()), field('name', 'string'));
  assert.equal(hasIdentityMetadata(tableSchema), true);
  assert.equal(hasIdentityMetadata({ type: 'array', containsNull: true, elementType: 'long' }), false);
  assert.equal(hasIdentityMetadata({ type: 'map', keyType: 'string', valueType: tableSchema, valueContainsNull: true }), true);

  const expressions = bindWriteExpressions(protocol, metadata(), tableSchema);
  assert.deepEqual(visible(expressions.insert({ name: 'first' })), { id: 10n, name: 'first' });
  assert.deepEqual(visible(expressions.insert({ id: DEFAULT, name: 'second' })), { id: 12n, name: 'second' });
  assert.equal(expressions.identitySchema().fields[0].metadata['delta.identity.highWaterMark'], 12n);
  assert.throws(() => expressions.insert({ id: 20n }), /Explicit insert.*not allowed/);

  const previous = { id: 12n, name: 'second' };
  assert.deepEqual(visible(expressions.update(previous, { name: 'updated' })), { id: 12n, name: 'updated' });
  assert.throws(() => expressions.update(previous, { id: 14n }), /cannot be updated/);
  const preserved = expressions.preserve(previous);
  assert.deepEqual(visible(expressions.insert(preserved)), previous);

  const negative = bindWriteExpressions(protocol, metadata(), schema(field('id', 'long', false,
    identity(10, -3, true, { 'delta.identity.highWaterMark': 20 }))));
  assert.deepEqual(visible(negative.insert({})), { id: 10n });
  assert.deepEqual(visible(negative.insert({})), { id: 7n });
  assert.deepEqual(visible(negative.insert({ id: 99n })), { id: 99n });
  assert.equal(negative.identitySchema().fields[0].metadata['delta.identity.highWaterMark'], 7n);
});

test('validates identity feature metadata, supported shapes, and signed long bounds', () => {
  const validField = field('id', 'long', false, identity());
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 2 }, metadata(), schema(validField)), /Unsupported Delta identity column/);
  assert.throws(() => bindWriteExpressions(protocol, metadata(), schema(field('id', 'integer', false, identity()))), /Invalid Delta identity column/);
  assert.throws(() => bindWriteExpressions(protocol, metadata(['id']), schema(validField)), /Invalid Delta identity column/);
  assert.throws(() => bindWriteExpressions(protocol, metadata(), schema(field('record', schema(field('id', 'long', false, identity()))))), /Invalid Delta identity column/);
  assert.throws(() => bindWriteExpressions(protocol, metadata(), schema(field('id', 'long', false, identity(1, 1, false, { 'delta.identity.future': true })))), /Unsupported Delta identity metadata/);
  assert.throws(() => bindWriteExpressions(protocol, metadata(), schema(field('id', 'long', false, { 'delta.identity.start': 1 }))), /Inconsistent Delta identity metadata/);
  assert.throws(() => bindWriteExpressions(protocol, metadata(), schema(field('id', 'long', false, identity(1, 0)))), /step cannot be zero/);
  assert.throws(() => bindWriteExpressions(protocol, metadata(), schema(field('id', 'long', false, identity(1, 1, 'false')))), /allowExplicitInsert/);
  assert.throws(() => bindWriteExpressions(
    protocol, metadata(), schema(field('id', 'long', false, identity(1, 2, false, { 'delta.identity.highWaterMark': 4 }))),
  ), /highWaterMark/);
  assert.throws(() => bindWriteExpressions(
    protocol, metadata(), schema(field('id', 'long', false, identity(1, 1, false, { 'delta.identity.start': Number.MAX_SAFE_INTEGER + 1 }))),
  ), /Invalid Delta identity start/);
  assert.throws(() => bindWriteExpressions(protocol, metadata(), schema(field('id', 'long', false, {
    ...identity(), CURRENT_DEFAULT: '1',
  }))), /cannot have a default/);
  assert.throws(() => bindWriteExpressions(protocol, metadata(), schema(field('id', 'long', false, {
    ...identity(), 'delta.generationExpression': '1',
  }))), /cannot have a default or generated expression/);

  const exhausted = bindWriteExpressions(protocol, metadata(), schema(field('id', 'long', false,
    identity(9_223_372_036_854_775_807n, 1))));
  assert.equal(exhausted.insert({}).id, 9_223_372_036_854_775_807n);
  assert.throws(() => exhausted.insert({}), /values are exhausted/);
});

test('rejects identity metadata on evolved nested source fields', () => {
  const nested = schema(field('items', { type: 'array', elementType: schema(field('id', 'long', false, identity())), containsNull: true }));
  assert.throws(() => bindWriteExpressions(protocol, metadata(), nested), /Invalid Delta identity column/);
});

test('persists generated identity values and keeps schema replacement high-water marks', async (t) => {
  const layout = schema(field('id', 'long', false, identity()), field('name', 'string'));
  let table = await createTable(await directory(t), layout, { rows: [{ name: 'first' }] });
  assert.ok(table.protocol.writerFeatures.includes('identityColumns'));
  assert.deepEqual(await table.read(), [{ id: 10n, name: 'first' }]);
  assert.equal(table.schema.fields[0].metadata['delta.identity.highWaterMark'], 10);

  table = await table.append([{ name: 'second' }]);
  assert.deepEqual(await table.read(), [{ id: 10n, name: 'first' }, { id: 12n, name: 'second' }]);
  const lowerMark = table.schema;
  lowerMark.fields[0].metadata['delta.identity.highWaterMark'] = 0n;
  table = await table.overwrite([{ name: 'third' }], { schema: lowerMark });
  assert.deepEqual(await table.read(), [{ id: 14n, name: 'third' }]);
  assert.equal(table.schema.fields[0].metadata['delta.identity.highWaterMark'], 14);

  const higherMark = table.schema;
  higherMark.fields[0].metadata['delta.identity.highWaterMark'] = 20n;
  table = await table.overwrite([{ name: 'fourth' }], { schema: higherMark });
  assert.deepEqual(await table.read(), [{ id: 22n, name: 'fourth' }]);
  assert.equal(table.schema.fields[0].metadata['delta.identity.highWaterMark'], 22);

  const changedStart = table.schema;
  changedStart.fields[0].metadata['delta.identity.start'] = 11;
  await assert.rejects(table.overwrite([{ name: 'invalid' }], { schema: changedStart }), /definition cannot change/);
  const invalidHighWaterMark = table.schema;
  invalidHighWaterMark.fields[0].metadata['delta.identity.highWaterMark'] = 'invalid';
  await assert.rejects(table.overwrite([{ name: 'invalid' }], { schema: invalidHighWaterMark }), /Invalid Delta identity highWaterMark/);
});

test('merges descending identity marks and guards each definition field', async (t) => {
  const descending = await createTable(await directory(t), schema(
    field('id', 'long', false, identity(20, -2, true)), field('name', 'string'),
  ), { rows: [{ name: 'first' }, { name: 'second' }] });
  assert.deepEqual((await descending.read()).map(({ id }) => id), [20n, 18n]);

  const higherSuppliedMark = descending.schema;
  higherSuppliedMark.fields[0].metadata['delta.identity.highWaterMark'] = 40n;
  const preserved = await descending.overwrite([{ name: 'third' }], { schema: higherSuppliedMark });
  assert.equal(preserved.schema.fields[0].metadata['delta.identity.highWaterMark'], 16);
  assert.deepEqual(await preserved.read(), [{ id: 16n, name: 'third' }]);

  const lowerSuppliedMark = preserved.schema;
  lowerSuppliedMark.fields[0].metadata['delta.identity.highWaterMark'] = 10n;
  const lowered = await preserved.overwrite([{ name: 'fourth' }], { schema: lowerSuppliedMark });
  assert.equal(lowered.schema.fields[0].metadata['delta.identity.highWaterMark'], 8);

  const changedStep = lowered.schema;
  changedStep.fields[0].metadata['delta.identity.step'] = -3;
  await assert.rejects(lowered.overwrite([{ name: 'invalid' }], { schema: changedStep }), /definition cannot change/);
  const changedExplicitInsert = lowered.schema;
  changedExplicitInsert.fields[0].metadata['delta.identity.allowExplicitInsert'] = false;
  await assert.rejects(lowered.overwrite([{ name: 'invalid' }], { schema: changedExplicitInsert }), /definition cannot change/);
});
