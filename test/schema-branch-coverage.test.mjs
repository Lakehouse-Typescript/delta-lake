import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  VARIANT_NULL, checkRow, dateFromEpochDays, dateToEpochDays, normalizeField, normalizeRow, normalizeValue,
  parsePartition, serializePartition, timestampParsers,
} from '../dist/schema.js';

const field = (name, type, nullable = true) => ({ name, type, nullable, metadata: {} });

test('covers extended dates, nanosecond timestamps, and variant values', () => {
  assert.match(dateFromEpochDays(-0x80000000), /^-/);
  assert.match(dateFromEpochDays(0x7fffffff), /^\+/);
  assert.throws(() => dateToEpochDays('not-a-date'), /calendar date/);
  assert.throws(() => dateToEpochDays('5881581-01-01'), /outside the signed 32-bit range/);
  assert.equal(timestampParsers.timestampFromNanoseconds(-1n), -1n);
  assert.equal(timestampParsers.timestampFromNanoseconds(-1001n), -2n);
  assert.equal(timestampParsers.timestampFromNanoseconds(1001n), 1n);
  assert.equal(normalizeValue(VARIANT_NULL, 'variant', false), VARIANT_NULL);
  assert.deepEqual(normalizeValue([1, undefined, 3], 'variant', false), [1, null, 3]);
  assert.deepEqual(normalizeValue(Array(1), 'variant', false), [null]);
  assert.deepEqual(normalizeValue({ name: 'value', nested: [1, null] }, 'variant', false), { name: 'value', nested: [1, null] });
  assert.throws(() => normalizeValue(new Date(Number.NaN), 'variant', false), /Invalid date/);
  const cyclic = {};
  cyclic.self = cyclic;
  assert.throws(() => normalizeValue(cyclic, 'variant', false), /acyclic/);
});

test('covers normalized nested values, typed scalars, and row validation', () => {
  const nested = { type: 'struct', fields: [
    field('list', { type: 'array', elementType: 'integer', containsNull: true }),
    field('lookup', { type: 'map', keyType: 'string', valueType: 'long', valueContainsNull: true }),
  ] };
  assert.deepEqual(normalizeValue({ list: [1, null], lookup: { one: 2 } }, nested, false), {
    list: [1, null], lookup: new Map([['one', 2n]]),
  });
  const requiredItems = { ...nested, fields: [
    field('list', { type: 'array', elementType: 'integer', containsNull: false }), nested.fields[1],
  ] };
  assert.throws(() => normalizeValue({ list: [null], lookup: new Map() }, requiredItems, false), /non-nullable/);
  assert.throws(() => normalizeValue([['one']], { type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: false }, false), /Invalid Delta map entry/);
  assert.throws(() => normalizeValue('wrong', { type: 'array', elementType: 'integer', containsNull: false }, false), /Expected a Delta array/);
  assert.throws(() => normalizeValue({}, { type: 'map', keyType: 'integer', valueType: 'integer', valueContainsNull: false }, false), /Expected a Delta map/);
  assert.equal(normalizeValue(127, 'byte', false), 127);
  assert.equal(normalizeValue(-32768, 'short', false), -32768);
  assert.throws(() => normalizeValue(128, 'byte', false), /Invalid value/);
  assert.throws(() => normalizeValue('1.5', 'float', false), /Invalid value/);
  assert.throws(() => normalizeValue('1', 'double', false), /Invalid value/);
  assert.throws(() => normalizeRow(null, { type: 'struct', fields: [] }), /row object/);
  assert.throws(() => checkRow([], new Set()), /row object/);
  assert.throws(() => normalizeField({}, field('id', 'integer', false)), /Column id/);
  assert.equal(normalizeField({ id: 42 }, field('id', 'long', false), true), 42);
});

test('covers partition parsing and serialization edge types', () => {
  assert.equal(parsePartition('NaN', field('value', 'double')), Number.NaN);
  assert.equal(parsePartition('Infinity', field('value', 'float')), Infinity);
  assert.deepEqual(Array.from(parsePartition('xy', field('value', 'binary'))), [120, 121]);
  assert.equal(parsePartition('', field('value', 'integer')), null);
  assert.equal(parsePartition('', field('value', 'binary')), null);
  assert.throws(() => parsePartition('\ud800', field('value', 'binary')), /Invalid value/);
  assert.throws(() => parsePartition('\udc00', field('value', 'binary')), /Invalid value/);
  assert.throws(() => parsePartition('perhaps', field('value', 'boolean')), /Invalid value/);
  assert.throws(() => parsePartition('1', field('value', { type: 'array', elementType: 'integer', containsNull: false })), /Invalid value/);
  assert.throws(() => serializePartition(VARIANT_NULL, field('value', 'variant')), /cannot be partition columns/);
  assert.equal(serializePartition(new Uint8Array(), field('value', 'binary')), null);
  assert.throws(() => serializePartition(Uint8Array.of(0xff), field('value', 'binary')), /valid UTF-8/);
  assert.throws(() => serializePartition('', field('value', 'string')), /empty partition value/);
  assert.equal(serializePartition(-0, field('value', 'double')), '-0.0');
});

test('copies structured Variant inputs and validates timestamp and decimal boundaries', () => {
  const bytes = Uint8Array.of(2, 4);
  const normalizedBytes = normalizeValue(bytes, 'variant', false);
  assert.notStrictEqual(normalizedBytes, bytes);
  assert.deepEqual([...normalizedBytes], [2, 4]);
  assert.equal(normalizeValue(9n, 'variant', false), 9n);
  assert.throws(() => normalizeValue(9_223_372_036_854_775_808n, 'variant', false), /signed 64-bit range/);

  const symbolKey = Symbol('private');
  assert.throws(() => normalizeValue({ value: 1, [symbolKey]: 2 }, 'variant', false), /plain object/);
  assert.throws(() => normalizeValue(Object.defineProperty({}, 'value', { enumerable: true, get: () => 1 }), 'variant', false), /accessors/);
  const named = [1];
  named.label = 'invalid';
  assert.throws(() => normalizeValue(named, 'variant', false), /named properties/);
  const accessor = [];
  Object.defineProperty(accessor, '0', { enumerable: true, get: () => 1 });
  accessor.length = 1;
  assert.throws(() => normalizeValue(accessor, 'variant', false), /accessors/);

  assert.equal(normalizeValue(new Date('2024-01-02T03:04:05.006Z'), 'timestamp', false), 1_704_164_645_006_000n);
  assert.throws(() => normalizeValue('2024-01-02T00:00:00+18:01', 'timestamp', false), /Invalid Delta timestamp/);
  assert.throws(() => normalizeValue('2024-02-30', 'date', false), /calendar date/);
  assert.throws(() => normalizeValue('2024-13-01', 'date', false), /calendar date/);
  assert.throws(() => normalizeValue(1, 'date', false), /calendar date/);
  assert.throws(() => normalizeValue('1.234', 'decimal(4,2)', false), /Invalid Delta decimal/);
  assert.equal(parsePartition('+12', field('value', 'integer')), 12);
  assert.equal(parsePartition('-128', field('value', 'byte')), -128);
  assert.equal(parsePartition('32767', field('value', 'short')), 32767);
  assert.throws(() => parsePartition('999999999999', field('value', 'integer')), /Invalid value/);
  assert.throws(() => dateFromEpochDays(1.5), /signed 32-bit range/);
});
