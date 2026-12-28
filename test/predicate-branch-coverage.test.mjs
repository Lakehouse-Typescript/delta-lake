import assert from 'node:assert/strict';
import { test } from 'node:test';
import { bindPredicate } from '../dist/predicate.js';

const field = (name, type) => ({ name, type, nullable: true, metadata: {} });
const schema = (...fields) => ({ type: 'struct', fields });
const file = (stats, partitionValues = {}) => ({ path: 'part.parquet', size: 1, dataChange: true, partitionValues, stats });
const stats = (minimum, maximum, nulls = 0, records = 4) => JSON.stringify({
  numRecords: records, nullCount: { value: nulls }, minValues: { value: minimum }, maxValues: { value: maximum },
});

test('compares scalar, binary, NaN, and null values across every comparison operator', () => {
  const primitiveSchema = schema(field('value', 'integer'), field('wide', 'long'), field('flag', 'boolean'),
    field('label', 'string'), field('bytes', 'binary'), field('ratio', 'double'));
  const cases = [
    ['eq', 2, 2, true], ['neq', 2, 3, true], ['lt', 2, 3, true], ['lte', 2, 2, true],
    ['gt', 3, 2, true], ['gte', 2, 2, true], ['eq', null, 2, null], ['eq', 2, null, null],
  ];
  for (const [op, value, literal, expected] of cases) {
    const bound = bindPredicate({ op, column: 'value', value: literal }, primitiveSchema);
    assert.equal(bound.evaluate(() => value), expected, `${op} ${value} ${literal}`);
    assert.equal(bound.bindColumns(() => () => value)(0), expected);
  }
  assert.equal(bindPredicate({ op: 'lt', column: 'wide', value: 5n }, primitiveSchema).evaluate(() => 4n), true);
  assert.equal(bindPredicate({ op: 'gt', column: 'flag', value: false }, primitiveSchema).evaluate(() => true), true);
  assert.equal(bindPredicate({ op: 'lt', column: 'label', value: 'z' }, primitiveSchema).evaluate(() => 'a'), true);
  assert.equal(bindPredicate({ op: 'lt', column: 'bytes', value: Uint8Array.of(2) }, primitiveSchema)
    .evaluate(() => Uint8Array.of(1)), true);
  assert.equal(bindPredicate({ op: 'eq', column: 'ratio', value: NaN }, primitiveSchema).evaluate(() => NaN), true);
  assert.equal(bindPredicate({ op: 'lt', column: 'ratio', value: 1 }, primitiveSchema).evaluate(() => NaN), false);
  assert.equal(bindPredicate({ op: 'gt', column: 'ratio', value: NaN }, primitiveSchema).evaluate(() => 1), false);
  assert.throws(() => bindPredicate({ op: 'eq', column: 'value', value: 'not an integer' }, primitiveSchema), /integer/);
  assert.throws(() => bindPredicate({ op: 'eq', column: 'value', value: 1 }, primitiveSchema).evaluate(() => 'wrong type'),
    /Incompatible Delta predicate values/);
});

test('evaluates null logic, empty boolean groups, and all null, NaN, and prefix predicates', () => {
  const input = schema(field('value', 'integer'), field('label', 'string'), field('ratio', 'float'));
  const evaluate = (predicate, row) => bindPredicate(predicate, input).evaluate((column) => row[column.name]);
  const equal = { op: 'eq', column: 'value', value: 1 };
  const missing = { op: 'is-null', column: 'value' };
  assert.equal(evaluate({ op: 'and', predicates: [] }, {}), true);
  assert.equal(evaluate({ op: 'or', predicates: [] }, {}), false);
  assert.equal(evaluate({ op: 'and', predicates: [equal, missing] }, { value: 2 }), false);
  assert.equal(evaluate({ op: 'and', predicates: [missing, equal] }, { value: null }), null);
  assert.equal(evaluate({ op: 'or', predicates: [equal, missing] }, { value: 1 }), true);
  assert.equal(evaluate({ op: 'or', predicates: [equal, { op: 'eq', column: 'value', value: 2 }] }, { value: null }), null);
  assert.equal(evaluate({ op: 'not', predicate: missing }, { value: null }), false);
  assert.equal(evaluate({ op: 'not', predicate: equal }, { value: null }), null);
  assert.equal(evaluate({ op: 'not-null', column: 'value' }, { value: null }), false);
  assert.equal(evaluate({ op: 'is-null', column: 'value' }, { value: 0 }), false);
  assert.equal(evaluate({ op: 'is-nan', column: 'ratio' }, { ratio: NaN }), true);
  assert.equal(evaluate({ op: 'not-nan', column: 'ratio' }, { ratio: 4 }), true);
  assert.equal(evaluate({ op: 'is-nan', column: 'ratio' }, { ratio: null }), false);
  assert.equal(evaluate({ op: 'starts-with', column: 'label', value: 'pre' }, { label: 'prefix' }), true);
  assert.equal(evaluate({ op: 'not-starts-with', column: 'label', value: 'pre' }, { label: 'other' }), true);
  assert.equal(evaluate({ op: 'starts-with', column: 'label', value: 'pre' }, { label: null }), null);
  assert.throws(() => bindPredicate({ op: 'is-nan', column: 'value' }, input), /floating-point/);
  assert.throws(() => bindPredicate({ op: 'starts-with', column: 'value', value: '1' }, input), /string prefix/);
  assert.throws(() => bindPredicate({ op: 'eq', column: 'document', value: null }, schema(field('document', 'variant'))), /only null predicates/);
  assert.throws(() => bindPredicate({ op: 'starts-with', column: 'label', value: 'pre' }, input)
    .evaluate((column) => column.name === 'label' ? 1 : undefined), /Expected a string value/);
});

test('prefix pruning respects UTF-8 order, incomplete bounds and SQL nulls', () => {
  const input = schema(field('value', 'string'));
  const plan = (prefix, minimum, maximum, nulls = 0) => {
    const action = file(stats(minimum, maximum, nulls));
    const decision = predicate => bindPredicate(predicate, input).forFile(action, new Set(), 'none');
    const where = { op: 'starts-with', column: 'value', value: prefix };
    const negative = decision({ ...where, op: 'not-starts-with' });
    assert.equal(decision({ op: 'not', predicate: where }), negative);
    return [decision(where), negative];
  };
  assert.deepEqual(plan('pre', 'pre', 'prefix'), [true, false]);
  assert.deepEqual(plan('pre', 'pre', 'prefix', 1), [undefined, false]);
  assert.deepEqual(plan('pre', 'a', 'z'), [undefined, undefined]);
  assert.deepEqual(plan('pre', undefined, 'pr'), [false, true]);
  assert.deepEqual(plan('pre', 'prf', undefined), [false, true]);
  assert.deepEqual(plan('pre', 'z', 'a'), [undefined, undefined]);
  assert.deepEqual(plan('pre', undefined, undefined, 4), [false, false]);
  assert.deepEqual(plan('', undefined, undefined), [true, false]);
  assert.deepEqual(plan('😀', '\uE000', '😀x'), [undefined, undefined]);
  assert.deepEqual(plan('😀', '😀', '😀\u{10FFFF}'), [true, false]);
  assert.deepEqual(plan('\uD83D', '😀', '😀x'), [undefined, undefined]);
  assert.deepEqual(plan('\uFFFD', '\uD800a', '\uFFFDz'), [undefined, undefined]);
  assert.deepEqual(plan('x'.repeat(33), 'x'.repeat(32), 'x'.repeat(31) + 'y'), [undefined, undefined]);
});

test('prunes integer and comparison predicates from file statistics and partition values', () => {
  const input = schema(field('value', 'integer'), field('part', 'integer'));
  const values = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
  const inRange = bindPredicate({ op: 'in', column: 'value', values }, input);
  assert.equal(inRange.forFile(file(stats(5, 12)), new Set(), 'none'), undefined);
  assert.equal(inRange.forFile(file(stats(17, 20)), new Set(), 'none'), false);
  assert.equal(inRange.forFile(file(stats(5, 5)), new Set(), 'none'), true);
  assert.equal(bindPredicate({ op: 'in', column: 'value', values: [...values, null] }, input)
    .forFile(file(stats(17, 20)), new Set(), 'none'), false);

  const exact = file(stats(5, 5));
  for (const [op, value, expected] of [
    ['eq', 5, true], ['eq', 9, false], ['neq', 5, false], ['neq', 9, true],
    ['lt', 5, false], ['lte', 5, true], ['gt', 5, false], ['gte', 5, true],
  ]) {
    assert.equal(bindPredicate({ op, column: 'value', value }, input).forFile(exact, new Set(), 'none'), expected, op);
  }
  assert.equal(bindPredicate({ op: 'eq', column: 'value', value: null }, input)
    .forFile(file(stats(1, 9, 4, 4)), new Set(), 'none'), false);
  assert.equal(bindPredicate({ op: 'eq', column: 'value', value: null }, input)
    .forFile(file(stats(1, 9, 0, 4)), new Set(), 'none'), false);
  assert.equal(bindPredicate({ op: 'eq', column: 'part', value: 3 }, input)
    .forFile(file('{}', { part: '3' }), new Set(['part']), 'none'), true);
  assert.equal(bindPredicate({ op: 'eq', column: 'part', value: 3 }, input)
    .forFile(file('{}', { part: '2' }), new Set(['part']), 'none'), false);
  assert.equal(bindPredicate({ op: 'eq', column: 'part', value: 3 }, input)
    .forFile(file('{}'), new Set(['part']), 'none'), undefined);
  assert.equal(bindPredicate({ op: 'eq', column: 'part', value: 3 }, input)
    .forFile(file('{}', { part: undefined }), new Set(['part']), 'none'), undefined);
  assert.equal(bindPredicate({ op: 'is-null', column: 'value' }, input)
    .forFile(file(stats(1, 9, 0, 4)), new Set(), 'none'), false);
  assert.equal(bindPredicate({ op: 'not-null', column: 'value' }, input)
    .forFile(file(stats(1, 9, 4, 4)), new Set(), 'none'), false);
  assert.equal(bindPredicate({ op: 'eq', column: 'value', value: 3 }, input)
    .forFile(file('bad stats'), new Set(), 'none'), undefined);
});

test('handles membership predicates for strings and binary values and rejects invalid bindings', () => {
  const input = schema(field('label', 'string'), field('bytes', 'binary'), field('nested', { type: 'struct', fields: [field('x', 'integer')] }));
  const labels = bindPredicate({ op: 'in', column: 'label', values: ['a', 'b', null] }, input);
  assert.equal(labels.evaluate((column) => column.name === 'label' ? 'b' : undefined), true);
  assert.equal(labels.evaluate((column) => column.name === 'label' ? 'c' : undefined), null);
  assert.equal(labels.evaluate((column) => column.name === 'label' ? null : undefined), null);
  const bytes = bindPredicate({ op: 'in', column: 'bytes', values: [Uint8Array.of(1), Uint8Array.of(3)] }, input);
  assert.equal(bytes.evaluate(() => Uint8Array.of(1)), true);
  assert.equal(bytes.evaluate(() => Uint8Array.of(2)), false);
  assert.throws(() => bindPredicate({ op: 'eq', column: 'unknown', value: 1 }, input), /Unknown Delta column/);
  assert.throws(() => bindPredicate({ op: 'eq', column: 'nested', value: 1 }, input), /scalar column/);
  assert.throws(() => bindPredicate({ op: 'eq', value: 1 }, input), /Invalid Delta predicate/);
  assert.throws(() => bindPredicate({ op: 'mystery', column: 'label' }, input), /Unknown Delta predicate operator/);
});
