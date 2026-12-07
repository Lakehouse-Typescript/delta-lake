import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  arithmetic,
  bindCompare,
  coerceValue,
  functionCall,
  inList,
  literal,
  logicMany,
  negate,
  numeric,
  numericLiteral,
  requireBoolean,
  sqlBigint,
  sqlType,
  sqlValue,
} from '../dist/expression-operators.js';
import { VARIANT_NULL } from '../dist/schema.js';

const column = (name, type) => ({ type, column: name, read: (row) => row[name] });
const value = (expression, row = {}) => expression.read(row);

test('validates scalar SQL types and parses supported numeric literals', () => {
  for (const scalar of [null, VARIANT_NULL, 'text', 1, 1n, true]) {assert.equal(sqlValue(scalar), scalar);}
  assert.throws(() => sqlValue({ nested: true }), /scalar SQL value/);
  assert.equal(sqlType('integer'), 'integer');
  assert.throws(() => sqlType({ type: 'integer' }), /scalar Delta type/);
  assert.equal(sqlBigint(1n), 1n);
  assert.throws(() => sqlBigint(1), /SQL long value/);

  assert.equal(numericLiteral('4').type, 'integer');
  assert.equal(numericLiteral('2147483648').type, 'long');
  assert.equal(numericLiteral('4L').constant, 4n);
  assert.equal(numericLiteral('.5').constant, '0.5');
  assert.equal(numericLiteral('-.5').constant, '-0.5');
  assert.equal(numericLiteral('5.').constant, '5');
  assert.equal(numericLiteral('1.25BD').type, 'decimal(3,2)');
  assert.equal(numericLiteral('2F').type, 'float');
  assert.equal(numericLiteral('2D').type, 'double');
  assert.equal(numericLiteral('1e2').constant, 100);
  assert.throws(() => numericLiteral('1.5L'), /Unsupported SQL numeric literal/);
  assert.throws(() => numericLiteral('1e2BD'), /Unsupported SQL numeric literal/);
  assert.throws(() => numericLiteral('1e999'), /outside its supported range/);
  assert.throws(() => numericLiteral(`${'1'.repeat(39)}BD`), /maximum precision/);
});

test('coerces values and compares numeric, string, date, timestamp, and boolean values', () => {
  assert.equal(coerceValue(null, 'integer'), null);
  assert.equal(coerceValue(12, 'decimal(5,2)'), '12.00');
  assert.equal(coerceValue(12n, 'decimal(5,2)'), '12.00');
  assert.equal(coerceValue('12', 'integer'), 12);
  assert.equal(coerceValue(12n, 'short'), 12);
  assert.equal(coerceValue('Infinity', 'double'), Infinity);
  assert.equal(coerceValue('+infinity', 'double'), Infinity);
  assert.equal(coerceValue('-Infinity', 'float'), -Infinity);
  assert.ok(Number.isNaN(coerceValue('NaN', 'double')));
  assert.throws(() => coerceValue('twelve', 'double'), /Invalid SQL value/);
  assert.throws(() => coerceValue(9007199254740993n, 'double'), /lose integer precision/);
  assert.equal(numeric('integer'), true);
  assert.equal(numeric('double'), true);
  assert.equal(numeric('decimal(8,2)'), true);
  assert.equal(numeric('string'), false);

  const x = column('x', 'integer');
  const reversed = bindCompare(literal(5, 'integer'), x, '<');
  assert.deepEqual(reversed.predicate, { op: 'gt', column: 'x', value: 5 });
  assert.equal(value(reversed, { x: 6 }), true);
  const decimal = bindCompare(column('amount', 'decimal(8,2)'), literal('12.30', 'decimal(4,2)'), '=');
  assert.equal(value(decimal, { amount: '12.3' }), true);
  assert.equal(value(bindCompare(literal(1, 'double'), literal(Number.NaN, 'double'), '<'), {}), true);
  assert.equal(value(bindCompare(literal(true, 'boolean'), literal(false, 'boolean'), '>'), {}), true);
  assert.equal(value(bindCompare(literal('a', 'string'), literal('b', 'string'), '<'), {}), true);
  assert.equal(value(bindCompare(literal('2024-01-02', 'date'), literal('2024-01-03', 'string'), '<'), {}), true);
  assert.equal(value(bindCompare(literal(1n, 'timestamp'), literal(2n, 'timestamp'), '<'), {}), true);
  assert.equal(value(bindCompare(literal(1n, 'timestamp_ntz'), literal(1n, 'timestamp_ntz'), '='), {}), true);
  assert.throws(() => bindCompare(literal(1, 'integer'), literal('x', 'string'), '='), /Incompatible SQL comparison/);
  assert.equal(bindCompare(column('unsafe', 'integer'), literal('bad', 'double'), '=').predicate, undefined);
  assert.throws(() => value(bindCompare(literal(1, 'string'), literal(2, 'string'), '=')), /SQL string value/);
  assert.throws(() => coerceValue('bad', 'date'), /calendar date/);
  assert.throws(() => value(bindCompare(literal(1, 'integer'), literal(1, 'integer'), 'LIKE')), /Unsupported SQL comparison/);

  const nullSafe = bindCompare(column('n', 'integer'), literal(null, 'null'), '<=>');
  assert.deepEqual(nullSafe.predicate, { op: 'is-null', column: 'n' });
  assert.equal(value(nullSafe, { n: null }), true);
  assert.equal(value(nullSafe, { n: 1 }), false);
  assert.equal(value(bindCompare(x, literal(1, 'integer'), '='), { x: null }), null);
  assert.equal(value(bindCompare(literal(null, 'null'), literal(null, 'null'), '<=>'), {}), true);
  assert.equal(value(bindCompare(literal(1, 'integer'), literal(2, 'integer'), '>='), {}), false);
  assert.equal(value(bindCompare(literal(1, 'integer'), literal(2, 'integer'), '!='), {}), true);
  assert.equal(value(bindCompare(literal(1, 'integer'), literal(2, 'integer'), '<>'), {}), true);
  assert.equal(value(bindCompare(literal(1, 'integer'), literal(1, 'integer'), '=='), {}), true);
  assert.equal(value(bindCompare(literal(1, 'integer'), literal(2, 'integer'), '<='), {}), true);
});

test('evaluates boolean logic, IN lists, arithmetic, and scalar functions', () => {
  assert.equal(value(logicMany([], true)), true);
  assert.equal(value(logicMany([], false)), false);
  assert.equal(value(logicMany([literal(null, 'null'), literal(true, 'boolean')], true)), null);
  assert.equal(value(logicMany([literal(null, 'null'), literal(false, 'boolean')], false)), null);
  assert.equal(value(logicMany([literal(false, 'boolean'), { type: 'boolean', read() { throw Error('short circuit'); } }], true)), false);
  assert.equal(value(logicMany([literal(true, 'boolean'), { type: 'boolean', read() { throw Error('short circuit'); } }], false)), true);
  assert.equal(value(negate(literal(null, 'null'))), null);
  assert.equal(value(negate(literal(true, 'boolean'))), false);
  assert.throws(() => requireBoolean(literal(1, 'integer')), /Expected a Boolean/);

  const x = column('x', 'integer');
  assert.deepEqual(inList(x, [literal(1, 'integer'), literal(null, 'integer')]).predicate,
    { op: 'in', column: 'x', values: [1, null] });
  assert.equal(value(inList(x, [literal(1, 'integer'), literal(null, 'integer')]), { x: 1 }), true);
  assert.equal(value(inList(x, [literal(1, 'integer'), literal(null, 'integer')]), { x: 2 }), null);
  assert.equal(value(inList(x, [literal(1, 'integer')]), { x: 2 }), false);
  assert.equal(value(inList(x, [column('y', 'integer'), literal(null, 'null')]), { x: 2, y: 2 }), true);
  assert.equal(value(inList(x, [column('y', 'integer'), literal(null, 'null')]), { x: 2, y: null }), null);
  assert.equal(value(inList(x, []), { x: 2 }), false);
  assert.equal(value(inList(x, []), { x: null }), null);

  assert.equal(value(arithmetic(literal(3, 'integer'), literal(2, 'integer'), '+')), 5);
  assert.equal(value(arithmetic(literal(3n, 'long'), literal(2, 'integer'), '-')), 1n);
  assert.equal(value(arithmetic(literal(3, 'integer'), literal(2, 'integer'), '*')), 6);
  assert.equal(value(arithmetic(literal(3, 'integer'), literal(2, 'integer'), '%')), 1);
  assert.equal(value(arithmetic(literal(3, 'double'), literal(2, 'integer'), '+')), 5);
  assert.equal(value(arithmetic(literal(3, 'float'), literal(2, 'float'), '-')), 1);
  assert.equal(value(arithmetic(literal(null, 'null'), literal(2, 'integer'), '+')), null);
  assert.throws(() => arithmetic(literal('x', 'string'), literal(1, 'integer'), '+'), /supports integer and floating/);
  assert.throws(() => value(arithmetic(literal('bad', 'integer'), literal(1, 'integer'), '+')), /SQL integer value/);
  assert.throws(() => arithmetic(literal(1, 'float'), literal(1, 'integer'), '+'), /explicit common type/);
  assert.throws(() => value(arithmetic(literal(1, 'integer'), literal(0, 'integer'), '%')), /division by zero/);
  assert.throws(() => value(arithmetic(literal(1, 'double'), literal(0, 'double'), '%')), /division by zero/);

  assert.throws(() => functionCall('coalesce', []), /Unsupported SQL function/);
  assert.equal(value(functionCall('coalesce', [literal(null, 'null'), literal(3, 'integer')])), 3);
  assert.equal(value(functionCall('coalesce', [literal(null, 'null'), literal(null, 'null')])), null);
  assert.equal(value(functionCall('concat', [literal('a', 'string'), literal('b', 'string')])), 'ab');
  assert.equal(value(functionCall('concat', [literal('a', 'string'), literal(null, 'null')])), null);
  assert.equal(value(functionCall('length', [literal('a🦊', 'string')])), 2);
  assert.equal(value(functionCall('length', [literal(null, 'string')])), null);
  assert.equal(value(functionCall('abs', [literal(-2n, 'long')])), 2n);
  assert.equal(value(functionCall('abs', [literal(-2, 'double')])), 2);
  assert.throws(() => value(functionCall('abs', [literal(true, 'double')])), /SQL numeric value/);
  assert.equal(value(functionCall('abs', [literal(null, 'integer')])), null);
  assert.throws(() => functionCall('length', [literal(1, 'integer')]), /Unsupported SQL function/);
  assert.throws(() => functionCall('coalesce', [literal(1, 'integer'), literal('x', 'string')]), /Unsupported SQL function/);
  assert.throws(() => functionCall('abs', [literal('x', 'string')]), /Unsupported SQL function/);
  assert.throws(() => functionCall('missing', []), /Unsupported SQL function/);
});
