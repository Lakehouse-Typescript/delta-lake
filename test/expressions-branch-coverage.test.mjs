import assert from 'node:assert/strict';
import { test } from 'node:test';
import { bindWriteExpressions, checkConstraint, DEFAULT } from '../dist/expressions.js';
import { DeltaError } from '../dist/errors.js';
import { compile } from '../dist/expression-parser.js';

const field = (name, type, nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const struct = (...fields) => ({ type: 'struct', fields });
const schema = struct(
  field('id', 'integer', false),
  field('age', 'long'),
  field('ratio', 'float'),
  field('weight', 'double'),
  field('amount', 'decimal(8,2)'),
  field('name', 'string'),
  field('date', 'date'),
  field('ts', 'timestamp'),
  field('local', 'timestamp_ntz'),
  field('variant', 'variant'),
  field('void', 'void'),
  field('nested', struct(field('value', 'integer'))),
);

test('covers SQL literal, arithmetic, comparison, and null branches', () => {
  checkConstraint('.5 = 0.50 AND -.5 = -0.5 AND 5. = 5', schema, 'decimal-literals')({ id: 1 });
  assert.throws(() => checkConstraint('123456789012345678901234567890123456789 = 1', schema, 'too-precise'), /maximum precision/);
  checkConstraint('id - 2 = 3 AND id * 2 = 10 AND id % 3 = 2', schema, 'integer-arithmetic')({ id: 5 });
  checkConstraint('weight + ratio = 3 AND weight - ratio = 1 AND weight * 2 = 4 AND weight % 1 = 0', schema, 'float-arithmetic')({ id: 1, ratio: 1, weight: 2 });
  checkConstraint('NULL + id IS NULL', schema, 'null-arithmetic')({ id: 1 });
  assert.throws(() => checkConstraint('NOT (age > 1)', schema, 'null-negation')({ id: 1, age: null }), /CHECK constraint failed/);
  assert.throws(() => checkConstraint('ratio + id > 0', schema, 'mixed-float'), /explicit common type/);
  assert.throws(() => checkConstraint('weight = age', schema, 'bigint')({ id: 1, weight: 1, age: 9007199254740993n }), /CHECK constraint failed/);
  checkConstraint('weight = age', schema, 'rounded-bigint')({ id: 1, weight: 9007199254740992, age: 9007199254740993n });
  assert.throws(() => checkConstraint('ratio = id', schema, 'mixed-float')({ id: 16777217, ratio: 16777216 }), /CHECK constraint failed/);
  checkConstraint('weight = weight', schema, 'nan-equals')({ id: 1, weight: Number.NaN });
  checkConstraint('weight < ratio', schema, 'nan-right')({ id: 1, weight: 1, ratio: Number.NaN });
  assert.throws(() => checkConstraint('age > 1', schema, 'nullable')({ id: 1, age: null }), /CHECK constraint failed/);
  checkConstraint('void IS NULL AND name <=> NULL', schema, 'void-null')({ id: 1, name: null });
  assert.throws(() => checkConstraint('variant = variant', schema, 'variant'), /Variant values cannot be compared/);
});

test('covers supported functions, casts, date comparisons, and parser errors', () => {
  checkConstraint("concat(name, 'x') IS NULL AND length(name) IS NULL AND abs(age) = 2L", schema, 'nullable-functions')({
    id: 1, name: null, age: -2n,
  });
  checkConstraint('abs(age) = 2L AND CAST(\'2\' AS INT) = id', schema, 'integer-coercion')({ id: 2, age: 2n });
  checkConstraint("date = '2024-01-02' AND CAST('2024-01-02' AS DATE) = date", schema, 'date-string')({ id: 1, date: '2024-01-02' });
  const localMidnight = BigInt(Date.parse('2024-01-02T00:00:00Z')) * 1000n;
  checkConstraint("CAST('2024-01-02 00:00:00' AS TIMESTAMP_NTZ) = local", schema, 'ntz-cast')({ id: 1, local: localMidnight });
  assert.throws(() => checkConstraint('CAST(1 AS TIMESTAMP) = ts', schema, 'bad-timestamp'), /Unsupported SQL conversion/);
  assert.throws(() => checkConstraint('CAST(weight AS STRING) = name', schema, 'bad-string-cast'), /Unsupported SQL conversion/);
  assert.throws(() => checkConstraint('id.foo = 1', schema, 'non-struct-path'), /resolve to a struct field/);
  assert.throws(() => checkConstraint('nested.missing = 1', schema, 'missing-field'), /Unknown SQL column/);
  assert.throws(() => checkConstraint('id = 1', struct(field('id', 'integer', true, { 'x.CoLLaTiOn.mode': 'ci' })), 'collation'), /Unsupported SQL collation/);
  assert.throws(() => checkConstraint('CAST(1 AS)', schema, 'missing-cast-type'), /Expected a SQL cast type/);
  assert.throws(() => checkConstraint('1 =', schema, 'missing-expression'), /Expected a SQL expression/);
  assert.throws(() => checkConstraint('1 = @', schema, 'bad-primary'), /Unsupported SQL syntax/);
  assert.throws(() => checkConstraint('1 = 1 AND', schema, 'missing-right'), /Expected a SQL expression/);
  assert.throws(() => checkConstraint('1 = 1.5L', schema, 'bad-long'), /Unsupported SQL numeric literal/);
});

test('covers write-expression protocol, schema walk, defaults, and generated values', () => {
  const legacy = { minReaderVersion: 1, minWriterVersion: 8 };
  const metadata = { configuration: {} };
  const writeSchema = struct(
    field('value', 'integer', true, { CURRENT_DEFAULT: '2' }),
    field('computed', 'integer', true, { 'delta.generationExpression': 'value + 1' }),
    field('nullable', 'string'),
    field('container', { type: 'array', elementType: { type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: true }, containsNull: true }),
  );
  const expressions = bindWriteExpressions(legacy, metadata, writeSchema);
  assert.deepEqual(expressions.insert({}), { value: 2, nullable: null, container: null, computed: 3 });
  assert.deepEqual(expressions.insert({ value: DEFAULT, computed: DEFAULT, nullable: undefined }), { value: 2, nullable: null, container: null, computed: 3 });
  assert.deepEqual(expressions.update({ value: 4, nullable: 'kept', container: null, computed: 5 }, { value: undefined }), {
    value: 4, nullable: 'kept', container: null, computed: 5,
  });
  assert.throws(() => expressions.insert({ value: 'not-an-integer' }), /Column value/);
  assert.throws(() => expressions.insert({ computed: 100 }), /generated column does not match/);

  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 2 }, { configuration: {
    'delta.constraints.bad': 'true',
  } }, struct(field('value', 'integer'))), /does not enable CHECK constraint/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 8 }, metadata, struct(
    field('outer', struct(field('value', 'integer', true, { CURRENT_DEFAULT: '1' }))),
  )), /Unsupported Delta default column/);
  assert.throws(() => bindWriteExpressions(legacy, metadata, struct(
    field('value', 'integer', true, { CURRENT_DEFAULT: '1', 'delta.generationExpression': '2' }),
  )), /both a default and a generated expression/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['generatedColumns'] }, metadata, struct(
    field('value', 'variant', true, { 'delta.generationExpression': '1' }),
  )), /Unsupported Delta generated column/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['invariants'] }, metadata, struct(
    field('value', 'integer', true, { 'delta.invariants': 'not-json' }),
  )), SyntaxError);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['invariants'] }, metadata, struct(
    field('value', 'integer', true, { 'delta.invariants': JSON.stringify({ other: true }) }),
  )), /Unsupported SQL for CHECK constraint value/);
});

test('covers remaining SQL parser, write-expression, coercion, and null boundaries', () => {
  const simple = struct(field('id', 'integer'), field('name', 'string'));
  assert.throws(() => compile('CAST(1 INT)', simple, 'coverage test'), /Expected SQL token as/);
  assert.throws(() => compile('+name', simple, 'coverage test'), /Expected a numeric SQL operand/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['invariants'] },
    { configuration: {} }, struct(field('id', 'integer', true, { 'delta.invariants': 1 }))),
  /Invalid Delta invariant expression/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: [] },
    { configuration: {} }, struct(field('id', 'integer', true, { 'delta.invariants': 'id > 0' }))),
  /does not enable column invariant/);

  assert.throws(() => checkConstraint('  ', schema, 'empty'), /Expected a SQL expression/);
  assert.throws(() => checkConstraint('id = 1 -- comment', schema, 'comment'), /Unsupported SQL comment/);
  assert.throws(() => checkConstraint('coalesce(id, ) = 1', schema, 'missing-call-argument'), /Expected a SQL column or literal/);
  assert.throws(() => checkConstraint('concat(id, name) = name', schema, 'bad-concat'), /Unsupported SQL function/);
  assert.throws(() => checkConstraint('coalesce(id, age) = id', schema, 'mixed-coalesce'), /Unsupported SQL function/);
  assert.throws(() => checkConstraint('CAST(1 AS DECIMAL(foo, 0)) = 1', schema, 'bad-decimal-cast'), /Invalid SQL decimal cast type/);
  assert.throws(() => checkConstraint('abs(name) = 1', schema, 'bad-abs'), /Unsupported SQL function/);
  assert.throws(() => checkConstraint('weight % 0 = 0', schema, 'float-modulo-zero')({ id: 1, weight: 2 }), /division by zero/);
  assert.throws(() => checkConstraint('id % 0 = 0', schema, 'integer-modulo-zero')({ id: 2 }),
    (error) => error instanceof DeltaError && error.deltaCode === 'INVALID_ARGUMENT' && /division by zero/.test(error.message));
  checkConstraint('coalesce(NULL, NULL) IS NULL', schema, 'null-coalesce')({ id: 1 });
  checkConstraint('coalesce(NULL, name) = name', schema, 'coalesce-value')({ id: 1, name: 'x' });
  checkConstraint('NULL <=> NULL', schema, 'null-safe-null')({ id: 1 });
  checkConstraint('weight = 1.5', schema, 'float-decimal-literal')({ id: 1, weight: 1.5 });
  assert.throws(() => checkConstraint('weight > 1 AND', schema, 'missing-token'), /Expected a SQL expression/);
  assert.throws(() => checkConstraint('NOT', schema, 'not-alone'), /Expected a SQL expression/);
});
