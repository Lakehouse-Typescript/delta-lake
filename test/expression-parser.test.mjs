import assert from 'node:assert/strict';
import { test } from 'node:test';
import { bindWriteExpressions, checkConstraint, DEFAULT } from '../dist/expressions.js';

const field = (name, type, nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const struct = (...fields) => ({ type: 'struct', fields });

const schema = struct(
  field('id', 'integer', false),
  field('age', 'long'),
  field('name', 'string'),
  field('amount', 'decimal(8,2)'),
  field('ratio', 'float'),
  field('weight', 'double'),
  field('active', 'boolean'),
  field('date', 'date'),
  field('ts', 'timestamp'),
  field('local', 'timestamp_ntz'),
  field('nested', struct(field('value', 'integer'))),
  field('a`b', 'integer'),
  field('bytes', 'binary'),
);

test('evaluates SQL precedence, comparisons, null rules, and nested identifiers', () => {
  const check = checkConstraint(
    'id + 2 * 3 = 8 AND age BETWEEN 9007199254740993L AND 9007199254740994L '
      + 'AND id NOT IN (4, 5) AND (active OR name IS NULL) AND nested.value = 7 AND `a``b` = 9',
    schema,
    'grammar',
  );
  check({ id: 2, age: 9007199254740993n, active: true, name: 'User01', nested: { value: 7 }, 'a`b': 9 });
  assert.throws(() => check({ id: 2, age: 9007199254740993n, active: false, name: 'User01', nested: { value: 7 }, 'a`b': 9 }), /CHECK constraint failed: grammar/);

  checkConstraint('amount = 12.30BD AND CAST(amount AS STRING) = \'12.30\' AND -amount = -12.30', schema, 'decimal')({
    id: 1, amount: '12.3',
  });
  checkConstraint('ratio = 1.5F AND weight = 2D AND +id = 1', schema, 'floating')({
    id: 1, ratio: 1.5, weight: 2,
  });
  checkConstraint('id >= 1 AND id <= 2 AND id <> 3 AND id != 4 AND id == 1 AND id < 2 AND id > 0', schema, 'operators')({ id: 1 });
  checkConstraint('name <=> NULL OR name IS NULL', schema, 'null-safe')({ id: 1, name: null });
  checkConstraint('NOT false AND true', schema, 'booleans')({ id: 1 });
});

test('evaluates supported functions, casts, dates, and timestamps', () => {
  const check = checkConstraint(
    "length(name) = 2 AND concat('x', coalesce(name, 'fallback')) = 'x花束' "
      + "AND abs(-3) = 3 AND CAST('12.3' AS DECIMAL(5,2)) = amount",
    schema,
    'functions',
  );
  check({ id: 1, name: '花束', amount: '12.30' });

  const midnight = BigInt(Date.parse('2024-01-02T00:00:00Z')) * 1000n;
  const zoned = BigInt(Date.parse('2024-01-02T03:04:05Z')) * 1000n;
  checkConstraint(
    "date = DATE '2024-01-02' AND local = CAST(DATE '2024-01-02' AS TIMESTAMP_NTZ) "
      + "AND local = TIMESTAMP_NTZ '2024-01-02 00:00:00' "
      + "AND ts = TIMESTAMP '2024-01-02T03:04:05Z' AND CAST(12 AS INT) = id",
    schema,
    'temporal',
  )({ id: 12, date: '2024-01-02', local: midnight, ts: zoned });

  checkConstraint("coalesce(NULL, 'ok') = 'ok' AND concat('a', 'b') = 'ab' AND abs(-2L) = 2L", schema, 'coalesce')({ id: 1 });
  checkConstraint('false AND (1 % 0 = 0) OR true', schema, 'short-circuit')({ id: 1 });
});

test('rejects unsupported syntax, types, and unsafe casts with useful context', () => {
  for (const sql of [
    'id / 2 = 1',
    'id -- comment',
    'id NOT LIKE 2',
    'id = 1 trailing',
    'unknown = 1',
    'bytes = bytes',
    'nested = nested',
    'id = name',
    'id + amount > 1',
    'coalesce(id, name) = 1',
    'missing(id) = 1',
    'CAST(1 AS made_up) = 1',
    'CAST(1 AS DECIMAL(0,0)) = 1',
    "TIMESTAMP '2024-01-02 00:00:00' = ts",
  ]) {
    assert.throws(() => checkConstraint(sql, schema, 'bad-expression'), /Unsupported SQL for CHECK constraint bad-expression/);
  }
  assert.throws(() => checkConstraint('id', schema, 'not-boolean'), /Expected a Boolean SQL expression/);
  assert.throws(() => checkConstraint('NOT id', schema, 'not-boolean'), /Expected a Boolean SQL expression/);
  const unsafeTimestamp = checkConstraint("CAST('2024-01-02 00:00:00' AS TIMESTAMP) = ts", schema, 'unsafe-timestamp');
  assert.throws(() => unsafeTimestamp({ id: 1, ts: 0n }), /explicit time zone/);
  assert.throws(() => checkConstraint(null, schema, 'not-string'), /Unsupported SQL for CHECK constraint not-string/);
  assert.throws(() => checkConstraint('id = 1', struct(field('name', 'string', true, { COLLATION: 'ci' })), 'collation'), /Unsupported SQL for CHECK constraint collation/);
  assert.throws(() => checkConstraint('1.5L = 1', schema, 'bad-long-suffix'), /Unsupported SQL for CHECK constraint bad-long-suffix/);
  assert.throws(() => checkConstraint('9223372036854775808L = 1', schema, 'long-overflow'), /Unsupported SQL for CHECK constraint long-overflow/);
  assert.throws(() => checkConstraint('1e999 = 1', schema, 'float-overflow'), /Unsupported SQL for CHECK constraint float-overflow/);
});

test('binds defaults, generated columns, invariants, and checks in dependency order', () => {
  const writeSchema = struct(
    field('base', 'integer', false, { CURRENT_DEFAULT: '5' }),
    field('first', 'integer', false, { 'delta.generationExpression': 'base + 1' }),
    field('last', 'long', false, { 'delta.generationExpression': 'CAST(first AS BIGINT) + 1L' }),
    field('tag', 'string', true, { CURRENT_DEFAULT: "'new'" }),
    field('positive', 'integer', false, { 'delta.invariants': JSON.stringify({ expression: { expression: 'positive > 0' } }) }),
  );
  const protocol = {
    minReaderVersion: 1,
    minWriterVersion: 7,
    writerFeatures: ['allowColumnDefaults', 'generatedColumns', 'invariants', 'checkConstraints'],
  };
  const expressions = bindWriteExpressions(protocol, {
    configuration: { 'delta.constraints.last-positive': 'last > 0L' },
  }, writeSchema);
  assert.ok(expressions);
  assert.deepEqual(expressions.insert({ positive: 1 }), { base: 5, tag: 'new', positive: 1, first: 6, last: 7n });
  assert.deepEqual(expressions.update({ base: 2, first: 3, last: 4n, tag: 'kept', positive: 1 }, { base: DEFAULT }), {
    base: 5, tag: 'kept', positive: 1, first: 6, last: 7n,
  });
  assert.throws(() => expressions.insert({ base: 5, first: 90, positive: 1 }), /generated column does not match/);
  assert.throws(() => expressions.insert({ positive: -1 }), /CHECK constraint failed/);
  assert.throws(() => expressions.insert({ extra: 1 }), /Unknown Delta column/);
  assert.equal(bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 1 }, { configuration: {} }, schema), undefined);
});

test('parses quoted apostrophes, casts strings and decimals to double, and reports integer modulo by zero', () => {
  checkConstraint("name = 'O''Reilly'", schema, 'quoted-apostrophe')({ id: 1, name: "O'Reilly" });
  checkConstraint(
    "CAST(amount AS DOUBLE) = 12.3D AND CAST('12.3' AS DOUBLE) = 12.3D",
    schema,
    'double-casts',
  )({ id: 1, amount: '12.30' });
  assert.throws(() => checkConstraint('age % 0L = 0L', schema, 'modulo-zero')({ id: 1, age: 2n }), /SQL division by zero/);
});

test('rejects expression features that the protocol or schema cannot support', () => {
  const defaults = struct(field('value', 'integer', true, { CURRENT_DEFAULT: '1' }));
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: [] }, { configuration: {} }, defaults), /Unsupported Delta default column/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: [] }, {
    configuration: { 'delta.constraints.x': 'true' },
  }, struct(field('value', 'integer'))), /Delta protocol does not enable CHECK constraint/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['allowColumnDefaults'] }, { configuration: {} }, struct(
    field('value', 'integer', true, { 'delta.generationExpression': '1' }),
  )), /Unsupported Delta generated column/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['allowColumnDefaults'] }, { configuration: {} }, struct(
    field('value', 'timestamp', true, { CURRENT_DEFAULT: "'2024-01-02 00:00:00'" }),
  )), /explicitly typed timestamp expression/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['allowColumnDefaults'] }, { configuration: {} }, struct(
    field('value', 'integer', true, { CURRENT_DEFAULT: 'other + 1' }),
    field('other', 'integer'),
  )), /references another column/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['generatedColumns'] }, { configuration: {} }, struct(
    field('a', 'integer', true, { 'delta.generationExpression': 'b + 1' }),
    field('b', 'integer', true, { 'delta.generationExpression': 'a + 1' }),
  )), /Circular Delta generated expression/);
  assert.throws(() => bindWriteExpressions({ minReaderVersion: 1, minWriterVersion: 7, writerFeatures: [] }, { configuration: {} }, struct(
    field('value', 'integer', true, { 'delta.identity.start': 1 }),
  )), /Unsupported Delta identity column/);
});
