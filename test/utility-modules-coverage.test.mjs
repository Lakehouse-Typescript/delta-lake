import assert from 'node:assert/strict';
import { test } from 'node:test';
import { tokens } from '../dist/expression-tokens.js';
import { assertParquetPageValues, maxParquetPageBytes, maxParquetPageValues, normalizeParquetError } from '../dist/parquet-limits.js';
import { variantScalarValue, isVariantScalarValue } from '../dist/variant.js';
import { resolveClusteringColumns } from '../dist/clustering.js';
import { boundStringStatistics } from '../dist/string-statistics.js';
import { columnStatistics, fileRecordCount, statsForDeletionVector } from '../dist/statistics.js';
import { fileRowCount } from '../dist/writer-commit-utils.js';

const field = (name, type, metadata = {}) => ({ name, type, nullable: true, metadata });
const addFile = (stats) => ({ path: 'file.parquet', size: 1, dataChange: true, partitionValues: {}, stats });

test('tokenizes SQL names, numeric suffixes, symbols, and escaped string literals', () => {
  const lexed = tokens('SELECT foo_1, `a``b`, .5, 1., 2e-3, 4L, 5BD, <=> <= >= <> != == = < > + - * % ( ) .');
  assert.deepEqual(lexed.map(({ kind, text }) => [kind, text]), [
    ['word', 'SELECT'], ['word', 'foo_1'], ['symbol', ','], ['name', 'a`b'], ['symbol', ','],
    ['number', '.5'], ['symbol', ','], ['number', '1.'], ['symbol', ','], ['number', '2e-3'], ['symbol', ','],
    ['number', '4L'], ['symbol', ','], ['number', '5BD'], ['symbol', ','],
    ['symbol', '<=>'], ['symbol', '<='], ['symbol', '>='], ['symbol', '<>'], ['symbol', '!='],
    ['symbol', '=='], ['symbol', '='], ['symbol', '<'], ['symbol', '>'], ['symbol', '+'],
    ['symbol', '-'], ['symbol', '*'], ['symbol', '%'], ['symbol', '('], ['symbol', ')'], ['symbol', '.'],
  ]);
  assert.deepEqual(tokens(String.raw`'it''s' 'a\0b\n\t\r\b\Z' '\u0041\U0001F600\141\%\_\q'`).map(({ text }) => text), [
    "it's", 'a\0b\n\t\r\b\u001a', 'A😀a\\%\\_q',
  ]);
  assert.deepEqual(tokens(String.raw`'\377'`).map(({ text }) => text), ['ÿ']);
  assert.deepEqual(tokens(String.raw`'\4'`).map(({ text }) => text), [String.fromCharCode(4)]);
  assert.deepEqual(tokens("'plain'    ").map(({ text }) => text), ['plain']);
  assert.deepEqual(tokens(' \t\n '), []);
});

test('rejects unsupported SQL string escapes, syntax, and comments', () => {
  for (const sql of [
    String.raw`'\u12xz'`, String.raw`'\U00110000'`,
    "'trailing\\", '@', 'a--comment',
  ]) {assert.throws(() => tokens(sql), SyntaxError);}
});

test('enforces Parquet page limits and normalizes range failures', () => {
  assert.equal(maxParquetPageBytes, 256 * 1024 * 1024);
  assert.equal(maxParquetPageValues, 16 * 1024 * 1024);
  assert.doesNotThrow(() => assertParquetPageValues(0));
  assert.doesNotThrow(() => assertParquetPageValues(maxParquetPageValues));
  for (const count of [-1, 0.5, Number.NaN, Number.NEGATIVE_INFINITY, maxParquetPageValues + 1]) {
    assert.throws(() => assertParquetPageValues(count), { deltaCode: 'CORRUPT_DATA' });
  }
  const range = new RangeError('bad range');
  const normalized = normalizeParquetError(range);
  assert.equal(normalized.deltaCode, 'CORRUPT_DATA');
  assert.equal(normalized.message, 'bad range');
  assert.equal(normalized.cause, range);
  const defaultRange = new RangeError('');
  const defaultNormalized = normalizeParquetError(defaultRange);
  assert.equal(defaultNormalized.message, 'Invalid or corrupt Parquet data');
  assert.equal(defaultNormalized.cause, defaultRange);
  const ordinary = new TypeError('ordinary');
  assert.equal(normalizeParquetError(ordinary), ordinary);
});

test('wraps and identifies Variant scalar values', () => {
  const scalar = variantScalarValue({ type: 'float', value: 1.5 });
  assert.equal(isVariantScalarValue(scalar), true);
  assert.equal(isVariantScalarValue({ type: 'float', value: 1.5 }), false);
  assert.equal(scalar.type, 'float');
  assert.equal(scalar.value, 1.5);
});

test('bounds nested string statistics without losing valid ranges', () => {
  const schema = { type: 'struct', fields: [
    field('short', 'string'),
    field('long', 'string'),
    field('maximum', 'string'),
    field('profile', { type: 'struct', fields: [field('label', 'string')] }),
    field('id', 'integer'),
  ] };
  const columns = resolveClusteringColumns(schema, ['short', 'long', 'maximum', 'id'], 'none');
  const long = 'a'.repeat(32) + 'tail';
  const maxScalar = String.fromCodePoint(0x10ffff).repeat(33);
  const invalidUnicode = '\ud800' + 'a'.repeat(32);
  const stats = {
    tightBounds: true,
    minValues: { short: 'small', long, maximum: long, profile: { label: invalidUnicode } },
    maxValues: { short: 'small', long, maximum: maxScalar, profile: { label: invalidUnicode } },
  };
  boundStringStatistics(stats, columns);
  boundStringStatistics(stats, resolveClusteringColumns(schema, [['profile', 'label']], 'none'));
  assert.equal(stats.minValues.short, 'small');
  assert.equal(stats.maxValues.short, 'small');
  assert.equal(stats.minValues.long, 'a'.repeat(32));
  assert.equal(stats.maxValues.long, 'a'.repeat(31) + 'b');
  assert.equal(stats.minValues.maximum, 'a'.repeat(32));
  assert.equal(Object.hasOwn(stats.maxValues, 'maximum'), false);
  assert.equal(stats.minValues.profile.label, '\ufffd' + 'a'.repeat(31));
  assert.equal(stats.maxValues.profile.label, '\ufffd' + 'a'.repeat(30) + 'b');
  assert.equal(stats.tightBounds, false);

  const untouched = { tightBounds: true, minValues: { short: 'small' }, maxValues: { short: 'small' } };
  boundStringStatistics(untouched, [columns[0], columns[3]]);
  assert.equal(untouched.tightBounds, true);
  const malformedContainer = { tightBounds: true, minValues: ['x'.repeat(40)], maxValues: {} };
  const numericName = resolveClusteringColumns({ type: 'struct', fields: [field('0', 'string')] }, ['0'], 'none');
  boundStringStatistics(malformedContainer, numericName);
  assert.equal(malformedContainer.tightBounds, true);
  assert.equal(malformedContainer.minValues[0], 'x'.repeat(40));
});

test('normalizes typed statistics and preserves deletion vector record counts', async () => {
  const stats = {
    numRecords: 2,
    nullCount: {
      text: 0, flag: 2, day: 0, amount: 0, timestamp: 0, long: 0, integer: 0, short: 0, byte: 0,
    },
    minValues: {
      text: 'a', flag: true, day: '2024-01-01', amount: '1.25', timestamp: '2024-01-01T00:00:00Z',
      long: 1, integer: 1, short: 2, byte: 3,
    },
    maxValues: {
      text: 'z', flag: true, day: '2024-01-03', amount: '2.50', timestamp: '2024-01-02T00:00:00Z',
      long: 9, integer: 8, short: 7, byte: 6,
    },
  };
  const file = addFile(JSON.stringify(stats));
  assert.equal(fileRecordCount(file), 2n);
  assert.equal(fileRecordCount(file), 2n);
  const fieldStats = (name, type) => columnStatistics(file, field(name, type), 'none');
  assert.deepEqual(fieldStats('text', 'string'), { minimum: 'a', maximum: 'z', mayHaveNull: false, mayHaveValue: true });
  assert.deepEqual(fieldStats('flag', 'boolean'), { minimum: true, maximum: true, mayHaveNull: true, mayHaveValue: false });
  assert.deepEqual(fieldStats('day', 'date'), { minimum: 19723, maximum: 19725, mayHaveNull: false, mayHaveValue: true });
  assert.deepEqual(fieldStats('amount', 'decimal(5,2)'), { minimum: 125n, maximum: 250n, mayHaveNull: false, mayHaveValue: true });
  assert.equal(typeof fieldStats('timestamp', 'timestamp').minimum, 'bigint');
  assert.equal(typeof fieldStats('long', 'long').minimum, 'bigint');
  assert.equal(fieldStats('integer', 'integer').minimum, 1);
  assert.equal(fieldStats('short', 'short').minimum, 2);
  assert.equal(fieldStats('byte', 'byte').minimum, 3);
  assert.equal(columnStatistics(addFile(undefined), field('id', 'integer'), 'none'), undefined);

  const invalid = addFile(JSON.stringify({
    numRecords: 0, nullCount: {},
    minValues: { id: 'not-an-integer', day: 'invalid', amount: 'bad', timestamp: 'bad' },
    maxValues: { id: 2, day: '2024-01-01', amount: '1.00', timestamp: 'bad' },
  }));
  assert.equal(columnStatistics(invalid, field('id', 'integer'), 'none').minimum, undefined);
  assert.equal(columnStatistics(invalid, field('day', 'date'), 'none').minimum, undefined);
  assert.equal(columnStatistics(invalid, field('amount', 'decimal(4,2)'), 'none').minimum, undefined);
  assert.equal(columnStatistics(invalid, field('timestamp', 'timestamp_ntz'), 'none').maximum, undefined);
  const malformed = addFile('{');
  assert.equal(fileRecordCount(malformed), undefined);
  const unchanged = addFile('{"numRecords":2,"keep":true}');
  assert.equal(statsForDeletionVector(unchanged, 2n), unchanged.stats);
  assert.deepEqual(JSON.parse(statsForDeletionVector(unchanged, 4n)), { numRecords: 4, keep: true, tightBounds: false });
  assert.deepEqual(JSON.parse(statsForDeletionVector(unchanged, 4n, true)), { numRecords: 4, keep: true, tightBounds: false });
  assert.deepEqual(JSON.parse(statsForDeletionVector(malformed, 5n)), { numRecords: 5, tightBounds: false });
  assert.deepEqual(JSON.parse(statsForDeletionVector(addFile('[]'), 5n)), { numRecords: 5, tightBounds: false });
  assert.equal(await fileRowCount({}, {
    path: 'part.parquet', size: 1, dataChange: true, partitionValues: {},
    stats: '{"numRecords":9007199254740993}',
  }), 9_007_199_254_740_993n);
});
