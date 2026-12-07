import assert from 'node:assert/strict';
import { test } from 'node:test';
import { lastCheckpointVersion, publishLastCheckpoint, checkpoints, checkpointSidecarName } from '../dist/checkpoint.js';
import { deletionMask, deletionVectorPath, z85Alphabet } from '../dist/deletion-vector.js';
import { flatColumnNormalizer, flatRowNormalizer, normalizeReplacement } from '../dist/flat-row-normalizer.js';
import { dataLocation, readData } from '../dist/storage.js';

const field = (name, type = 'integer', nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const schema = (...fields) => ({ type: 'struct', fields });

test('uses flat and fallback row normalization safely', () => {
  const small = schema(field('id', 'integer', false), field('name', 'string'));
  const normalizer = flatRowNormalizer(small);
  const values = [];
  normalizer({ id: 1, name: 'a' }, values);
  assert.deepEqual(values, [1, 'a']);
  assert.throws(() => normalizer(null, []), /Expected a Delta row object/);
  assert.throws(() => normalizer({ id: 1, name: 'a', extra: true }, []), /Unknown Delta column/);
  assert.throws(() => normalizer({ id: 1.5, name: 'a' }, []), /Column id/);
  assert.deepEqual(normalizeReplacement(small)({ id: 2, name: null }), { id: 2, name: null });

  const wide = schema(...Array.from({ length: 17 }, (_, index) => field(`c${index}`, 'integer')));
  const fallback = flatRowNormalizer(wide);
  const wideValues = new Array(17);
  fallback({ c0: 3 }, wideValues);
  assert.equal(wideValues[0], 3);
  assert.equal(flatColumnNormalizer(wide), undefined);
  assert.throws(() => fallback(null, []), /Expected a Delta row object/);
  assert.throws(() => fallback({ c0: 3, extra: 4 }, []), /Unknown Delta column/);
  assert.throws(() => normalizer({ id: 1, extra: true }, []), /Unknown Delta column/);
  assert.throws(() => normalizeReplacement(wide)(null), /Expected a Delta row object/);
  const nested = schema(field('value', { type: 'array', elementType: 'integer', containsNull: true }));
  assert.deepEqual(normalizeReplacement(nested)({ value: [1, null] }), { value: [1, null] });

  const scalars = schema(field('id', 'integer', false), field('count', 'long'), field('label', 'string'));
  const normalizeScalars = flatRowNormalizer(scalars);
  const scalarValues = [];
  normalizeScalars({ label: 'ok', count: 9_007_199_254_740_993n, id: 4 }, scalarValues);
  assert.deepEqual(scalarValues, [4, 9_007_199_254_740_993n, 'ok']);
  normalizeScalars({ id: 5, count: 6 }, scalarValues);
  assert.deepEqual(scalarValues, [5, 6, null]);
  assert.throws(() => normalizeScalars({ id: 5, count: 9_223_372_036_854_775_808n }, []), /Column count/);
  assert.throws(() => normalizeScalars({ id: 5, count: 6, extra: true }, []), /Unknown Delta column/);
  assert.throws(() => normalizeScalars({ id: 5, count: 6, label: 7 }, []), /Column label/);
  const hostile = new Proxy({}, {
    ownKeys: () => [],
    getOwnPropertyDescriptor(_target, name) { if (name === 'id') {throw 'descriptor denied';} return undefined; },
  });
  assert.throws(() => normalizeScalars(hostile, []), /Column id: descriptor denied/);

  const longName = 'column'.repeat(350);
  const largeNameSchema = schema(field(longName, 'string'));
  const largeNameValues = [];
  flatRowNormalizer(largeNameSchema)({ [longName]: 'fallback' }, largeNameValues);
  assert.deepEqual(largeNameValues, ['fallback']);

  const originalFunction = globalThis.Function;
  try {
    globalThis.Function = class { constructor() { return () => ({}); } };
    const generatedFallback = flatRowNormalizer(schema(field('factoryFallback', 'integer', false)));
    const fallbackValues = [];
    generatedFallback({ factoryFallback: 7 }, fallbackValues);
    assert.deepEqual(fallbackValues, [7]);

    globalThis.Function = class { constructor() { return () => () => ({}); } };
    const columnFallback = flatColumnNormalizer(schema(field('columnFactoryFallback')));
    assert.throws(() => columnFallback([[]]), { deltaCode: 'INTERNAL_ERROR' });
  } finally {
    globalThis.Function = originalFunction;
  }
});

test('normalizes Delta data paths and checkpoint hints at their boundaries', async () => {
  assert.deepEqual(dataLocation('folder/file.parquet'), { key: 'folder/file.parquet', external: false });
  assert.deepEqual(dataLocation('/folder/file.parquet'), { key: '/folder/file.parquet', external: true });
  assert.deepEqual(dataLocation('s3://bucket/file.parquet'), { key: 's3://bucket/file.parquet', external: true });
  for (const invalid of ['', 'a/../b', 'a%2fb', 'a?b', 'a#b']) {assert.throws(() => dataLocation(invalid), /Invalid Delta data path/);}
  await assert.rejects(readData({ read: async () => Uint8Array.of(1) }, 's3://bucket/file'), /External Delta data path is disabled/);
  assert.deepEqual([...await readData({ readExternal: async (_uri, range) => Uint8Array.of(range.start, range.end) }, 's3://bucket/file', { start: 2, end: 4 })], [2, 4]);

  const names = [
    { name: '00000000000000000001.checkpoint.parquet' },
    { name: '00000000000000000002.checkpoint.12345678-1234-1234-1234-123456789abc.json' },
    { name: '00000000000000000003.checkpoint.0000000001.0000000002.parquet' },
    { name: '00000000000000000003.checkpoint.0000000002.0000000002.parquet' },
    { name: '00000000000000000004.checkpoint.0000000001.0000000002.parquet' },
    { name: 'junk' },
  ];
  const parsed = checkpoints(names);
  assert.deepEqual(parsed.map(({ kind }) => kind), ['multipart', 'uuid', 'classic']);
  assert.equal(parsed[0].files.length, 2);
  assert.throws(() => checkpointSidecarName('some%2Fsidecar.parquet'), /Invalid Delta checkpoint sidecar/);
  assert.equal(await lastCheckpointVersion({ read: async () => new TextEncoder().encode('{"version":4,"checksum":"bad"}') }), undefined);
  assert.equal(await lastCheckpointVersion({ read: async () => Uint8Array.of(0xff) }), undefined);
  await publishLastCheckpoint({}, { version: 4n });
});

test('covers additional invalid deletion vector encodings', async () => {
  const storage = { read: async () => Uint8Array.of(1) };
  assert.throws(() => deletionVectorPath({ storageType: 'u', pathOrInlineDv: 'short' }), /Invalid deletion vector UUID/);
  await assert.rejects(deletionMask(storage, { storageType: 'i', pathOrInlineDv: '_____', sizeInBytes: 12, cardinality: 0 }), /Z85 deletion vector character/);
  await assert.rejects(deletionMask(storage, { storageType: 'i', pathOrInlineDv: '00000', sizeInBytes: 12, cardinality: 0 }), /inline deletion vector size/);
  const valid = { storageType: 'p', pathOrInlineDv: 'v.bin', sizeInBytes: 12, cardinality: 0 };
  await assert.rejects(deletionMask(storage, { ...valid, offset: Number.MAX_SAFE_INTEGER }), /Invalid Roaring bitmap/);
  assert.equal(z85Alphabet.length, 85);
});
