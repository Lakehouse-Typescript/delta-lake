import assert from 'node:assert/strict';
import { test } from 'node:test';
import { deletionMask, deletionVectorPath, z85Alphabet } from '../dist/deletion-vector.js';
import { prepareDeletionVector } from '../dist/deletion-vector-write.js';

class MemoryStorage {
  files = new Map();

  async read(key, range) {
    const bytes = this.files.get(key);
    if (!bytes) {throw Object.assign(new Error(`Missing ${key}`), { code: 'ENOENT' });}
    return bytes.slice(range?.start ?? 0, range?.end ?? bytes.length);
  }
}

function encodeZ85(bytes) {
  const output = [];
  for (let offset = 0; offset < bytes.length; offset += 4) {
    let value = 0;
    for (let index = 0; index < 4; index++) {value = value * 256 + (bytes[offset + index] ?? 0);}
    const group = new Array(5);
    for (let index = 4; index >= 0; index--) {
      group[index] = z85Alphabet[value % 85];
      value = Math.floor(value / 85);
    }
    output.push(...group);
  }
  return output.join('');
}

function inline(bitmap, cardinality) {
  return { storageType: 'i', pathOrInlineDv: encodeZ85(bitmap), sizeInBytes: bitmap.length, cardinality };
}

function roaring64(bitmap, cardinality) {
  const bytes = new Uint8Array(16 + bitmap.length);
  const view = new DataView(bytes.buffer);
  view.setUint32(0, 1681511377, true);
  view.setBigUint64(4, 1n, true);
  view.setUint32(12, 0, true);
  bytes.set(bitmap, 16);
  return inline(bytes, cardinality);
}

function runContainer() {
  const bitmap = new Uint8Array(15);
  const view = new DataView(bitmap.buffer);
  view.setUint32(0, 12347, true);
  bitmap[4] = 1;
  view.setUint16(5, 0, true);
  view.setUint16(7, 2, true);
  view.setUint16(9, 1, true);
  view.setUint16(11, 5, true);
  view.setUint16(13, 2, true);
  return bitmap;
}

function bitmapContainer() {
  const bitmap = new Uint8Array(8208);
  const view = new DataView(bitmap.buffer);
  view.setUint32(0, 12346, true);
  view.setUint32(4, 1, true);
  view.setUint16(8, 0, true);
  view.setUint16(10, 4096, true);
  view.setUint32(12, 16, true);
  for (let value = 0; value <= 4096; value++) {bitmap[16 + (value >>> 3)] |= 1 << (value & 7);}
  return bitmap;
}

function duplicateBucketKeys() {
  const bitmap = new Uint8Array(56);
  const view = new DataView(bitmap.buffer);
  view.setUint32(0, 1681511377, true);
  view.setBigUint64(4, 2n, true);
  view.setUint32(12, 0, true);
  view.setUint32(16, 12346, true);
  view.setUint32(20, 1, true);
  view.setUint16(24, 0, true);
  view.setUint16(26, 0, true);
  view.setUint32(28, 16, true);
  view.setUint16(32, 1, true);
  view.setUint32(34, 0, true);
  view.setUint32(38, 12346, true);
  view.setUint32(42, 1, true);
  view.setUint16(46, 0, true);
  view.setUint16(48, 0, true);
  view.setUint32(50, 16, true);
  view.setUint16(54, 2, true);
  return inline(bitmap, 2);
}

test('decodes array, run, bitmap, and high bucket deletion containers', async () => {
  const storage = new MemoryStorage();
  const arrays = prepareDeletionVector([1, 3, 7]).descriptor;
  const arrayMask = await deletionMask(storage, arrays);
  assert.equal(arrayMask.has(1), true);
  assert.equal(arrayMask.has(2), false);
  assert.equal(arrayMask.has(7), true);

  const runMask = await deletionMask(storage, roaring64(runContainer(), 3));
  assert.deepEqual([4, 5, 6, 7, 8].map((index) => runMask.has(index)), [false, true, true, true, false]);

  const bitmapMask = await deletionMask(storage, roaring64(bitmapContainer(), 4097));
  assert.equal(bitmapMask.has(4096), true);
  assert.equal(bitmapMask.has(4097), false);

  const high = prepareDeletionVector([0x1_0000_0000 + 4]).descriptor;
  const highMask = await deletionMask(storage, high);
  assert.equal(highMask.has(4), false);
  assert.equal(highMask.has(0x1_0000_0000 + 4), true);
});

test('resolves deletion vector paths and checks inline and sidecar integrity', async () => {
  const storage = new MemoryStorage();
  const prepared = prepareDeletionVector(Array.from({ length: 5000 }, (_, index) => index));
  assert.equal(deletionVectorPath(prepared.descriptor), prepared.sidecar.key);
  assert.equal(deletionVectorPath({ storageType: 'p', pathOrInlineDv: 'relative/vector.bin' }), 'relative/vector.bin');
  assert.equal(deletionVectorPath({ storageType: 'i', pathOrInlineDv: '' }), undefined);
  assert.throws(() => deletionVectorPath({ storageType: 'x', pathOrInlineDv: '' }), /Unsupported deletion vector storage type/);

  storage.files.set(prepared.sidecar.key, prepared.sidecar.bytes);
  const sidecarMask = await deletionMask(storage, prepared.descriptor);
  assert.equal(sidecarMask.has(4999), true);
  assert.equal(sidecarMask.has(5000), false);

  const badChecksum = prepared.sidecar.bytes.slice();
  badChecksum[badChecksum.length - 1] ^= 1;
  storage.files.set(prepared.sidecar.key, badChecksum);
  await assert.rejects(deletionMask(storage, prepared.descriptor), /checksum mismatch/);
  await assert.rejects(deletionMask(storage, { ...prepared.descriptor, offset: -1 }), /Invalid Delta deletion vector offset/);
  await assert.rejects(deletionMask(storage, { ...prepared.descriptor, sizeInBytes: 1 }), /Invalid Delta deletion vector size/);
  await assert.rejects(
    deletionMask(storage, { ...prepared.descriptor, storageType: 'p', pathOrInlineDv: 'missing' }),
    (error) => error.deltaCode === 'FILE_NOT_FOUND' && error.code === 'ENOENT'
      && error.cause instanceof Error && error.cause.message === 'Missing missing',
  );

  await assert.rejects(deletionMask(storage, { storageType: 'i', pathOrInlineDv: 'bad', sizeInBytes: 12, cardinality: 0 }), /Invalid Z85 deletion vector length/);
  await assert.rejects(deletionMask(storage, { storageType: 'i', pathOrInlineDv: '#####', sizeInBytes: 12, cardinality: 0 }), /Invalid Z85 deletion vector group/);
});

test('rejects malformed roaring containers and unsupported sidecar versions', async () => {
  const storage = new MemoryStorage();
  const malformed = roaring64(runContainer(), 4);
  await assert.rejects(deletionMask(storage, malformed), /Invalid Roaring bitmap/);
  await assert.rejects(deletionMask(storage, duplicateBucketKeys()), /Invalid Roaring bitmap/);
  await assert.rejects(deletionMask(storage, inline(new Uint8Array(12), 0)), /Unsupported Delta deletion vector bitmap format/);

  const oversized = new Uint8Array(8);
  const oversizedView = new DataView(oversized.buffer);
  oversizedView.setUint32(0, 12346, true);
  oversizedView.setUint32(4, 65_537, true);
  await assert.rejects(deletionMask(storage, roaring64(oversized, 0)), /Invalid Roaring bitmap/);

  const offsetMismatch = new Uint8Array(16);
  const mismatchView = new DataView(offsetMismatch.buffer);
  mismatchView.setUint32(0, 12346, true);
  mismatchView.setUint32(4, 1, true);
  mismatchView.setUint32(12, 0, true);
  await assert.rejects(deletionMask(storage, roaring64(offsetMismatch, 0)), /Invalid Roaring bitmap/);

  const truncated = new Uint8Array(16);
  const truncatedView = new DataView(truncated.buffer);
  truncatedView.setUint32(0, 12346, true);
  truncatedView.setUint32(4, 1, true);
  truncatedView.setUint16(10, 1, true);
  truncatedView.setUint32(12, 16, true);
  await assert.rejects(deletionMask(storage, roaring64(truncated, 2)), /Invalid Roaring bitmap/);

  const tooManyBuckets = new Uint8Array(12);
  const bucketsView = new DataView(tooManyBuckets.buffer);
  bucketsView.setUint32(0, 1681511377, true);
  bucketsView.setBigUint64(4, 2n, true);
  await assert.rejects(deletionMask(storage, inline(tooManyBuckets, 0)), /Invalid Roaring bitmap/);

  const valid = prepareDeletionVector([1]).descriptor;
  const bytes = new Uint8Array(valid.sizeInBytes + 9);
  bytes[0] = 2;
  storage.files.set('vector.bin', bytes);
  await assert.rejects(deletionMask(storage, {
    storageType: 'p', pathOrInlineDv: 'vector.bin', sizeInBytes: valid.sizeInBytes, cardinality: 1,
  }), /Unsupported Delta deletion vector file format/);
});
