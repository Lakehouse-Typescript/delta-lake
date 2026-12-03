import assert from 'node:assert/strict';
import { test } from 'node:test';
import { deletionMask, deletionVectorPath } from '../dist/deletion-vector.js';
import { prepareDeletionVector } from '../dist/deletion-vector-write.js';

test('encodes inline deletion positions with deduplication and 64-bit buckets', async () => {
  const positions = [0x1_0000_0000 + 6, 1, 65536, 65535, 1, 0, Number.MAX_SAFE_INTEGER];
  const { descriptor, sidecar } = prepareDeletionVector(positions);
  assert.equal(descriptor.storageType, 'i');
  assert.equal(descriptor.cardinality, 6);
  assert.equal(descriptor.offset, undefined);
  assert.equal(sidecar, undefined);
  const mask = await deletionMask({ read: () => assert.fail('inline vectors require no file') }, descriptor);
  for (const position of positions) {assert.ok(mask.has(position));}
  for (const position of [2, 131072, 0x1_0000_0000 + 5, Number.MAX_SAFE_INTEGER - 1]) {assert.ok(!mask.has(position));}
  assert.throws(() => prepareDeletionVector([0, -1]), /Invalid Delta deletion vector row position/);
  assert.throws(() => prepareDeletionVector([0, 1.5]), /Invalid Delta deletion vector row position/);
});

test('encodes dense containers as a checksummed UUID sidecar', async () => {
  const positions = [...Array.from({ length: 5000 }, (_, index) => index * 2), 65537, 0x1_0000_0000 + 7];
  const { descriptor, sidecar } = prepareDeletionVector(positions);
  assert.equal(descriptor.storageType, 'u');
  assert.equal(descriptor.offset, 1);
  assert.match(sidecar.key, /^deletion_vector_[a-f0-9-]{36}\.bin$/);
  assert.equal(deletionVectorPath(descriptor), sidecar.key);
  assert.equal(sidecar.bytes.length, descriptor.sizeInBytes + 9);
  const storage = {
    read(key, { start, end }) {
      assert.equal(key, sidecar.key);
      return Promise.resolve(sidecar.bytes.subarray(start, end));
    },
  };
  const mask = await deletionMask(storage, descriptor);
  for (const position of positions) {assert.ok(mask.has(position));}
  for (const position of [1, 9999, 65538, 0x1_0000_0000 + 8]) {assert.ok(!mask.has(position));}
  sidecar.bytes[6] ^= 1;
  await assert.rejects(deletionMask(storage, descriptor), /checksum mismatch/);
});
