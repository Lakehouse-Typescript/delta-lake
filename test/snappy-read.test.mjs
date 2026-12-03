import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decompressSnappyBlock } from '../dist/snappy-read.js';

test('reads Snappy literal and copy encodings and validates malformed blocks', () => {
  assert.deepEqual(decompressSnappyBlock(Uint8Array.of(16, 60, ...Array.from({ length: 16 }, (_, index) => index)), 16),
    Uint8Array.from({ length: 16 }, (_, index) => index));
  assert.deepEqual(decompressSnappyBlock(Uint8Array.of(61, 240, 60, ...Array.from({ length: 61 }, (_, index) => index)), 61),
    Uint8Array.from({ length: 61 }, (_, index) => index));
  assert.deepEqual(decompressSnappyBlock(Uint8Array.of(8, 12, 1, 2, 3, 4, 1, 4), 8), Uint8Array.of(1, 2, 3, 4, 1, 2, 3, 4));
  assert.deepEqual(decompressSnappyBlock(Uint8Array.of(5, 12, 1, 2, 3, 4, 2, 2, 0), 5), Uint8Array.of(1, 2, 3, 4, 3));
  assert.deepEqual(decompressSnappyBlock(Uint8Array.of(5, 12, 1, 2, 3, 4, 3, 2, 0, 0, 0), 5), Uint8Array.of(1, 2, 3, 4, 3));

  assert.throws(() => decompressSnappyBlock(new Uint8Array(), 0), /Invalid Snappy preamble/);
  assert.throws(() => decompressSnappyBlock(Uint8Array.of(128), 0), /Invalid Snappy preamble/);
  assert.throws(() => decompressSnappyBlock(Uint8Array.of(128, 128, 128, 128, 16), 0), /Invalid Snappy preamble/);
  assert.throws(() => decompressSnappyBlock(Uint8Array.of(0, 240), 0), /Truncated Snappy literal header/);
  assert.throws(() => decompressSnappyBlock(Uint8Array.of(1, 0), 1), /Invalid Snappy literal range/);
  assert.throws(() => decompressSnappyBlock(Uint8Array.of(2, 1, 0), 2), /Invalid Snappy copy range/);
  assert.throws(() => decompressSnappyBlock(Uint8Array.of(1), 1), /Incomplete Snappy block/);
});
