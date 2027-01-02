import assert from 'node:assert/strict';
import { test } from 'node:test';
import { crc32 as referenceCrc32 } from 'node:zlib';
import { compareBytes, compareUtf8, utf8Value } from '../dist/byte-order.js';
import { crc32 } from '../dist/crc32.js';
import { md5 } from '../dist/md5.js';
import { retentionMillis } from '../dist/retention.js';
import { getRowTrackingValues, preserveRowTracking, rowTrackingSymbol } from '../dist/writer-row-tracking.js';

test('compares bytes and UTF-8 strings lexicographically', () => {
  const bytes = Uint8Array.of(255, 1, 2, 1, 3);
  assert.equal(compareBytes(bytes.subarray(1, 3), bytes.subarray(3)), -1);
  assert.equal(compareBytes(new Uint8Array(), new Uint8Array()), 0);
  assert.equal(compareBytes(Uint8Array.of(1, 2), Uint8Array.of(1, 2)), 0);
  assert.equal(compareBytes(Uint8Array.of(1, 2), Uint8Array.of(1, 3)), -1);
  assert.equal(compareBytes(Uint8Array.of(2), Uint8Array.of(1)), 1);
  assert.equal(compareBytes(Uint8Array.of(1), Uint8Array.of(1, 0)), -1);
  assert.ok(compareUtf8('é', 'z') > 0);
});

test('computes CRC-32 and MD5 vectors', () => {
  assert.equal(crc32(new Uint8Array()), 0);
  assert.equal(crc32(new TextEncoder().encode('123456789')), 0xcbf43926);
  assert.equal(md5(''), 'd41d8cd98f00b204e9800998ecf8427e');
  assert.equal(md5('abc'), '900150983cd24fb0d6963f7d28e17f72');
  assert.equal(md5('The quick brown fox jumps over the lazy dog'), '9e107d9d372bb6826bd81d3542a419d6');
});

test('parses retention intervals and rejects incomplete or out-of-range values', () => {
  assert.equal(retentionMillis('interval 1 microsecond'), 1);
  assert.equal(retentionMillis('1 millisecond'), 1);
  assert.equal(retentionMillis('1 second 2 hours'), 7_201_000);
  assert.equal(retentionMillis('1 day 2 hours 3 minutes 4 seconds 5 milliseconds'),
    86_400_000 + 7_200_000 + 180_000 + 4_005);
  assert.equal(retentionMillis('INTERVAL 30 DAYS'), 30 * 86_400_000);
  assert.equal(retentionMillis('1 second 500 microseconds'), 1_001);
  assert.equal(retentionMillis('2 weeks'), 1_209_600_000);
  for (const value of ['', 'tomorrow', '1 day trailing', '2 days and 1 hour', '1.5 days',
    '999999999999999999 days', '99999999999999999999 days', '9000000000000000000 days']) {
    assert.throws(() => retentionMillis(value), { deltaCode: 'INVALID_ARGUMENT' });
  }
});

test('validates preserved row-tracking metadata on data rows', () => {
  const plain = { id: 1 };
  assert.equal(getRowTrackingValues(plain), undefined);
  preserveRowTracking(plain, { rowId: 4n, rowCommitVersion: 3n });
  assert.deepEqual(getRowTrackingValues(plain), { rowId: 4n, rowCommitVersion: 3n });

  const idOnly = {};
  preserveRowTracking(idOnly, { rowId: 0n });
  assert.deepEqual(getRowTrackingValues(idOnly), { rowId: 0n });
  const versionOnly = {};
  preserveRowTracking(versionOnly, { rowCommitVersion: 1n });
  assert.deepEqual(getRowTrackingValues(versionOnly), { rowCommitVersion: 1n });

  for (const invalid of [{ rowId: 1 }, { rowCommitVersion: '1' }, []]) {
    const row = {};
    Object.defineProperty(row, rowTrackingSymbol, { value: invalid });
    assert.throws(() => getRowTrackingValues(row), { deltaCode: 'INVALID_ARGUMENT' });
  }
});

test('normalizes only unpaired surrogates in UTF-8 keys', () => {
  for (const value of ['abc', '😀', '\uFEFF😀\uDC00', '\uD800😀\uDFFF', '\uDC00\uD800']) {
    assert.equal(utf8Value(value), Buffer.from(value).toString('utf8'));
  }
});

test('CRC-32 matches zlib across unaligned slices and partial blocks', () => {
  const bytes = Uint8Array.from({ length: 520 }, (_, i) => i * 73 + 19);
  for (let offset = 0; offset < 8; offset++) {
    for (let length = 0; length <= 512; length++) {
      const slice = bytes.subarray(offset, offset + length);
      assert.equal(crc32(slice), referenceCrc32(slice));
    }
  }
});
