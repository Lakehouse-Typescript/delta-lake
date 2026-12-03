import { DeltaError, requireDefined } from './errors.js';
import { randomUUID } from 'node:crypto';
import { crc32 } from './crc32.js';
import { deletionVectorPath } from './deletion-vector.js';
import type { DeletionVector } from './protocol.js';
import { encodeZ85 } from './z85.js';

const roaring64Magic = 1681511377;
const roaring32Cookie = 12346;
const maxArrayCardinality = 4096;
const bitmapBytes = 8192;
const maxInlineBytes = 4096;

interface RoaringBucket {
  readonly high: number;
  readonly containers: Map<number, number[]>;
  size: number;
}

function roaringBuckets(indices: readonly number[]): RoaringBucket[] {
  const buckets: RoaringBucket[] = [];
  let bucket: RoaringBucket | undefined;
  for (const index of indices) {
    const high = Math.floor(index / 0x1_0000_0000);
    if (!bucket || bucket.high !== high) {
      bucket = { high, containers: new Map<number, number[]>(), size: 8 };
      buckets.push(bucket);
    }
    const key = (index >>> 16) & 0xffff;
    let container = bucket.containers.get(key);
    if (!container) {
      container = [];
      bucket.containers.set(key, container);
      bucket.size += 8;
    }
    container.push(index & 0xffff);
    if (container.length <= maxArrayCardinality) {bucket.size += 2;}
  }
  return buckets;
}

function portableBitmap(indices: readonly number[]): Uint8Array {
  const buckets = roaringBuckets(indices);
  const length = buckets.reduce((total, bucket) => total + 4 + bucket.size, 12);
  if (length > 0x7fff_ffff) {throw new DeltaError('UNSUPPORTED_FEATURE', 'Delta deletion vector exceeds the supported size');}
  const bytes = new Uint8Array(length);
  const view = new DataView(bytes.buffer);
  view.setUint32(0, roaring64Magic, true);
  view.setBigUint64(4, BigInt(buckets.length), true);
  let bucketOffset = 12;
  for (const { high, containers, size } of buckets) {
    view.setUint32(bucketOffset, high, true);
    const start = bucketOffset + 4;
    view.setUint32(start, roaring32Cookie, true);
    view.setUint32(start + 4, containers.size, true);
    const descriptions = start + 8;
    const offsets = descriptions + containers.size * 4;
    let index = 0;
    let data = offsets + containers.size * 4;
    for (const [key, values] of containers) {
      view.setUint16(descriptions + index * 4, key, true);
      view.setUint16(descriptions + index * 4 + 2, values.length - 1, true);
      view.setUint32(offsets + index * 4, data - start, true);
      if (values.length <= maxArrayCardinality) {
        for (const value of values) {
          view.setUint16(data, value, true);
          data += 2;
        }
      } else {
        for (const value of values) {
          const byte = data + (value >>> 3);
          bytes[byte] = requireDefined(bytes[byte]) | (1 << (value & 7));
        }
        data += bitmapBytes;
      }
      index++;
    }
    bucketOffset = start + size;
  }
  return bytes;
}

export interface PreparedDeletionVector {
  readonly descriptor: DeletionVector;
  readonly sidecar?: { readonly key: string; readonly bytes: Uint8Array };
}

export function prepareDeletionVector(indices: Iterable<number, void, unknown>): PreparedDeletionVector {
  const unique = new Set<number>();
  for (const position of indices) {
    if (!Number.isSafeInteger(position) || position < 0) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta deletion vector row position');}
    unique.add(position);
  }
  const positions = [...unique].sort((left, right) => left - right);
  const bitmap = portableBitmap(positions);
  const sizeInBytes = bitmap.length;
  const cardinality = positions.length;
  if (sizeInBytes <= maxInlineBytes) {
    return { descriptor: { storageType: 'i', pathOrInlineDv: encodeZ85(bitmap), sizeInBytes, cardinality } };
  }

  const uuid = randomUUID();
  const uuidBytes = Uint8Array.from({ length: 16 }, (_, index) =>
    Number.parseInt(uuid.replaceAll('-', '').slice(index * 2, index * 2 + 2), 16));
  const descriptor = {
    storageType: 'u', pathOrInlineDv: encodeZ85(uuidBytes),
    offset: 1, sizeInBytes, cardinality,
  };
  const bytes = new Uint8Array(sizeInBytes + 9);
  const view = new DataView(bytes.buffer);
  bytes[0] = 1;
  view.setUint32(1, sizeInBytes);
  bytes.set(bitmap, 5);
  view.setUint32(5 + sizeInBytes, crc32(bitmap));
  return { descriptor, sidecar: { key: requireDefined(deletionVectorPath(descriptor)), bytes } };
}
