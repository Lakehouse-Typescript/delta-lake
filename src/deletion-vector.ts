import { DeltaError, requireDefined } from './errors.js';
import { crc32 } from './crc32.js';
import { UnsupportedDeltaFeatureError, type DeletionVector } from './protocol.js';
import { readData, type DeltaStorage } from './storage.js';
import { z85Alphabet } from './z85.js';

export { z85Alphabet } from './z85.js';

function decodeZ85(text: string): Uint8Array {
  if (text.length % 5 !== 0) {throw new DeltaError('CORRUPT_DATA', 'Invalid Z85 deletion vector length');}
  const decoded = new Uint8Array(text.length / 5 * 4);
  const result = new DataView(decoded.buffer);
  for (let offset = 0; offset < text.length; offset += 5) {
    let value = 0;
    for (let index = offset; index < offset + 5; index++) {
      const digit = z85Alphabet.indexOf(requireDefined(text[index]));
      if (digit === -1) {throw new DeltaError('CORRUPT_DATA', 'Invalid Z85 deletion vector character');}
      value = value * 85 + digit;
    }
    if (value > 0xffffffff) {throw new DeltaError('CORRUPT_DATA', 'Invalid Z85 deletion vector group');}
    result.setUint32(offset / 5 * 4, value, false);
  }
  return decoded;
}

function uuidFromZ85(text: string): string {
  if (text.length !== 20) {throw new DeltaError('CORRUPT_DATA', 'Invalid deletion vector UUID');}
  const bytes = Array.from(decodeZ85(text), (byte) => byte.toString(16).padStart(2, '0')).join('');
  return [bytes.slice(0, 8), bytes.slice(8, 12), bytes.slice(12, 16), bytes.slice(16, 20), bytes.slice(20)].join('-');
}

const invalid = () => new DeltaError('CORRUPT_DATA', 'Invalid Roaring bitmap in Delta deletion vector');
type Container = (lowBits: number) => boolean;

function validateArrayContainer(view: DataView, position: number, cardinality: number): void {
  for (let entry = 1; entry < cardinality; entry++) {
    if (view.getUint16(position + (entry - 1) * 2, true) >= view.getUint16(position + entry * 2, true)) {throw invalid();}
  }
}

function roaring32(view: DataView, start: number): {
  readonly containers: Map<number, Container>; readonly end: number; readonly count: bigint;
} {
  let offset = start;
  const cookie = view.getUint32(offset, true);
  offset += 4;
  let size: number;
  let runBitmap: number | undefined;
  if (cookie === 12346) {
    size = view.getUint32(offset, true);
    offset += 4;
  } else if ((cookie & 0xffff) === 12347) {
    size = (cookie >>> 16) + 1;
    runBitmap = offset;
    offset += Math.ceil(size / 8);
  } else {
    throw invalid();
  }
  if (size > 65536) {throw invalid();}
  const descriptions = offset;
  offset += size * 4;
  const offsets = runBitmap === undefined || size >= 4 ? offset : undefined;
  if (offsets !== undefined) {offset += size * 4;}

  const containers = new Map<number, Container>();
  let lastKey = -1;
  let count = 0n;
  for (let index = 0; index < size; index++) {
    const key = view.getUint16(descriptions + index * 4, true);
    const cardinality = 1 + view.getUint16(descriptions + index * 4 + 2, true);
    if (key <= lastKey || offsets !== undefined && view.getUint32(offsets + index * 4, true) !== offset - start) {throw invalid();}
    lastKey = key;
    count += BigInt(cardinality);
    const isRun = runBitmap !== undefined && (view.getUint8(runBitmap + (index >>> 3)) & (1 << (index & 7))) !== 0;
    const position = offset;
    if (isRun) {
      const runs = view.getUint16(position, true);
      offset += 2 + runs * 4;
      if (offset > view.byteLength) {throw invalid();}
      let cardinalityCheck = 0;
      let previousEnd = -1;
      for (let run = 0; run < runs; run++) {
        const start = view.getUint16(position + 2 + run * 4, true);
        const end = start + view.getUint16(position + 4 + run * 4, true);
        if (start <= previousEnd || end > 65535) {throw invalid();}
        previousEnd = end;
        cardinalityCheck += end - start + 1;
      }
      if (cardinalityCheck !== cardinality) {throw invalid();}
      containers.set(key, (value) => {
        for (let run = 0; run < runs; run++) {
          const start = view.getUint16(position + 2 + run * 4, true);
          if (value < start) {return false;}
          if (value <= start + view.getUint16(position + 4 + run * 4, true)) {return true;}
        }
        return false;
      });
    } else if (cardinality > 4096) {
      offset += 8192;
      if (offset > view.byteLength) {throw invalid();}
      let cardinalityCheck = 0;
      for (let byte = position; byte < offset; byte++) {
        for (let bits = view.getUint8(byte); bits !== 0; bits &= bits - 1) {cardinalityCheck++;}
      }
      if (cardinalityCheck !== cardinality) {throw invalid();}
      containers.set(key, (value) => (view.getUint8(position + (value >>> 3)) & (1 << (value & 7))) !== 0);
    } else {
      offset += cardinality * 2;
      if (offset > view.byteLength) {throw invalid();}
      validateArrayContainer(view, position, cardinality);
      containers.set(key, (value) => {
        let lower = 0;
        let upper = cardinality;
        while (lower < upper) {
          const middle = (lower + upper) >>> 1;
          const entry = view.getUint16(position + middle * 2, true);
          if (value === entry) {return true;}
          if (value < entry) {upper = middle;}
          else {lower = middle + 1;}
        }
        return false;
      });
    }
  }
  return { containers, end: offset, count };
}

export interface RowMask {
  has(index: number): boolean;
}

function roaring64(bytes: Uint8Array, cardinality: number | bigint): RowMask {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (view.getUint32(0, true) !== 1681511377) {
    throw new UnsupportedDeltaFeatureError('Unsupported Delta deletion vector bitmap format');
  }
  const buckets = view.getBigUint64(4, true);
  if (buckets > BigInt(Math.floor(bytes.byteLength / 12))) {throw invalid();}
  let offset = 12;
  let lastKey = -1;
  let count = 0n;
  const masks = new Map<number, Map<number, Container>>();
  for (let bucket = 0n; bucket < buckets; bucket++) {
    const key = view.getUint32(offset, true);
    if (key <= lastKey || key > 0x7fffffff) {throw invalid();}
    lastKey = key;
    const parsed = roaring32(view, offset + 4);
    offset = parsed.end;
    masks.set(key, parsed.containers);
    count += parsed.count;
  }
  if (offset !== bytes.byteLength || count !== BigInt(cardinality)) {throw invalid();}
  return {
    has(index) {
      const high = Math.floor(index / 0x1_0000_0000);
      return masks.get(high)?.get((index >>> 16) & 0xffff)?.(index & 0xffff) ?? false;
    },
  };
}

export function deletionVectorPath(dv: DeletionVector): string | undefined {
  const path = dv.pathOrInlineDv;
  if (dv.storageType === 'i') {return;}
  if (dv.storageType === 'p') {return path;}
  if (dv.storageType === 'u') {
    const prefix = path.slice(0, -20);
    return `${prefix ? `${prefix}/` : ''}deletion_vector_${uuidFromZ85(path.slice(-20))}.bin`;
  }
  throw new UnsupportedDeltaFeatureError(`Unsupported deletion vector storage type: ${dv.storageType}`);
}

export async function deletionMask(storage: DeltaStorage, dv: DeletionVector, signal?: AbortSignal): Promise<RowMask> {
  const size = dv.sizeInBytes;
  if (!Number.isSafeInteger(size) || size < 12) {throw new DeltaError('CORRUPT_DATA', 'Invalid Delta deletion vector size');}

  if (dv.storageType === 'i') {
    const bytes = decodeZ85(dv.pathOrInlineDv);
    if (bytes.length < size || bytes.length - size > 3) {throw new DeltaError('CORRUPT_DATA', 'Invalid inline deletion vector size');}
    return roaring64(bytes.subarray(0, size), dv.cardinality);
  }

  const path = requireDefined(deletionVectorPath(dv));
  // The first byte identifies the container format. The descriptor offset points to the size field.
  const offset = dv.offset ?? 1;
  if (!Number.isSafeInteger(offset) || offset < 0) {throw new DeltaError('CORRUPT_DATA', 'Invalid Delta deletion vector offset');}
  const version = await readData(storage, path, { start: 0, end: 1 }, signal);
  if (version[0] !== 1) {throw new UnsupportedDeltaFeatureError('Unsupported Delta deletion vector file format');}
  const bytes = await readData(storage, path, { start: offset, end: offset + size + 8 }, signal);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (bytes.byteLength !== size + 8 || view.getUint32(0) !== size) {throw invalid();}
  const bitmap = bytes.subarray(4, 4 + size);
  if (view.getUint32(4 + size) !== crc32(bitmap)) {throw new DeltaError('CORRUPT_DATA', 'Delta deletion vector checksum mismatch');}
  return roaring64(bitmap, dv.cardinality);
}
