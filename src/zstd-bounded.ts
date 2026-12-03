import { Decompress } from 'fzstd';
import { DeltaError } from './errors.js';

const zstdMagic = 0xfd2fb528;
const skippableMagic = 0x184d2a50;

function corruptFrame(): never {
  throw new DeltaError('CORRUPT_DATA', 'Invalid ZSTD Parquet page');
}

function readByte(bytes: Uint8Array, offset: number): number {
  const value = bytes[offset];
  if (value === undefined) {return corruptFrame();}
  return value;
}

function readLittleEndian(bytes: Uint8Array, offset: number, length: number): bigint {
  if (offset + length > bytes.byteLength) {return corruptFrame();}
  let value = 0n;
  for (let index = 0; index < length; index++) {value |= BigInt(readByte(bytes, offset + index)) << BigInt(index * 8);}
  return value;
}

function windowSize(descriptor: number): bigint {
  const base = 1n << BigInt(10 + (descriptor >> 3));
  return base + (base >> 3n) * BigInt(descriptor & 7);
}

function boundedWindowDescriptor(maxBytes: number): number {
  const limit = BigInt(Math.max(maxBytes, 1024));
  for (let descriptor = 1; descriptor <= 255; descriptor++) {
    if (windowSize(descriptor) >= limit) {return descriptor;}
  }
  return 255;
}

function contentSizeLength(flag: number, singleSegment: boolean): number {
  if (flag === 0) {return singleSegment ? 1 : 0;}
  if (flag === 1) {return 2;}
  if (flag === 2) {return 4;}
  return 8;
}

function skipBlocks(bytes: Uint8Array, offset: number, checksum: boolean): number {
  let lastBlock = false;
  while (!lastBlock) {
    const blockHeader = Number(readLittleEndian(bytes, offset, 3));
    offset += 3;
    lastBlock = (blockHeader & 1) !== 0;
    const blockType = (blockHeader >> 1) & 3;
    if (blockType === 3) {return corruptFrame();}
    offset += blockType === 1 ? 1 : blockHeader >> 3;
    if (offset > bytes.byteLength) {return corruptFrame();}
  }
  if (checksum) {offset += 4;}
  if (offset > bytes.byteLength) {return corruptFrame();}
  return offset;
}

function boundFrame(
  bytes: Uint8Array, offset: number, maxBytes: number, knownOutput: bigint,
): { readonly offset: number; readonly knownOutput: bigint } {
  const frameDescriptor = readByte(bytes, offset++);
  if (frameDescriptor & 0x08) {return corruptFrame();}
  const singleSegment = (frameDescriptor & 0x20) !== 0;
  const checksum = (frameDescriptor & 0x04) !== 0;
  const windowOffset = singleSegment ? undefined : offset;
  const window = windowOffset === undefined ? 0n : windowSize(readByte(bytes, offset++));
  const dictionarySize = [0, 1, 2, 4][frameDescriptor & 3];
  if (dictionarySize === undefined) {return corruptFrame();}
  offset += dictionarySize;
  const sizeLength = contentSizeLength(frameDescriptor >> 6, singleSegment);
  let contentSize: bigint | undefined;
  if (sizeLength) {
    contentSize = readLittleEndian(bytes, offset, sizeLength);
    if (sizeLength === 2) {contentSize += 256n;}
    offset += sizeLength;
    knownOutput += contentSize;
    if (knownOutput > BigInt(maxBytes)) {return corruptFrame();}
  }
  if (singleSegment && contentSize === undefined) {return corruptFrame();}
  if (windowOffset !== undefined && window > BigInt(Math.max(maxBytes, 1024))) {
    bytes[windowOffset] = boundedWindowDescriptor(maxBytes);
  }
  return { offset: skipBlocks(bytes, offset, checksum), knownOutput };
}

function boundFrames(input: Uint8Array, maxBytes: number): Uint8Array {
  const bytes = input.slice();
  let offset = 0;
  let knownOutput = 0n;
  let frames = 0;
  while (offset < bytes.byteLength) {
    const magic = Number(readLittleEndian(bytes, offset, 4));
    offset += 4;
    if ((magic & 0xfffffff0) === skippableMagic) {
      const length = Number(readLittleEndian(bytes, offset, 4));
      offset += 4 + length;
      if (offset > bytes.byteLength) {return corruptFrame();}
      continue;
    }
    if (magic !== zstdMagic) {return corruptFrame();}
    const bounded = boundFrame(bytes, offset, maxBytes, knownOutput);
    offset = bounded.offset;
    knownOutput = bounded.knownOutput;
    frames++;
  }
  if (!frames) {return corruptFrame();}
  return bytes;
}

export function decompressZstdBounded(input: Uint8Array, size: number): Uint8Array {
  const boundedInput = boundFrames(input, size);
  const output = new Uint8Array(size);
  let written = 0;
  const decoder = new Decompress((chunk) => {
    if (chunk.byteLength > size - written) {
      throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet decompressed page size');
    }
    output.set(chunk, written);
    written += chunk.byteLength;
  });
  decoder.push(boundedInput, true);
  if (written !== size) {throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet decompressed page size');}
  return output;
}
