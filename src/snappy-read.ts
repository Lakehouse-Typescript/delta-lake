import { DeltaError, requireDefined } from './errors.js';
import { assertParquetPageSize } from './parquet-limits.js';
function copyLength(input: Uint8Array, offset: number, count: number): number {
  if (offset + count > input.length) {throw new DeltaError('CORRUPT_DATA', 'Truncated Snappy literal header');}
  let value = 0;
  for (let index = 0; index < count; index++) {value += requireDefined(input[offset + index]) * 2 ** (index * 8);}
  return value + 1;
}

interface CopyCursor {
  offset: number;
  written: number;
}

function copyAdjacentWord(input: Uint8Array, out: DataView, cursor: CopyCursor, size: number): boolean {
  const { offset, written } = cursor;
  if (input[offset + 1] !== 13 || offset + 2 >= input.length || size - written < 8) {return false;}
  const distance = requireDefined(input[offset + 2]);
  if (distance < 8 || distance > written) {return false;}
  const start = written - distance;
  const value = (out.getUint32(start, true) & 0xffffff00) | requireDefined(input[offset]);
  const high = out.getUint32(start + 4, true);
  out.setUint32(written, value, true);
  out.setUint32(written + 4, high, true);
  cursor.offset += 3;
  cursor.written += 8;
  return true;
}

function copyLiteral(tag: number, input: Uint8Array, output: Uint8Array, cursor: CopyCursor, size: number): void {
  let length = (tag >>> 2) + 1;
  if (length > 60) {
    const lengthBytes = length - 60;
    length = copyLength(input, cursor.offset, lengthBytes);
    cursor.offset += lengthBytes;
  }
  if (cursor.offset + length > input.length || cursor.written + length > size) {
    throw new DeltaError('CORRUPT_DATA', 'Invalid Snappy literal range');
  }
  if (length >= 16) {output.set(input.subarray(cursor.offset, cursor.offset + length), cursor.written);}
  else {for (let index = 0; index < length; index++) {output[cursor.written + index] = requireDefined(input[cursor.offset + index]);}}
  cursor.offset += length;
  cursor.written += length;
}

function copyReference(
  tag: number, source: DataView, output: Uint8Array, out: DataView, cursor: CopyCursor, size: number,
): void {
  const kind = tag & 3;
  let length = (tag >>> 2) + 1;
  let distance: number;
  if (kind === 1) {
    distance = ((tag & 0xe0) << 3) + source.getUint8(cursor.offset++);
    length = ((tag >>> 2) & 7) + 4;
  } else if (kind === 2) {
    distance = source.getUint16(cursor.offset, true);
    cursor.offset += 2;
  } else {
    distance = source.getUint32(cursor.offset, true);
    cursor.offset += 4;
  }
  if (!distance || distance > cursor.written || cursor.written + length > size) {
    throw new DeltaError('CORRUPT_DATA', 'Invalid Snappy copy range');
  }
  const start = cursor.written - distance;
  if (distance >= 8 && length <= 8 && cursor.written + 8 <= size) {
    // Bytes beyond the cursor are overwritten by the next command before it reads them.
    out.setUint32(cursor.written, out.getUint32(start, true), true);
    out.setUint32(cursor.written + 4, out.getUint32(start + 4, true), true);
  } else {
    let index = 0;
    if (distance >= 4) {
      for (; index + 4 <= length; index += 4) {
        out.setUint32(cursor.written + index, out.getUint32(start + index, true), true);
      }
    }
    for (; index < length; index++) {output[cursor.written + index] = requireDefined(output[start + index]);}
  }
  cursor.written += length;
}

export function decompressSnappyBlock(input: Uint8Array, size: number): Uint8Array {
  assertParquetPageSize(size);
  const cursor = { offset: 0, written: 0 };
  let declared = 0;
  for (let shift = 0; shift <= 28; shift += 7) {
    const byte = input[cursor.offset++];
    if (byte === undefined || (shift === 28 && byte > 15)) {throw new DeltaError('CORRUPT_DATA', 'Invalid Snappy preamble');}
    declared += (byte & 127) * 2 ** shift;
    if (byte < 128) {break;}
  }
  if (declared !== size) {throw new DeltaError('CORRUPT_DATA', 'Snappy block size differs from the page header');}
  const output = new Uint8Array(size);
  const out = new DataView(output.buffer);
  const source = new DataView(input.buffer, input.byteOffset, input.byteLength);
  while (cursor.offset < input.length) {
    const tag = requireDefined(input[cursor.offset++]);
    if (tag === 0 && copyAdjacentWord(input, out, cursor, size)) {continue;}
    const kind = tag & 3;
    if (kind === 0) {copyLiteral(tag, input, output, cursor, size);}
    else {copyReference(tag, source, output, out, cursor, size);}
  }
  if (cursor.written !== size) {throw new DeltaError('CORRUPT_DATA', 'Incomplete Snappy block');}
  return output;
}
