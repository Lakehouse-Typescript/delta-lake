import { DeltaError } from './errors.js';
/*!
 * Adapted from snappyjs, Copyright (c) 2016 Zhipeng Jia.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

const fragmentSize = 64 * 1024;
const maxHashBits = 14;
const hashTables = new Array<Uint16Array | undefined>(maxHashBits + 1);

function writeLiteral(input: Uint8Array, start: number, end: number, output: Uint8Array, offset: number): number {
  const length = end - start;
  const encodedLength = length - 1;
  if (length <= 60) {
    output[offset++] = encodedLength << 2;
  } else if (length < 256) {
    output[offset++] = 60 << 2;
    output[offset++] = encodedLength;
  } else {
    output[offset++] = 61 << 2;
    output[offset++] = encodedLength;
    output[offset++] = encodedLength >>> 8;
  }
  if (length >= 16) {output.set(input.subarray(start, end), offset);}
  else {
    for (let i = 0; i < length; i++) {
      const byte = input[start + i];
      if (byte === undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Snappy literal range');}
      output[offset + i] = byte;
    }
  }
  return offset + length;
}

function writeCopy(output: Uint8Array, offset: number, distance: number, length: number): number {
  while (length > 64) {
    const count = length >= 68 ? 64 : 60;
    output[offset++] = 2 | ((count - 1) << 2);
    output[offset++] = distance;
    output[offset++] = distance >>> 8;
    length -= count;
  }
  if (length < 12 && distance < 2048) {
    output[offset++] = 1 | ((length - 4) << 2) | ((distance >>> 8) << 5);
    output[offset++] = distance;
  } else {
    output[offset++] = 2 | ((length - 1) << 2);
    output[offset++] = distance;
    output[offset++] = distance >>> 8;
  }
  return offset;
}

function compressFragment(input: Uint8Array, words: DataView, start: number, end: number,
  output: Uint8Array, offset: number): number {
  const searchEnd = end - 15;
  const lastWord = end - 4;
  let position = start + 1;
  let literalStart = start;
  if (position <= searchEnd) {
    const bits = Math.min(maxHashBits, 31 - Math.clz32(end - start));
    const shift = 32 - bits;
    const table = hashTables[bits] ??= new Uint16Array(1 << bits);
    table.fill(0);

    search: while (position <= searchEnd) {
      let skip = 32;
      let candidate: number;
      for (;;) {
        const word = words.getInt32(position, true);
        const hash = (word * 0x1e35a7bd) >>> shift;
        candidate = start + (table[hash] ?? 0);
        table[hash] = position - start;
        if (word === words.getInt32(candidate, true)) {break;}
        position += skip++ >>> 5;
        if (position > searchEnd) {break search;}
      }

      offset = writeLiteral(input, literalStart, position, output, offset);
      for (;;) {
        const distance = position - candidate;
        let endOfMatch = position + 4;
        while (endOfMatch <= lastWord && words.getInt32(endOfMatch, true) === words.getInt32(endOfMatch - distance, true)) {
          endOfMatch += 4;
        }
        while (endOfMatch < end && input[endOfMatch] === input[endOfMatch - distance]) {endOfMatch++;}
        offset = writeCopy(output, offset, distance, endOfMatch - position);
        position = literalStart = endOfMatch;
        if (position >= searchEnd) {break search;}

        const previous = (words.getInt32(position - 1, true) * 0x1e35a7bd) >>> shift;
        table[previous] = position - 1 - start;
        const word = words.getInt32(position, true);
        const hash = (word * 0x1e35a7bd) >>> shift;
        candidate = start + (table[hash] ?? 0);
        table[hash] = position - start;
        if (word !== words.getInt32(candidate, true)) {break;}
      }
      position++;
    }
  }
  return literalStart < end ? writeLiteral(input, literalStart, end, output, offset) : offset;
}

export function compressSnappy(input: Uint8Array): Uint8Array {
  const length = input.byteLength;
  if (length > 0xffffffff) {throw new DeltaError('UNSUPPORTED_FEATURE', 'Snappy input exceeds 32-bit length');}
  const output = new Uint8Array(32 + length + Math.floor(length / 6));
  let offset = 0;
  let remaining = length;
  while (remaining >= 128) {
    output[offset++] = (remaining & 127) | 128;
    remaining >>>= 7;
  }
  output[offset++] = remaining;
  const words = new DataView(input.buffer, input.byteOffset, length);
  for (let start = 0; start < length; start += fragmentSize) {
    offset = compressFragment(input, words, start, Math.min(start + fragmentSize, length), output, offset);
  }
  return output.subarray(0, offset);
}
