import { requireDefined } from './errors.js';
const minimumMatch = 4;
const maximumDistance = 65_535;
const hashBits = 13;

export function compressLz4Raw(input: Uint8Array): Uint8Array {
  const output = new Uint8Array(input.length + Math.floor(input.length / 255) + 16);
  let written = 0;
  const writeLength = (length: number) => {
    while (length >= 255) {
      output[written++] = 255;
      length -= 255;
    }
    output[written++] = length;
  };
  const writeLiterals = (start: number, end: number) => {
    const size = end - start;
    if (size >= 15) {writeLength(size - 15);}
    output.set(input.subarray(start, end), written);
    written += size;
  };

  let literalStart = 0;
  if (input.length >= 13) {
    // Reserve the final five bytes as literals, with twelve bytes after the last match starts.
    const matchLimit = input.length - 5;
    const words = new DataView(input.buffer, input.byteOffset, input.byteLength);
    const positions = new Uint32Array(1 << hashBits);
    for (let at = 0; at <= input.length - 12;) {
      const word = words.getUint32(at, true);
      const hash = Math.imul(word, 0x9e3779b1) >>> (32 - hashBits);
      const candidate = requireDefined(positions[hash]) - 1;
      positions[hash] = at + 1;
      const distance = at - candidate;
      if (candidate < 0 || distance > maximumDistance || words.getUint32(candidate, true) !== word) {
        at++;
        continue;
      }

      let end = at + minimumMatch;
      while (end < matchLimit && input[end] === input[end - distance]) {end++;}
      const matchLength = end - at - minimumMatch;
      output[written++] = (Math.min(15, at - literalStart) << 4) | Math.min(15, matchLength);
      writeLiterals(literalStart, at);
      output[written++] = distance & 255;
      output[written++] = distance >>> 8;
      if (matchLength >= 15) {writeLength(matchLength - 15);}
      literalStart = at = end;
    }
  }

  output[written++] = Math.min(15, input.length - literalStart) << 4;
  writeLiterals(literalStart, input.length);
  return output.subarray(0, written);
}
