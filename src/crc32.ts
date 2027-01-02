// Slice n includes the effect of n trailing zero bytes.
const table = new Uint32Array(8 * 256);
for (let value = 0; value < 256; value++) {
  let crc = value;
  for (let bit = 0; bit < 8; bit++) {crc = (crc & 1) ? 0xedb88320 ^ crc >>> 1 : crc >>> 1;}
  table[value] = crc;
}
for (let i = 256; i < table.length; i++) {
  const previous = table[i - 256] ?? 0;
  table[i] = (previous >>> 8) ^ (table[previous & 0xff] ?? 0);
}

export function crc32(bytes: Uint8Array): number {
  let crc = 0xffffffff;
  let i = 0;
  const length = bytes.length;
  // Avoid allocating a DataView for small bitmaps.
  if (length >= 64) {
    const view = new DataView(bytes.buffer, bytes.byteOffset, length);
    for (; i + 8 <= length; i += 8) {
      const low = crc ^ view.getUint32(i, true);
      const high = view.getUint32(i + 4, true);
      crc = (table[7 * 256 + (low & 255)] ?? 0)
        ^ (table[6 * 256 + ((low >>> 8) & 255)] ?? 0)
        ^ (table[5 * 256 + ((low >>> 16) & 255)] ?? 0)
        ^ (table[4 * 256 + (low >>> 24)] ?? 0)
        ^ (table[3 * 256 + (high & 255)] ?? 0)
        ^ (table[2 * 256 + ((high >>> 8) & 255)] ?? 0)
        ^ (table[256 + ((high >>> 16) & 255)] ?? 0)
        ^ (table[high >>> 24] ?? 0);
    }
  }
  for (; i < length; i++) {
    crc = (crc >>> 8) ^ (table[(crc ^ (bytes[i] ?? 0)) & 255] ?? 0);
  }
  return (crc ^ 0xffffffff) >>> 0;
}
