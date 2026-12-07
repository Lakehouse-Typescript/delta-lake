const table = new DataView(new ArrayBuffer(256 * 4));
for (let value = 0; value < 256; value++) {
  let crc = value;
  for (let bit = 0; bit < 8; bit++) {crc = (crc & 1) ? 0xedb88320 ^ crc >>> 1 : crc >>> 1;}
  table.setUint32(value * 4, crc >>> 0, true);
}

export function crc32(bytes: Uint8Array): number {
  let crc = 0xffffffff;
  for (const byte of bytes) {crc = (crc >>> 8) ^ table.getUint32(((crc ^ byte) & 0xff) * 4, true);}
  return (crc ^ 0xffffffff) >>> 0;
}
