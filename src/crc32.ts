const table = Uint32Array.from({ length: 256 }, (_, value) => {
  let crc = value;
  for (let bit = 0; bit < 8; bit++) {crc = (crc & 1) ? 0xedb88320 ^ crc >>> 1 : crc >>> 1;}
  return crc >>> 0;
});

export function crc32(bytes: Uint8Array): number {
  let crc = 0xffffffff;
  for (const byte of bytes) {crc = (crc >>> 8) ^ (table[(crc ^ byte) & 0xff] ?? 0);}
  return (crc ^ 0xffffffff) >>> 0;
}
