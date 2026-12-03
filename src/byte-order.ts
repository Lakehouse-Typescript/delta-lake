const encoder = new TextEncoder();

export function compareBytes(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.byteLength, right.byteLength);
  for (let index = 0; index < length; index++) {
    const a = left[index] ?? 0;
    const b = right[index] ?? 0;
    if (a !== b) {return a - b;}
  }
  return left.byteLength - right.byteLength;
}

export function compareUtf8(left: string, right: string): number {
  return compareBytes(encoder.encode(left), encoder.encode(right));
}
