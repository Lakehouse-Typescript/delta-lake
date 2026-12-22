const surrogate = /[\uD800-\uDFFF]/;
const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { ignoreBOM: true });

export function utf8Value(value: string): string {
  return surrogate.test(value) ? decoder.decode(encoder.encode(value)) : value;
}

export function compareBytes(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.byteLength, right.byteLength);
  const leftView = new DataView(left.buffer, left.byteOffset, left.byteLength);
  const rightView = new DataView(right.buffer, right.byteOffset, right.byteLength);
  for (let index = 0; index < length; index++) {
    const a = leftView.getUint8(index);
    const b = rightView.getUint8(index);
    if (a !== b) {return a - b;}
  }
  return left.byteLength - right.byteLength;
}

function utf8CodePoint(value: number): number {
  return value >= 0xd800 && value <= 0xdfff ? 0xfffd : value;
}

export function compareUtf8(left: string, right: string): number {
  if (left === right) {return 0;}
  if (!surrogate.test(left) && !surrogate.test(right)) {return left < right ? -1 : 1;}
  // UTF-8 sorts by code point and encodes unpaired surrogates as U+FFFD.
  let a = 0;
  let b = 0;
  while (a < left.length && b < right.length) {
    const leftPoint = left.codePointAt(a) ?? 0;
    const rightPoint = right.codePointAt(b) ?? 0;
    const order = utf8CodePoint(leftPoint) - utf8CodePoint(rightPoint);
    if (order !== 0) {return order;}
    a += leftPoint > 0xffff ? 2 : 1;
    b += rightPoint > 0xffff ? 2 : 1;
  }
  return Number(a < left.length) - Number(b < right.length);
}
