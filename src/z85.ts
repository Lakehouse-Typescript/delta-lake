import { requireDefined } from './errors.js';
export const z85Alphabet = '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#';

export function encodeZ85(bytes: Uint8Array): string {
  const output = new Array<string>(Math.ceil(bytes.length / 4) * 5);
  for (let offset = 0; offset < bytes.length; offset += 4) {
    let value = 0;
    for (let index = 0; index < 4; index++) {value = value * 256 + (bytes[offset + index] ?? 0);}
    const at = offset / 4 * 5;
    for (let index = 4; index >= 0; index--) {
      output[at + index] = requireDefined(z85Alphabet[value % 85]);
      value = Math.floor(value / 85);
    }
  }
  return output.join('');
}
