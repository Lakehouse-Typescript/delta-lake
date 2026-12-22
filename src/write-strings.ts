import { DeltaError } from './errors.js';
import { isRecord, own, type DeltaField, type DeltaType } from './schema.js';

export const defaultMaxStringBytes = 64 * 1024 * 1024;

export function stringByteLimit(value: number | undefined): number {
  const limit = value ?? defaultMaxStringBytes;
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > defaultMaxStringBytes) {
    throw new DeltaError('INVALID_ARGUMENT', 'maxStringBytes must be an integer between 1 and 67108864');
  }
  return limit;
}

function checkString(value: string, limit: number): void {
  const oversized = () => new DeltaError('INVALID_ARGUMENT', `Delta string exceeds maxStringBytes (${limit})`);
  if (value.length > limit) {throw oversized();}
  if (/^[ -~]*$/u.test(value)) {return;}
  let bytes = 0;
  for (let index = 0; index < value.length; index++) {
    const code = value.charCodeAt(index);
    if (code < 0x80) {bytes++;}
    else if (code < 0x800) {bytes += 2;}
    else if (code >= 0xd800 && code <= 0xdfff) {
      const next = value.charCodeAt(++index);
      if (code > 0xdbff || next < 0xdc00 || next > 0xdfff || Number.isNaN(next)) {
        throw new DeltaError('INVALID_ARGUMENT', 'Delta strings must contain valid Unicode');
      }
      bytes += 4;
    } else {bytes += 3;}
    if (bytes > limit) {throw oversized();}
  }
}

function isUnknownArray(value: unknown): value is readonly unknown[] {return Array.isArray(value);}
function isUnknownMap(value: unknown): value is ReadonlyMap<unknown, unknown> {return value instanceof Map;}

function checkVariant(value: unknown, limit: number): void {
  if (typeof value === 'string') {checkString(value, limit);}
  else if (isUnknownArray(value)) {for (const item of value) {checkVariant(item, limit);}}
  else if (isRecord(value)) {
    for (const [key, item] of Object.entries(value)) {checkString(key, limit); checkVariant(item, limit);}
  }
}

function checkValue(value: unknown, type: DeltaType, limit: number): void {
  if (value == null) {return;}
  if (typeof type === 'string') {
    if (type === 'string' && typeof value === 'string') {checkString(value, limit);}
    else if (type === 'variant') {checkVariant(value, limit);}
  } else if (type.type === 'struct') {
    for (const field of type.fields) {checkValue(own(value, field.name), field.type, limit);}
  } else if (type.type === 'array' && isUnknownArray(value)) {
    for (const item of value) {checkValue(item, type.elementType, limit);}
  } else if (type.type === 'map' && isUnknownMap(value)) {
    for (const [key, item] of value) {checkValue(key, type.keyType, limit); checkValue(item, type.valueType, limit);}
  }
}

export function writeStringValidator(fields: readonly DeltaField[], limit: number): (row: unknown) => void {
  const relevant = fields.filter(({ type }) => typeof type !== 'string' || type === 'string' || type === 'variant');
  return (row) => {
    for (const { name, type } of relevant) {checkValue(own(row, name), type, limit);}
  };
}

export function validateColumnStrings(field: DeltaField, values: ArrayLike<unknown>, limit: number): void {
  if (field.type !== 'string' && field.type !== 'variant') {return;}
  for (let index = 0; index < values.length; index++) {checkValue(values[index], field.type, limit);}
}
