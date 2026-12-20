import { DeltaError } from './errors.js';
import { isPlainRecord } from './plain-record.js';
import { isPreservedVariantValue, isVariantScalarValue } from './variant.js';

const minVariantLong = -(1n << 63n);
const maxVariantLong = (1n << 63n) - 1n;

function isNormalizedVariant(value: unknown): boolean {
  return isPreservedVariantValue(value) || isVariantScalarValue(value);
}

export function normalizeVariant(value: unknown, ancestors = new Set<object>()): unknown {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') {return value;}
  if (typeof value === 'number') {return value;}
  if (isNormalizedVariant(value)) {return value;}
  if (typeof value === 'bigint') {
    if (value < minVariantLong || value > maxVariantLong) {throw new DeltaError('INVALID_ARGUMENT', 'Delta Variant integer is outside the signed 64-bit range');}
    return value;
  }
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid date in Delta Variant value');}
    return new Date(value.getTime());
  }
  if (value instanceof Uint8Array) {return new Uint8Array(value);}
  if (typeof value !== 'object' || value === null || ancestors.has(value)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Expected an acyclic Delta Variant value');
  }
  ancestors.add(value);
  try {
    if (Array.isArray(value)) {
      if (Object.getOwnPropertySymbols(value).length) {throw new DeltaError('INVALID_ARGUMENT', 'Delta Variant arrays cannot contain symbol keys');}
      for (const key of Object.keys(value)) {
        const index = Number(key);
        if (!Number.isSafeInteger(index) || index < 0 || index >= value.length || String(index) !== key) {
          throw new DeltaError('INVALID_ARGUMENT', 'Delta Variant arrays cannot contain named properties');
        }
      }
      return Array.from({ length: value.length }, (_, index) => {
        const descriptor = Object.getOwnPropertyDescriptor(value, String(index));
        if (!descriptor) {return null;}
        if (!('value' in descriptor)) {throw new DeltaError('INVALID_ARGUMENT', 'Delta Variant arrays cannot contain accessors');}
        return descriptor.value === undefined ? null : normalizeVariant(descriptor.value, ancestors);
      });
    }
    if (!isPlainRecord(value) || Object.getOwnPropertySymbols(value).length) {
      throw new DeltaError('INVALID_ARGUMENT', 'Expected a plain object in Delta Variant value');
    }
    const entries: [string, unknown][] = Object.keys(value).map((key) => {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (!descriptor || !('value' in descriptor)) {throw new DeltaError('INVALID_ARGUMENT', 'Delta Variant objects cannot contain accessors');}
      return [key, normalizeVariant(descriptor.value, ancestors)];
    });
    return Object.fromEntries(entries);
  } finally {
    ancestors.delete(value);
  }
}
