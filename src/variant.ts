import { variantScalar as parquetVariantScalar } from 'parquet-typescript/internal';
import type { variantEncode } from 'parquet-typescript/internal';
import { isPlainRecord } from './plain-record.js';

export type VariantScalar = ReturnType<typeof parquetVariantScalar.variantScalar>;
export type VariantScalarInput = Parameters<typeof parquetVariantScalar.variantScalar>[0];
export type EncodedParquetVariant = ReturnType<typeof variantEncode.encodeVariant>;

const preservedVariantTag: unique symbol = Symbol('Delta Parquet Variant');

export interface PreservedVariantValue {
  readonly [preservedVariantTag]: true;
  readonly value: unknown;
  readonly encoded: EncodedParquetVariant;
}

export function variantScalarValue(value: VariantScalarInput): VariantScalar {
  return parquetVariantScalar.variantScalar(value);
}

export function isVariantScalarValue(value: unknown): value is VariantScalar {
  return parquetVariantScalar.isVariantScalar(value);
}

export function preserveParquetVariant(value: unknown, encoded: EncodedParquetVariant): PreservedVariantValue {
  const preserved: PreservedVariantValue = { [preservedVariantTag]: true, value, encoded };
  return Object.freeze(preserved);
}

export function isPreservedVariantValue(value: unknown): value is PreservedVariantValue {
  return typeof value === 'object' && value !== null && Object.hasOwn(value, preservedVariantTag);
}

export function preservedVariantBytes(value: unknown): EncodedParquetVariant | undefined {
  return isPreservedVariantValue(value) ? value.encoded : undefined;
}

// Callback edits must stay separate from projected rows, rewrites and change-feed images.
export function copyCallbackRow<T extends object>(row: Readonly<T>): T {
  const copy = { ...row };
  for (const key in copy) {
    if (!Object.hasOwn(copy, key)) {continue;}
    const value = copy[key];
    if (typeof value === 'object' && value !== null) {
      Object.defineProperty(copy, key, { value: cloneVariantValue(value) });
    }
  }
  return copy;
}

function cloneVariantValue(value: unknown, seen = new Map<object, unknown>()): unknown {
  if (value instanceof Date) {return new Date(value.getTime());}
  if (value instanceof Uint8Array) {return new Uint8Array(value);}
  if (typeof value !== 'object' || value === null || isVariantScalarValue(value)) {return value;}
  if (isPreservedVariantValue(value)) {return cloneVariantValue(value.value, seen);}
  if (seen.has(value)) {return seen.get(value);}
  if (Array.isArray(value)) {
    const clone: unknown[] = new Array(value.length);
    seen.set(value, clone);
    cloneVariantProperties(value, clone, seen);
    return clone;
  }
  if (isUnknownMap(value)) {
    const clone = new Map<unknown, unknown>();
    seen.set(value, clone);
    for (const [key, item] of value) {clone.set(cloneVariantValue(key, seen), cloneVariantValue(item, seen));}
    return clone;
  }
  if (!isPlainRecord(value)) {return value;}
  const clone: Record<string, unknown> = {};
  seen.set(value, clone);
  cloneVariantProperties(value, clone, seen);
  return clone;
}

function cloneVariantProperties(source: object, target: object, seen: Map<object, unknown>): void {
  for (const key of Object.keys(source)) {
    const descriptor = Object.getOwnPropertyDescriptor(source, key);
    if (!descriptor || !('value' in descriptor)) {continue;}
    Object.defineProperty(target, key, {
      value: cloneVariantValue(descriptor.value, seen), enumerable: Boolean(descriptor.enumerable),
      writable: true, configurable: true,
    });
  }
}

export function unwrapPreservedVariantValue(value: unknown, detach = false): unknown {
  if (isPreservedVariantValue(value)) {return detach ? cloneVariantValue(value.value) : value.value;}
  if (isUnknownArray(value)) {
    let changed = false;
    const items: unknown[] = [];
    for (const item of value) {
      const unwrapped = unwrapPreservedVariantValue(item, detach);
      if (unwrapped !== item) {changed = true;}
      items.push(unwrapped);
    }
    return changed ? items : value;
  }
  if (isUnknownMap(value)) {
    let changed = false;
    const entries: [unknown, unknown][] = [];
    for (const [key, item] of value) {
      const unwrappedKey = unwrapPreservedVariantValue(key, detach);
      const unwrappedItem = unwrapPreservedVariantValue(item, detach);
      if (unwrappedKey !== key || unwrappedItem !== item) {changed = true;}
      entries.push([unwrappedKey, unwrappedItem]);
    }
    return changed ? new Map(entries) : value;
  }
  if (typeof value !== 'object' || value === null || value instanceof Date || value instanceof Uint8Array
    || isVariantScalarValue(value)) {return value;}
  if (!isPlainRecord(value)) {return value;}
  let changed = false;
  const entries: [string, unknown][] = [];
  for (const [key, item] of Object.entries(value)) {
    const unwrapped = unwrapPreservedVariantValue(item, detach);
    if (unwrapped !== item) {changed = true;}
    entries.push([key, unwrapped]);
  }
  return changed ? Object.fromEntries(entries) : value;
}

function isUnknownArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

function isUnknownMap(value: unknown): value is ReadonlyMap<unknown, unknown> {
  return value instanceof Map;
}
