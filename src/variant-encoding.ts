import { variantEncode, variantScalar } from 'parquet-typescript/internal';
import { DeltaError } from './errors.js';
import { isRecord, VARIANT_NULL } from './schema.js';
import { preservedVariantBytes } from './variant.js';

type VariantInput = Parameters<typeof variantEncode.encodeVariant>[0];

function variantInput(
  value: unknown,
  active = new Set<object>(),
): VariantInput {
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) {
      throw new DeltaError('INVALID_ARGUMENT', 'Invalid date in Delta Variant value');
    }
    return variantScalar.variantScalar({ type: 'timestamptz', value: BigInt(value.getTime()) * 1_000n });
  }
  if (
    value === null || typeof value === 'boolean' ||
    typeof value === 'number' || typeof value === 'bigint' ||
    typeof value === 'string' || value instanceof Uint8Array ||
    variantScalar.isVariantScalar(value)
  ) {
    return value;
  }
  if (typeof value !== 'object' || value === null || active.has(value)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta Variant value');
  }
  if (Array.isArray(value)) {
    active.add(value);
    try {
      const items: readonly unknown[] = value;
      return items.map((item: unknown) => variantInput(item, active));
    } finally {
      active.delete(value);
    }
  }
  if (!isRecord(value)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta Variant value');
  }
  active.add(value);
  try {
    const entries: [string, VariantInput][] = [];
    for (const key of Object.keys(value)) {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (!descriptor || !('value' in descriptor)) {
        throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta Variant value');
      }
      entries.push([key, variantInput(descriptor.value, active)]);
    }
    return Object.fromEntries(entries);
  } finally {
    active.delete(value);
  }
}

export function encodeVariantValue(value: unknown): ReturnType<typeof variantEncode.encodeVariant> {
  const input = value === VARIANT_NULL ? null : value;
  return preservedVariantBytes(input) ?? variantEncode.encodeVariant(variantInput(input));
}
