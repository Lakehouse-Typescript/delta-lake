import { DeltaError, requireDefined } from './errors.js';
const second = 1_000;
const minute = 60 * second;
export const hourMillis = 60 * minute;
export const dayMillis = 24 * hourMillis;

export function retentionMillis(value: string): number {
  const text = value.trim().replace(/^interval\s+/i, '');
  const parts = [...text.matchAll(/\s*(\d+)\s+(microseconds?|milliseconds?|seconds?|minutes?|hours?|days?|weeks?)\b/gi)];
  const unitMicros: Readonly<Record<string, bigint>> = {
    microsecond: 1n, millisecond: 1_000n, second: 1_000_000n, minute: 60_000_000n,
    hour: 3_600_000_000n, day: 86_400_000_000n, week: 604_800_000_000n,
  };
  let totalMicros = 0n;
  let end = 0;
  for (const part of parts) {
    if (part.index !== end) {throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta retention interval: ${value}`);}
    if (requireDefined(part[1]).length > 19) {throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta retention interval: ${value}`);}
    const unit = requireDefined(unitMicros[requireDefined(part[2]).toLowerCase().replace(/s$/, '')]);
    totalMicros += BigInt(requireDefined(part[1])) * unit;
    end = part.index + part[0].length;
  }
  const result = Number((totalMicros + 999n) / 1_000n);
  if (!parts.length || text.slice(end).trim() || !Number.isSafeInteger(result)) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta retention interval: ${value}`);
  }
  return result;
}
