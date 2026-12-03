import { json, parseJson, physicalName } from './protocol.js';
import type { AddFile, ColumnMappingMode } from './protocol.js';
import { dateToEpochDays, decimalType, decimalUnscaled, isRecord, maxLong, normalizeValue, own } from './schema.js';
import type { DeltaField, DeltaType } from './schema.js';
import { compareUtf8 } from './byte-order.js';

export interface ColumnStatistics {
  readonly minimum?: string | number | bigint | boolean;
  readonly maximum?: string | number | bigint | boolean;
  readonly mayHaveNull: boolean;
  readonly mayHaveValue: boolean;
}

const parsed = new WeakMap<AddFile, unknown>();

function statistics(file: AddFile): unknown {
  if (parsed.has(file)) {return parsed.get(file);}
  let stats: unknown = file.stats_parsed ?? undefined;
  if (typeof file.stats === 'string') {
    try {
      const decoded = parseJson(file.stats);
      if (isRecord(decoded)) {stats = { ...file.stats_parsed, ...decoded };}
    } catch {
      // Missing or unusable optional statistics cannot rule out a file.
    }
  }
  parsed.set(file, stats);
  return stats;
}

function recordCount(value: unknown): bigint | undefined {
  if (typeof value === 'bigint' && value >= 0n) {return value;}
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {return BigInt(value);}
}

export function fileRecordCount(file: AddFile): bigint | undefined {
  return recordCount(own(statistics(file), 'numRecords'));
}

function integerBound(value: unknown, type: string): number | bigint | undefined {
  if (typeof value !== 'number' && typeof value !== 'bigint') {return;}
  try {
    const normalized = normalizeValue(value, type, false);
    return typeof normalized === 'number' || typeof normalized === 'bigint' ? normalized : undefined;
  } catch {
    return undefined;
  }
}

function typedBound(value: unknown, type: DeltaType): string | number | bigint | boolean | undefined {
  if (typeof type !== 'string') {return;}
  if (type === 'string') {return typeof value === 'string' ? value : undefined;}
  if (type === 'boolean') {return typeof value === 'boolean' ? value : undefined;}
  if (type === 'date') {
    if (typeof value !== 'string') {return;}
    try {return dateToEpochDays(value);} catch {return;}
  }
  const decimal = decimalType(type);
  if (decimal) {
    if (typeof value !== 'string') {return;}
    try {return decimalUnscaled(value, decimal.precision, decimal.scale);} catch {return;}
  }
  if (type === 'timestamp' || type === 'timestamp_ntz') {
    try {
      const normalized = normalizeValue(value, type, false);
      return typeof normalized === 'bigint' ? normalized : undefined;
    } catch {return;}
  }
  if (type === 'long' || type === 'integer' || type === 'short' || type === 'byte') {
    return integerBound(value, type);
  }
}

export function columnStatistics(file: AddFile, field: DeltaField, mode: ColumnMappingMode): ColumnStatistics | undefined {
  const stats = statistics(file);
  if (!stats) {return;}
  const name = physicalName(field, mode);
  const count = recordCount(own(stats, 'numRecords'));
  const nulls = recordCount(own(own(stats, 'nullCount'), name));
  const mayHaveNull = nulls !== 0n;
  // For wide bounds the two extremes are still valid even after deletion vectors.
  const mayHaveValue = nulls === undefined || count === undefined || count === 0n || nulls !== count;
  let minimum: string | number | bigint | boolean | undefined;
  let maximum: string | number | bigint | boolean | undefined;
  const { type } = field;
  minimum = typedBound(own(own(stats, 'minValues'), name), type);
  maximum = typedBound(own(own(stats, 'maxValues'), name), type);
  if ((type === 'timestamp' || type === 'timestamp_ntz') && typeof maximum === 'bigint') {
    maximum = maximum > maxLong - 999n ? maxLong : maximum + 999n;
  }
  if (minimum !== undefined && maximum !== undefined && compareBound(minimum, maximum) > 0) {minimum = maximum = undefined;}
  return {
    ...(minimum === undefined ? {} : { minimum }),
    ...(maximum === undefined ? {} : { maximum }),
    mayHaveNull, mayHaveValue,
  };
}

function compareBound(left: string | number | bigint | boolean, right: string | number | bigint | boolean): number {
  if (typeof left !== typeof right) {return 1;}
  if (typeof left === 'string' && typeof right === 'string') {return compareUtf8(left, right);}
  if (typeof left === 'boolean' && typeof right === 'boolean') {return Number(left) - Number(right);}
  if ((typeof left === 'number' || typeof left === 'bigint') && (typeof right === 'number' || typeof right === 'bigint')) {
    if (left < right) {return -1;}
    if (left > right) {return 1;}
    return 0;
  }
  return 0;
}

export function statsForDeletionVector(file: AddFile, physicalCount: bigint, maskChanged = false): string {
  if (typeof file.stats === 'string') {
    if (!maskChanged && fileRecordCount(file) === physicalCount) {return file.stats;}
    try {
      const { rawJSON } = JSON;
      const prior: unknown = JSON.parse(file.stats, (_key, value: unknown, context?: { source?: string }) =>
        typeof value === 'number' && context?.source !== undefined ? rawJSON(context.source) : value);
      if (prior !== null && typeof prior === 'object' && !Array.isArray(prior)) {
        return json({ ...prior, numRecords: physicalCount, tightBounds: false });
      }
    } catch {
      // The physical count is sufficient when optional statistics cannot be recovered.
    }
  }
  return json({ numRecords: physicalCount, tightBounds: false });
}
