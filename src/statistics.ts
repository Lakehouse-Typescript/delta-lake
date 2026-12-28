import { decimalStatsText, jsonStats, rawJsonStatistics, StatsNumber } from './statistics-format.js';
import { json, physicalName } from './protocol.js';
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
    const decoded = jsonStats(file.stats, 'scan');
    if (isRecord(decoded)) {stats = file.stats_parsed ? { ...file.stats_parsed, ...decoded } : decoded;}
  }
  parsed.set(file, stats);
  return stats;
}

function jsonInteger(value: unknown): unknown {
  if (!(value instanceof StatsNumber)) {return value;}
  if (/^-?\d+$/.test(value.source)) {
    return Number.isSafeInteger(value.value) ? value.value : BigInt(value.source);
  }
  const exact = decimalStatsText(value.source, 0);
  if (exact === undefined) {return;}
  const number = Number(exact);
  return Number.isSafeInteger(number) ? number : BigInt(exact);
}

function recordCount(value: unknown): bigint | undefined {
  value = jsonInteger(value);
  if (typeof value === 'bigint' && value >= 0n) {return value;}
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {return BigInt(value);}
}

export function fileRecordCount(file: AddFile): bigint | undefined {
  return recordCount(own(statistics(file), 'numRecords'));
}

function integerBound(value: unknown, type: string): number | bigint | undefined {
  value = jsonInteger(value);
  if (typeof value !== 'number' && typeof value !== 'bigint') {return;}
  try {
    const normalized = normalizeValue(value, type, false);
    return typeof normalized === 'number' || typeof normalized === 'bigint' ? normalized : undefined;
  } catch {
    return undefined;
  }
}

function floatingBound(value: unknown, type: 'float' | 'double'): number | undefined {
  if (value instanceof StatsNumber) {value = Number(value.source);}
  if (typeof value !== 'number' || !Number.isFinite(value)) {return;}
  const normalized = type === 'float' ? Math.fround(value) : value;
  return Number.isFinite(normalized) ? normalized : undefined;
}

function dateBound(value: unknown): number | undefined {
  if (typeof value !== 'string') {return;}
  try {return dateToEpochDays(value);} catch {return;}
}

function decimalBound(value: unknown, type: string): bigint | undefined {
  const decimal = decimalType(type);
  if (!decimal) {return;}
  if (value instanceof StatsNumber) {value = decimalStatsText(value.source, decimal.scale);}
  else if (typeof value === 'bigint' || typeof value === 'number' && Number.isSafeInteger(value)) {
    value = String(value);
  }
  try {return decimalUnscaled(value, decimal.precision, decimal.scale);} catch {return;}
}

function timestampBound(value: unknown, type: 'timestamp' | 'timestamp_ntz'): bigint | undefined {
  try {
    const normalized = normalizeValue(jsonInteger(value), type, false);
    return typeof normalized === 'bigint' ? normalized : undefined;
  } catch {return;}
}

function typedBound(value: unknown, type: DeltaType): string | number | bigint | boolean | undefined {
  if (typeof type !== 'string') {return;}
  switch (type) {
    case 'string': return typeof value === 'string' ? value : undefined;
    case 'boolean': return typeof value === 'boolean' ? value : undefined;
    case 'float':
    case 'double': return floatingBound(value, type);
    case 'date': return dateBound(value);
    case 'timestamp':
    case 'timestamp_ntz': return timestampBound(value, type);
    case 'long':
    case 'integer':
    case 'short':
    case 'byte': return integerBound(value, type);
    default: return decimalBound(value, type);
  }
}

function hasFloatBounds(field: DeltaField): boolean {
  if (field.type !== 'double') {return false;}
  const changes = field.metadata?.['delta.typeChanges'];
  return Array.isArray(changes)
    && changes.some((change: unknown) => isRecord(change) && change.fromType === 'float' && change.toType === 'double');
}

function widenedFloatBound(value: number, outward: typeof Math.min): number {
  const rounded = Math.fround(value);
  return Number.isFinite(rounded) ? outward(value, rounded) : value;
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
  if (hasFloatBounds(field)) {
    // Files may contain stats written for either physical type.
    if (typeof minimum === 'number') {minimum = widenedFloatBound(minimum, Math.min);}
  }
  if ((type === 'timestamp' || type === 'timestamp_ntz') && typeof maximum === 'bigint') {
    maximum = maximum > maxLong - 999n ? maxLong : maximum + 999n;
  }
  if (minimum !== undefined && maximum !== undefined && compareBound(minimum, maximum) > 0) {minimum = maximum = undefined;}
  // Delta statistics do not record NaN counts. SQL orders NaN above all numbers.
  if (type === 'float' || type === 'double') {maximum = Number.NaN;}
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
      const prior = rawJsonStatistics(file.stats);
      if (prior !== null && typeof prior === 'object' && !Array.isArray(prior)) {
        return json({ ...prior, numRecords: physicalCount, tightBounds: false });
      }
    } catch {
      // The physical count is sufficient when optional statistics cannot be recovered.
    }
  }
  return json({ numRecords: physicalCount, tightBounds: false });
}
