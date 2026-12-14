import { DeltaError, requireDefined } from './errors.js';
import { isPlainRecord as isRecord } from './plain-record.js';
import { isPreservedVariantValue, isVariantScalarValue } from './variant.js';
import type { PreservedVariantValue, VariantScalar } from './variant.js';
export { isRecord };
export type Row = Record<string, unknown>;

export interface DeltaField {
  readonly name: string;
  readonly type: DeltaType;
  readonly nullable: boolean;
  readonly metadata: Readonly<Record<string, unknown>>;
}

export interface DeltaSchema {
  readonly type: 'struct';
  readonly fields: readonly DeltaField[];
}

export interface DeltaArray {
  readonly type: 'array';
  readonly elementType: DeltaType;
  readonly containsNull: boolean;
}

export interface DeltaMap {
  readonly type: 'map';
  readonly keyType: DeltaType;
  readonly valueType: DeltaType;
  readonly valueContainsNull: boolean;
}

export type DeltaType = string | DeltaSchema | DeltaArray | DeltaMap;

/** A Variant value containing JSON null, distinct from a SQL NULL in the column. */
export const VARIANT_NULL = Symbol('Delta Variant null');

const minVariantLong = -(1n << 63n);
const maxVariantLong = (1n << 63n) - 1n;

function isNormalizedVariantValue(value: unknown): value is PreservedVariantValue | VariantScalar {
  return isPreservedVariantValue(value) || isVariantScalarValue(value);
}

function normalizeVariant(value: unknown, ancestors = new Set<object>()): unknown {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') {return value;}
  if (typeof value === 'number') {return value;}
  if (isNormalizedVariantValue(value)) {return value;}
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
    if (!isRecord(value) || Object.getOwnPropertySymbols(value).length) {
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

function isSchemaRecord(value: unknown): value is Row {
  return isRecord(value) || (typeof value === 'object' && value !== null
    && Object.hasOwn(value, 'type') && Object.hasOwn(value, 'fields'));
}

export function own(record: unknown, key: string): unknown {
  return isRowRecord(record) && Object.hasOwn(record, key) ? record[key] : undefined;
}

function isRowRecord(value: unknown): value is Row {
  return typeof value === 'object'
    && value !== null
    && !Array.isArray(value)
    && !(value instanceof Date)
    && !(value instanceof Map)
    && !(value instanceof Set)
    && !(value instanceof RegExp)
    && !(value instanceof ArrayBuffer)
    && !ArrayBuffer.isView(value);
}

export function decimalType(type: string): { precision: number; scale: number } | undefined {
  if (!type.startsWith('decimal(')) {return;}
  const match = /^decimal\((\d+),\s*(\d+)\)$/.exec(type);
  if (!match) {return;}
  const precision = Number(match[1]);
  const scale = Number(match[2]);
  if (precision < 1 || precision > 38 || scale > precision) {throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta type: ${type}`);}
  return { precision, scale };
}

const primitives = new Set([
  'string', 'boolean', 'byte', 'short', 'integer', 'long', 'float', 'double',
  'binary', 'date', 'timestamp', 'timestamp_ntz', 'variant', 'void',
]);

export function validateSchema(schema: unknown): asserts schema is DeltaSchema {
  if (!isSchemaRecord(schema) || schema.type !== 'struct' || !Array.isArray(schema.fields)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Delta schema must be a struct with a fields array');
  }
  const names = new Set<string>();
  for (const field of Array.from<unknown>(schema.fields)) {
    if (!isRecord(field) || typeof field.name !== 'string' || !field.name
      || typeof field.nullable !== 'boolean' || !isRecord(field.metadata)) {
      throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta schema field');
    }
    const key = field.name.toLowerCase();
    if (names.has(key)) {throw new DeltaError('INVALID_ARGUMENT', `Duplicate Delta column: ${field.name}`);}
    names.add(key);
    validateType(field.type);
  }
}

function validateType(type: unknown): void {
  if (typeof type === 'string' && (primitives.has(type) || decimalType(type))) {return;}
  if (isRecord(type)) {
    switch (type.type) {
      case 'struct': validateSchema(type); return;
      case 'array':
        if (typeof type.containsNull !== 'boolean') {break;}
        validateType(type.elementType);
        return;
      case 'map':
        if (typeof type.valueContainsNull !== 'boolean') {break;}
        if (type.keyType === 'variant') {throw new DeltaError('INVALID_ARGUMENT', 'Delta Variant values cannot be map keys');}
        validateType(type.keyType);
        validateType(type.valueType);
        return;
    }
  }
  throw new DeltaError('INVALID_ARGUMENT', `Unsupported or invalid Delta type: ${JSON.stringify(type)}`);
}

export function containsType(type: DeltaType, primitive: string): boolean {
  return someDeltaType(type, (candidate) => candidate === primitive);
}

export function someDeltaType(
  type: DeltaType, predicate: (type: DeltaType, field?: DeltaField) => boolean, field?: DeltaField,
): boolean {
  if (predicate(type, field)) {return true;}
  if (typeof type === 'string') {return false;}
  if (type.type === 'array') {return someDeltaType(type.elementType, predicate);}
  if (type.type === 'map') {
    return someDeltaType(type.keyType, predicate) || someDeltaType(type.valueType, predicate);
  }
  return type.fields.some((child) => someDeltaType(child.type, predicate, child));
}

export function visitSchemaFields(
  type: DeltaType,
  visit: (field: DeltaField, parentPath: readonly string[]) => void,
  path: readonly string[] = [],
): void {
  if (typeof type === 'string') {return;}
  if (type.type === 'array') {visitSchemaFields(type.elementType, visit, [...path, 'element']); return;}
  if (type.type === 'map') {
    visitSchemaFields(type.keyType, visit, [...path, 'key']);
    visitSchemaFields(type.valueType, visit, [...path, 'value']);
    return;
  }
  for (const field of type.fields) {
    visit(field, path);
    if (typeof field.type !== 'string') {visitSchemaFields(field.type, visit, [...path, field.name]);}
  }
}

export const minLong = -0x8000_0000_0000_0000n;
export const maxLong = 0x7fff_ffff_ffff_ffffn;

export function signedLongValue(value: unknown): bigint | undefined {
  if (!isNumberOrBigint(value) || typeof value === 'number' && !Number.isSafeInteger(value)) {return;}
  const integer = BigInt(value);
  return integer < minLong || integer > maxLong ? undefined : integer;
}
const minDateDays = -0x8000_0000;
const maxDateDays = 0x7fff_ffff;
const microsPerSecond = 1_000_000n;
const microsPerMinute = 60n * microsPerSecond;
const microsPerHour = 60n * microsPerMinute;
const microsPerDay = 24n * microsPerHour;

function wellFormedUtf16(value: string): boolean {
  for (let index = 0; index < value.length; index++) {
    const code = value.charCodeAt(index);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (next < 0xdc00 || next > 0xdfff || Number.isNaN(next)) {return false;}
      index++;
    } else if (code >= 0xdc00 && code <= 0xdfff) {return false;}
  }
  return true;
}

function daysFromCivil(year: number, month: number, day: number): number {
  const adjustedYear = year - (month <= 2 ? 1 : 0);
  const era = Math.floor(adjustedYear / 400);
  const yearOfEra = adjustedYear - era * 400;
  const dayOfYear = Math.floor((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
  const dayOfEra = yearOfEra * 365 + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100) + dayOfYear;
  return era * 146097 + dayOfEra - 719468;
}

function civilFromDays(days: number): { year: number; month: number; day: number } {
  const shifted = days + 719468;
  const era = Math.floor(shifted / 146097);
  const dayOfEra = shifted - era * 146097;
  const yearOfEra = Math.floor((dayOfEra - Math.floor(dayOfEra / 1460)
    + Math.floor(dayOfEra / 36524) - Math.floor(dayOfEra / 146096)) / 365);
  let year = yearOfEra + era * 400;
  const dayOfYear = dayOfEra - (365 * yearOfEra + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100));
  const monthPrime = Math.floor((5 * dayOfYear + 2) / 153);
  const day = dayOfYear - Math.floor((153 * monthPrime + 2) / 5) + 1;
  const month = monthPrime + (monthPrime < 10 ? 3 : -9);
  year += month <= 2 ? 1 : 0;
  return { year, month, day };
}

function formatYear(year: number): string {
  const absolute = String(Math.abs(year));
  if (year < 0) {return `-${absolute.padStart(6, '0')}`;}
  if (year > 9999) {return `+${absolute.padStart(6, '0')}`;}
  return absolute.padStart(4, '0');
}

function dateParts(value: string): { year: number; month: number; day: number } | undefined {
  const match = /^([+-]?\d{4,7})-(\d{1,2})-(\d{1,2})$/.exec(value);
  if (!match) {return;}
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  if (!Number.isSafeInteger(year) || month < 1 || month > 12) {return;}
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const daysInMonth = requireDefined([31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1]);
  if (day < 1 || day > daysInMonth) {return;}
  return { year, month, day };
}

export function dateToEpochDays(value: string): number {
  const parts = dateParts(value);
  if (!parts) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a calendar date in YYYY-MM-DD format');}
  const days = daysFromCivil(parts.year, parts.month, parts.day);
  if (days < minDateDays || days > maxDateDays) {throw new DeltaError('INVALID_ARGUMENT', 'Delta date is outside the signed 32-bit range');}
  return days;
}

export function dateFromEpochDays(days: number): string {
  if (!Number.isInteger(days) || days < minDateDays || days > maxDateDays) {
    throw new DeltaError('INVALID_ARGUMENT', 'Delta date is outside the signed 32-bit range');
  }
  const { year, month, day } = civilFromDays(days);
  return `${formatYear(year)}-${String(month).padStart(2, '0')}-${String(day).padStart(2, '0')}`;
}

export const timestampParsers = {
  timestampFromMilliseconds: (value: bigint) => long(BigInt(value) * 1000n),
  timestampFromMicroseconds: (value: bigint) => long(value),
  timestampFromNanoseconds: (value: bigint) => {
    const micros = value / 1000n;
    return long(value % 1000n < 0n ? micros - 1n : micros);
  },
  dateFromDays: dateFromEpochDays,
};

function dateString(value: unknown): string {
  const date = value instanceof Date ? requireDefined(value.toISOString().split('T')[0]) : value;
  if (typeof date !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a calendar date in YYYY-MM-DD format');}
  return dateFromEpochDays(dateToEpochDays(date));
}

function epochMicros(value: unknown, zoned: boolean): bigint {
  if (value instanceof Date && zoned) {return long(BigInt(value.getTime()) * 1000n);}
  if (typeof value === 'number') {throw new DeltaError('INVALID_ARGUMENT', 'Use a timestamp string, bigint microseconds, or a Date for zoned timestamps');}
  if (typeof value !== 'string') {return long(value);}
  const match = /^([+-]?\d{4,7})-(\d{1,2})-(\d{1,2})[T ](\d{1,2}):(\d{1,2}):(\d{1,2})(?:\.(\d+))?(Z|[+-]\d\d:\d\d)?$/.exec(value);
  if (!match || !zoned && match[8]) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta timestamp');}
  const days = dateToEpochDays(`${match[1]}-${match[2]}-${match[3]}`);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  if (hour > 23 || minute > 59 || second > 59) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta timestamp');}
  let micros = BigInt(days) * microsPerDay + BigInt(hour) * microsPerHour
    + BigInt(minute) * microsPerMinute + BigInt(second) * microsPerSecond
    + BigInt((match[7] ?? '').slice(0, 6).padEnd(6, '0'));
  const zone = match[8];
  if (zone && zone !== 'Z') {
    const zoneHour = Number(zone.slice(1, 3));
    const zoneMinute = Number(zone.slice(4, 6));
    if (zoneHour > 18 || zoneMinute > 59 || zoneHour === 18 && zoneMinute !== 0) {
      throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta timestamp');
    }
    const offset = BigInt(zoneHour * 60 + zoneMinute) * microsPerMinute;
    micros += zone[0] === '+' ? -offset : offset;
  }
  return long(micros);
}

function timestampString(micros: bigint, zoned: boolean): string {
  const days = floorDiv(micros, microsPerDay);
  const time = micros - days * microsPerDay;
  const { year, month, day } = civilFromDays(Number(days));
  const hour = time / microsPerHour;
  const minute = time % microsPerHour / microsPerMinute;
  const second = time % microsPerMinute / microsPerSecond;
  const fraction = time % microsPerSecond;
  return `${formatYear(year)}-${String(month).padStart(2, '0')}-${String(day).padStart(2, '0')}`
    + `${zoned ? 'T' : ' '}${String(hour).padStart(2, '0')}:${String(minute).padStart(2, '0')}`
    + `:${String(second).padStart(2, '0')}.${fraction.toString().padStart(6, '0')}${zoned ? 'Z' : ''}`;
}

function floorDiv(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value % divisor < 0n ? quotient - 1n : quotient;
}

export function dateFromTimestampMicros(value: bigint): string {
  return dateFromEpochDays(Number(floorDiv(value, microsPerDay)));
}

const timestampDateFormatters = new Map<string, Intl.DateTimeFormat>();

function timestampDateFormatter(timeZone: string): Intl.DateTimeFormat {
  let formatter = timestampDateFormatters.get(timeZone);
  if (!formatter) {
    formatter = new Intl.DateTimeFormat('en-US-u-ca-iso8601', {
      timeZone, year: 'numeric', month: '2-digit', day: '2-digit', era: 'short',
    });
    timestampDateFormatters.set(timeZone, formatter);
  }
  return formatter;
}

export function validateTimeZone(timeZone: string): void {
  try {timestampDateFormatter(timeZone);} catch (cause) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid SQL time zone: ${String(timeZone)}`, { cause });
  }
}

export function dateFromTimestampMicrosInTimeZone(value: bigint, timeZone: string): string {
  if (timeZone === 'UTC' || timeZone === 'Etc/UTC' || timeZone === 'GMT') {return dateFromTimestampMicros(value);}
  const milliseconds = floorDiv(value, 1000n);
  const instant = new Date(Number(milliseconds));
  if (!Number.isFinite(instant.getTime())) {throw new DeltaError('INVALID_ARGUMENT', 'Timestamp is outside the supported time-zone conversion range');}
  const parts = timestampDateFormatter(timeZone).formatToParts(instant);
  const part = (name: Intl.DateTimeFormatPartTypes) => parts.find(({ type }) => type === name)?.value;
  const displayedYear = Number(part('year'));
  const year = part('era') === 'BC' ? 1 - displayedYear : displayedYear;
  const month = part('month');
  const day = part('day');
  if (!Number.isSafeInteger(displayedYear) || !month || !day) {
    throw new DeltaError('INVALID_ARGUMENT', 'Timestamp could not be converted to a date in the requested time zone');
  }
  const date = `${formatYear(year)}-${month}-${day}`;
  return dateFromEpochDays(dateToEpochDays(date));
}

function long(value: unknown): bigint {
  if (!isNumberOrBigint(value) || typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Expected a bigint or a safe integer');
  }
  const integer = signedLongValue(value);
  if (integer === undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Delta long is outside the signed 64-bit range');}
  return integer;
}

export function decimalUnscaled(value: unknown, precision: number, scale: number): bigint {
  if (typeof value !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a decimal string');}
  const match = /^(-?)(\d+)(?:\.(\d+))?$/.exec(value);
  const fraction = match?.[3] ?? '';
  if (!match || fraction.length > scale && /[1-9]/.test(fraction.slice(scale))) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta decimal');
  }
  const result = BigInt(`${match[1]}${match[2]}${fraction.slice(0, scale).padEnd(scale, '0')}`);
  if ((result < 0n ? -result : result).toString().length > precision) {
    throw new DeltaError('INVALID_ARGUMENT', 'Delta decimal exceeds its precision');
  }
  return result;
}

export function decimalString(unscaled: bigint, scale: number): string {
  const sign = unscaled < 0n ? '-' : '';
  const digits = (unscaled < 0n ? -unscaled : unscaled).toString().padStart(scale + 1, '0');
  return scale === 0 ? `${sign}${digits}` : `${sign}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

const integerBounds: Readonly<Record<'byte' | 'short' | 'integer', readonly [number, number]>> = {
  byte: [-128, 127],
  short: [-32768, 32767],
  integer: [-2147483648, 2147483647],
};

function normalizeMapValue(value: unknown, type: Extract<DeltaType, { type: 'map' }>): Map<unknown, unknown> {
  let entries: Iterable<unknown, void, unknown> | undefined;
  if (value instanceof Map) {
    const mapped: [unknown, unknown][] = [];
    value.forEach((entry: unknown, key: unknown) => {mapped.push([key, entry]);});
    entries = mapped;
  } else if (type.keyType === 'string' && isRowRecord(value)) {entries = Object.entries(value);}
  else if (Array.isArray(value)) {entries = Array.from<unknown>(value);}
  if (!entries) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta map or an array of key-value pairs');}
  return new Map(Array.from(entries, (entry: unknown) => {
    if (!Array.isArray(entry) || entry.length !== 2) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta map entry');}
    const pair = Array.from<unknown>(entry);
    return [
      normalizeValue(pair[0], type.keyType, false),
      normalizeValue(pair[1], type.valueType, type.valueContainsNull),
    ];
  }));
}

function normalizeComplexValue(value: unknown, type: Exclude<DeltaType, string>): unknown {
  if (type.type === 'struct') {return normalizeRow(value, type);}
  if (type.type === 'array') {
    if (!Array.isArray(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta array');}
    return Array.from<unknown>(value).map((element) => normalizeValue(element, type.elementType, type.containsNull));
  }
  return normalizeMapValue(value, type);
}

function normalizeScalarValue(value: unknown, type: string): unknown {
  const decimal = decimalType(type);
  if (decimal) {return decimalString(decimalUnscaled(value, decimal.precision, decimal.scale), decimal.scale);}
  if (type === 'variant') {return normalizeVariant(value);}
  switch (type) {
    case 'long': return long(value);
    case 'byte': case 'short': case 'integer': {
      const [min, max] = integerBounds[type];
      if (typeof value === 'number' && Number.isInteger(value) && value >= min && value <= max) {return value;}
      break;
    }
    case 'float': return typeof value === 'number' ? Math.fround(value) : badValue(type);
    case 'double': if (typeof value === 'number') {return value;} break;
    case 'string': if (typeof value === 'string') {return value;} break;
    case 'boolean': if (typeof value === 'boolean') {return value;} break;
    case 'binary': if (value instanceof Uint8Array) {return value;} break;
    case 'date': return dateString(value);
    case 'timestamp': case 'timestamp_ntz': return epochMicros(value, type === 'timestamp');
  }
  return badValue(type);
}

export function normalizeValue(value: unknown, type: DeltaType, nullable: boolean): unknown {
  if (type === 'variant' && value === VARIANT_NULL) {return VARIANT_NULL;}
  if (value === undefined || value === null) {
    if (!nullable) {throw new DeltaError('INVALID_ARGUMENT', 'A non-nullable Delta field is missing or null');}
    return null;
  }
  return typeof type === 'string' ? normalizeScalarValue(value, type) : normalizeComplexValue(value, type);
}

function badValue(type: string): never {
  throw new DeltaError('INVALID_ARGUMENT', `Invalid value for Delta type ${type}`);
}

export function normalizeRow(value: unknown, schema: DeltaSchema): Row {
  return rowNormalizer(schema)(value);
}

export function requireRow(value: unknown): Row {
  if (!isRowRecord(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta row object');}
  return value;
}

export function checkRow(value: unknown, names: ReadonlySet<string>): asserts value is Row {
  for (const key of Object.keys(requireRow(value))) {if (!names.has(key)) {throw new DeltaError('INVALID_ARGUMENT', `Unknown Delta column: ${key}`);}}
}

export function isNumberOrBigint(value: unknown): value is number | bigint {
  return typeof value === 'number' || typeof value === 'bigint';
}

export function normalizeField(row: Row, { name, type, nullable }: DeltaField, keepSafeInteger = false): unknown {
  try {
    const value = Object.hasOwn(row, name) ? row[name] : undefined;
    if (keepSafeInteger && type === 'long' && typeof value === 'number' && Number.isSafeInteger(value)) {return value;}
    return normalizeValue(value, type, nullable);
  } catch (error) {
    throw new DeltaError('INVALID_ARGUMENT', `Column ${name}: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
  }
}

export function rowNormalizer(schema: DeltaSchema): (value: unknown) => Row {
  const names = new Set(schema.fields.map((field) => field.name));
  return (value) => {
    checkRow(value, names);
    const result: Row = {};
    for (const field of schema.fields) {setRowValue(result, field.name, normalizeField(value, field));}
    return result;
  };
}

export function setRowValue(row: Row, name: string, value: unknown): void {
  if (name === '__proto__') {Object.defineProperty(row, name, { value, enumerable: true, writable: true, configurable: true });}
  else {row[name] = value;}
}

export function parsePartition(value: string | null, field: DeltaField): unknown {
  if (value === '' || value === null) {return null;}
  const type = field.type;
  if (typeof type !== 'string') {return badValue('partition');}
  if (type === 'binary') {
    if (!wellFormedUtf16(value)) {return badValue(type);}
    return new TextEncoder().encode(value);
  }
  switch (type) {
    case 'byte': case 'short': case 'integer': case 'long':
      if (!/^[+-]?\d+$/.test(value)) {return badValue(type);}
      return normalizeValue(type === 'long' ? BigInt(value) : Number(value), type, false);
    case 'float': case 'double':
      if (!/^(?:NaN|[+-]?Infinity|[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?)$/i.test(value)) {return badValue(type);}
      return normalizeValue(Number(value), type, false);
    case 'boolean':
      if (value === 'true') {return true;}
      if (value === 'false') {return false;}
      return badValue(type);
    default: return normalizeValue(value, type, false);
  }
}

export function serializePartition(value: unknown, field: DeltaField): string | null {
  if (value === null) {return null;}
  if ((field.type === 'float' || field.type === 'double') && typeof value === 'number' && Object.is(value, -0)) {return '-0.0';}
  if (field.type === 'timestamp' || field.type === 'timestamp_ntz') {
    if (typeof value !== 'bigint') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a bigint for a Delta timestamp partition');}
    return timestampString(value, field.type === 'timestamp');
  }
  if (field.type === 'binary') {
    if (!(value instanceof Uint8Array)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected bytes for a Delta binary partition');}
    if (value.byteLength === 0) {return null;}
    try {return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(value);}
    catch (error) {throw new DeltaError('INVALID_ARGUMENT', 'A Delta binary partition must contain valid UTF-8', { cause: error });}
  }
  if (field.type === 'variant') {throw new DeltaError('INVALID_ARGUMENT', 'Delta Variant columns cannot be partition columns');}
  if (field.type === 'string' && value === '') {throw new DeltaError('INVALID_ARGUMENT', 'Delta cannot distinguish an empty partition value from null');}
  return String(value);
}
