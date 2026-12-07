import { timestampStatsText } from './statistics-format.js';
import { DeltaError, requireDefined } from './errors.js';
import { compareUtf8 } from './byte-order.js';
import { json, parseJson, physicalName } from './protocol.js';
import type { AddFile, ColumnMappingMode, DomainMetadata } from './protocol.js';
import {
  dateToEpochDays, decimalString, decimalType, decimalUnscaled, isNumberOrBigint, isRecord, own, setRowValue,
} from './schema.js';
import type { DeltaField, DeltaSchema, DeltaType, Row } from './schema.js';
import type { ColumnPath } from './schema-evolution.js';

export const clusteringDomain = 'delta.clustering';
export const clusteringProvider = 'delta-lake-ts-sort-v1';

export interface ClusteringColumn {
  readonly path: readonly string[];
  readonly physicalPath: readonly string[];
  readonly field: DeltaField;
}

export interface ClusteringStatistics {
  readonly nullCount: Readonly<Record<string, unknown>>;
  readonly minValues: Readonly<Record<string, unknown>>;
  readonly maxValues: Readonly<Record<string, unknown>>;
}

function isUnknownArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

function isStringPath(value: unknown): value is string[] {
  return Array.isArray(value) && value.length > 0
    && Array.from<unknown>(value).every((name) => typeof name === 'string' && name.length > 0);
}

function pathSegments(path: unknown): string[] {
  let segments: unknown[];
  if (typeof path === 'string') {segments = [path];}
  else if (isUnknownArray(path)) {segments = Array.from(path);}
  else {segments = [];}
  if (segments.length === 0 || segments.some((name) => typeof name !== 'string' || name.length === 0)) {
    throw new DeltaError('INVALID_ARGUMENT', 'A Delta clustering path must contain one or more names');
  }
  return segments.map((name) => String(name));
}

function comparable(type: DeltaType): type is string {
  if (typeof type !== 'string') {return false;}
  return type === 'byte' || type === 'short' || type === 'integer' || type === 'long'
    || type === 'float' || type === 'double' || type === 'string' || type === 'boolean'
    || type === 'date' || type === 'timestamp' || type === 'timestamp_ntz' || decimalType(type) !== undefined;
}

function resolveLogicalPath(schema: DeltaSchema, path: readonly string[], mode: ColumnMappingMode): ClusteringColumn {
  let type: DeltaType = schema;
  const physicalPath: string[] = [];
  let selected: DeltaField | undefined;
  for (const segment of path) {
    if (typeof type === 'string' || type.type !== 'struct') {
      throw new DeltaError('INVALID_ARGUMENT', `Delta clustering path is not a struct field: ${path.join('.')}`);
    }
    selected = type.fields.find((field) => field.name === segment);
    if (!selected) {throw new DeltaError('INVALID_METADATA', `Unknown Delta clustering column: ${path.join('.')}`);}
    physicalPath.push(physicalName(selected, mode));
    type = selected.type;
  }
  if (!selected || !comparable(selected.type)) {
    throw new DeltaError('INVALID_ARGUMENT', `Delta clustering column must have a comparable scalar type: ${path.join('.')}`);
  }
  return { path: [...path], physicalPath, field: selected };
}

function resolvePhysicalPath(schema: DeltaSchema, path: readonly string[], mode: ColumnMappingMode): ClusteringColumn {
  let type: DeltaType = schema;
  const logicalPath: string[] = [];
  let selected: DeltaField | undefined;
  for (const segment of path) {
    if (typeof type === 'string' || type.type !== 'struct') {
      throw new DeltaError('INVALID_METADATA', `Invalid Delta clustering metadata path: ${path.join('.')}`);
    }
    selected = type.fields.find((field) => physicalName(field, mode) === segment);
    if (!selected) {throw new DeltaError('INVALID_METADATA', `Invalid Delta clustering metadata path: ${path.join('.')}`);}
    logicalPath.push(selected.name);
    type = selected.type;
  }
  if (!selected || !comparable(selected.type)) {
    throw new DeltaError('INVALID_METADATA', `Invalid Delta clustering metadata path: ${path.join('.')}`);
  }
  return { path: logicalPath, physicalPath: [...path], field: selected };
}

function validateUnique(columns: readonly ClusteringColumn[]): void {
  if (columns.length > 4) {throw new DeltaError('UNSUPPORTED_FEATURE', 'Delta tables support up to four clustering columns');}
  const names = new Set<string>();
  for (const column of columns) {
    const key = column.path.map((name) => name.toLowerCase()).join('\0');
    if (names.has(key)) {throw new DeltaError('INVALID_METADATA', `Duplicate Delta clustering column: ${column.path.join('.')}`);}
    names.add(key);
  }
}

export function resolveClusteringColumns(
  schema: DeltaSchema, paths: readonly ColumnPath[], mode: ColumnMappingMode,
): ClusteringColumn[] {
  if (!isUnknownArray(paths) || paths.length === 0) {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta clustering columns');}
  const columns = Array.from<unknown>(paths).map((path) => resolveLogicalPath(schema, pathSegments(path), mode));
  validateUnique(columns);
  return columns;
}

export function resolveStatisticsColumns(
  fields: readonly DeltaField[], paths: readonly ColumnPath[], mode: ColumnMappingMode,
): ClusteringColumn[] {
  const columns = new Map<string, ClusteringColumn>();
  const addLeaves = (field: DeltaField, path: readonly string[], physicalPath: readonly string[]) => {
    if (typeof field.type !== 'string' && field.type.type === 'struct') {
      for (const child of field.type.fields) {
        addLeaves(child, [...path, child.name], [...physicalPath, physicalName(child, mode)]);
      }
    } else if (typeof field.type === 'string' && field.type !== 'void') {
      const key = physicalPath.join('\0');
      columns.set(key, { path: [...path], physicalPath: [...physicalPath], field });
    }
  };
  for (const selector of paths) {
    const path = pathSegments(selector);
    let candidates = fields;
    const logicalPath: string[] = [];
    const physicalPath: string[] = [];
    let selected: DeltaField | undefined;
    for (const segment of path) {
      selected = candidates.find((field) => field.name.toLowerCase() === segment.toLowerCase());
      if (!selected) {break;}
      logicalPath.push(selected.name);
      physicalPath.push(physicalName(selected, mode));
      if (typeof selected.type !== 'string' && selected.type.type === 'struct') {
        candidates = selected.type.fields;
      } else if (logicalPath.length < path.length) {
        selected = undefined;
        break;
      }
    }
    if (!selected || logicalPath.length !== path.length) {continue;}
    addLeaves(selected, logicalPath, physicalPath);
  }
  return [...columns.values()];
}

export function parseClusteringColumns(
  domain: DomainMetadata | undefined, schema: DeltaSchema, mode: ColumnMappingMode,
): ClusteringColumn[] {
  if (!domain || domain.domain !== clusteringDomain || domain.removed) {
    throw new DeltaError('INVALID_METADATA', 'Clustered Delta table is missing its clustering metadata');
  }
  let decoded: unknown;
  try {
    decoded = parseJson(domain.configuration);
  } catch (error) {
    throw new DeltaError('INVALID_METADATA', 'Invalid Delta clustering metadata', { cause: error });
  }
  if (!isRecord(decoded) || !Array.isArray(decoded.clusteringColumns)) {
    throw new DeltaError('INVALID_METADATA', 'Invalid Delta clustering metadata');
  }
  const paths = Array.from<unknown>(decoded.clusteringColumns).map((path) => {
    if (!isStringPath(path)) {throw new DeltaError('INVALID_METADATA', 'Invalid Delta clustering metadata');}
    return path;
  });
  const columns = paths.map((path) => resolvePhysicalPath(schema, path, mode));
  validateUnique(columns);
  return columns;
}

export function clusteringDomainMetadata(columns: readonly ClusteringColumn[]): DomainMetadata {
  return {
    domain: clusteringDomain,
    configuration: json({ clusteringColumns: columns.map(({ physicalPath }) => physicalPath) }),
    removed: false,
  };
}

function valueAtPath(row: Row, path: readonly string[]): unknown {
  let value: unknown = row;
  for (const segment of path) {
    if (!isRecord(value)) {return null;}
    value = own(value, segment);
  }
  return value == null ? null : value;
}

function compareStrings(left: string, right: string): number {
  return compareUtf8(left, right);
}

function compareValues(left: unknown, right: unknown, field: DeltaField): number {
  if (typeof field.type !== 'string') {throw new DeltaError('INVALID_METADATA', 'Expected a scalar Delta clustering column');}
  const type = field.type;
  if (type === 'string') {return compareStrings(String(left), String(right));}
  if (type === 'date') {
    const a = dateToEpochDays(String(left));
    const b = dateToEpochDays(String(right));
    if (a === b) {return 0;}
    return a < b ? -1 : 1;
  }
  if (type === 'boolean') {
    if (left === right) {return 0;}
    return left === false ? -1 : 1;
  }
  if (type === 'timestamp' || type === 'timestamp_ntz' || type === 'long') {
    const a = BigInt(integerValue(left));
    const b = BigInt(integerValue(right));
    if (a === b) {return 0;}
    return a < b ? -1 : 1;
  }
  const decimal = decimalType(type);
  if (decimal) {
    const a = decimalUnscaled(left, decimal.precision, decimal.scale);
    const b = decimalUnscaled(right, decimal.precision, decimal.scale);
    if (a === b) {return 0;}
    return a < b ? -1 : 1;
  }
  const a = Number(left);
  const b = Number(right);
  if (Number.isNaN(a)) {return Number.isNaN(b) ? 0 : 1;}
  if (Number.isNaN(b)) {return -1;}
  if (a === b) {return 0;}
  return a < b ? -1 : 1;
}

function integerValue(value: unknown): number | bigint {
  if (!isNumberOrBigint(value)) {
    throw new DeltaError('INVALID_METADATA', 'Expected a numeric Delta clustering value');
  }
  return value;
}

export function compareRowsByClusteringColumns(
  left: Row, right: Row, columns: readonly ClusteringColumn[],
): number {
  for (const column of columns) {
    const a = valueAtPath(left, column.path);
    const b = valueAtPath(right, column.path);
    if (a == null || b == null) {
      if (a !== b) {return a == null ? -1 : 1;}
      continue;
    }
    const order = compareValues(a, b, column.field);
    if (order) {return order;}
  }
  return 0;
}

function nestedValue(value: unknown, path: readonly string[]): unknown {
  let current = value;
  for (const segment of path) {
    if (!isRecord(current) || !Object.hasOwn(current, segment)) {return undefined;}
    current = own(current, segment);
  }
  return current;
}

function setNestedValue(target: Row, path: readonly string[], value: unknown): void {
  let current = target;
  for (const segment of path.slice(0, -1)) {
    let next = own(current, segment);
    if (!isRecord(next)) {
      next = {};
      setRowValue(current, segment, next);
    }
    if (!isRecord(next)) {throw new DeltaError('INTERNAL_ERROR', 'Expected a row while writing Delta clustering metadata');}
    current = next;
  }
  setRowValue(current, requireDefined(path.at(-1)), value);
}

function deleteNestedValue(target: Record<string, unknown>, path: readonly string[]): void {
  const parents: { value: Record<string, unknown>; key: string }[] = [];
  let current: unknown = target;
  for (const segment of path.slice(0, -1)) {
    if (!isRecord(current) || !Object.hasOwn(current, segment)) {return;}
    parents.push({ value: current, key: segment });
    current = own(current, segment);
  }
  if (!isRecord(current)) {return;}
  delete current[requireDefined(path.at(-1))];
  for (const { value, key } of parents.reverse()) {
    const child = own(value, key);
    if (isRecord(child) && Object.keys(child).length === 0) {delete value[key];}
    else {break;}
  }
}

function statBound(value: unknown, field: DeltaField): unknown {
  if (field.type === 'timestamp' || field.type === 'timestamp_ntz') {return timestampStatsText(value, field.type);}
  const decimal = typeof field.type === 'string' ? decimalType(field.type) : undefined;
  if (decimal) {return JSON.rawJSON(decimalString(decimalUnscaled(value, decimal.precision, decimal.scale), decimal.scale));}
  return value;
}

interface ColumnAccumulator {
  nullCount: number;
  minimum?: unknown;
  maximum?: unknown;
  hasInvalidBound: boolean;
}

export class ClusteringStatisticsCollector {
  readonly #columns: readonly ClusteringColumn[];
  readonly #values: ColumnAccumulator[];

  constructor(columns: readonly ClusteringColumn[]) {
    this.#columns = columns;
    this.#values = columns.map(() => ({ nullCount: 0, hasInvalidBound: false }));
  }

  addRow(row: Row): void {
    this.addValues(this.#columns.map((column) => valueAtPath(row, column.path)));
  }

  addValues(values: readonly unknown[]): void {
    if (values.length !== this.#columns.length) {throw new DeltaError('INVALID_METADATA', 'Delta clustering statistics do not match their columns');}
    for (const [index, column] of this.#columns.entries()) {
      const value = values[index];
      const stats = requireDefined(this.#values[index]);
      if (value == null) {
        stats.nullCount++;
        continue;
      }
      if (!comparable(column.field.type)) {
        stats.hasInvalidBound = true;
        continue;
      }
      if ((column.field.type === 'float' || column.field.type === 'double') && !Number.isFinite(Number(value))) {
        stats.hasInvalidBound = true;
        continue;
      }
      if (stats.minimum === undefined || compareValues(value, stats.minimum, column.field) < 0) {stats.minimum = value;}
      if (stats.maximum === undefined || compareValues(value, stats.maximum, column.field) > 0) {stats.maximum = value;}
    }
  }

  finish(): ClusteringStatistics {
    const nullCount: Record<string, unknown> = {};
    const minValues: Record<string, unknown> = {};
    const maxValues: Record<string, unknown> = {};
    for (const [index, column] of this.#columns.entries()) {
      const stats = requireDefined(this.#values[index]);
      setNestedValue(nullCount, column.physicalPath, stats.nullCount);
      if (stats.minimum !== undefined && stats.maximum !== undefined && !stats.hasInvalidBound) {
        setNestedValue(minValues, column.physicalPath, statBound(stats.minimum, column.field));
        setNestedValue(maxValues, column.physicalPath, statBound(stats.maximum, column.field));
      }
    }
    return { nullCount, minValues, maxValues };
  }
}

function copyStatistics(value: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(value).map(([key, child]) => [
    key, isRecord(child) && !JSON.isRawJSON(child) ? copyStatistics(child) : child,
  ]));
}

export function mergeClusteringStatistics(
  baseValue: unknown, numRecords: number | bigint, columns: readonly ClusteringColumn[], additions: ClusteringStatistics,
): Record<string, unknown> {
  const base = isRecord(baseValue) ? { ...baseValue } : {};
  const nullCount = isRecord(base.nullCount) ? copyStatistics(base.nullCount) : {};
  const minValues = isRecord(base.minValues) ? copyStatistics(base.minValues) : {};
  const maxValues = isRecord(base.maxValues) ? copyStatistics(base.maxValues) : {};
  for (const column of columns) {
    const path = column.physicalPath;
    const nulls = nestedValue(additions.nullCount, path);
    setNestedValue(nullCount, path, nulls ?? 0);
    const minimum = nestedValue(additions.minValues, path);
    const maximum = nestedValue(additions.maxValues, path);
    if (minimum === undefined || maximum === undefined) {
      if (comparable(column.field.type)) {
        deleteNestedValue(minValues, path);
        deleteNestedValue(maxValues, path);
      }
    } else {
      setNestedValue(minValues, path, minimum);
      setNestedValue(maxValues, path, maximum);
    }
  }
  return { ...base, numRecords, nullCount, minValues, maxValues };
}

function nonNegativeCount(value: unknown): bigint | undefined {
  if (typeof value === 'bigint' && value >= 0n) {return value;}
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {return BigInt(value);}
}

export function hasClusteringStatistics(file: AddFile, columns: readonly ClusteringColumn[]): boolean {
  if (columns.length === 0) {return true;}
  let stats: unknown = file.stats_parsed;
  if (typeof file.stats === 'string') {
    try { stats = parseJson(file.stats); } catch { if (!isRecord(stats)) {return false;} }
  }
  if (!isRecord(stats)) {return false;}
  const count = nonNegativeCount(own(stats, 'numRecords'));
  if (count === undefined || !isRecord(stats.nullCount)) {return false;}
  for (const column of columns) {
    const nulls = nonNegativeCount(nestedValue(stats.nullCount, column.physicalPath));
    if (nulls === undefined || nulls > count) {return false;}
    if (nulls < count && column.field.type !== 'float' && column.field.type !== 'double'
      && (nestedValue(stats.minValues, column.physicalPath) === undefined
        || nestedValue(stats.maxValues, column.physicalPath) === undefined)) {return false;}
  }
  return true;
}
