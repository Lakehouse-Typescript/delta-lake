import { DeltaError, DeltaReadLimitError } from './errors.js';
import type { DeltaErrorCode } from './errors.js';
import type { DeltaField, DeltaType } from './schema.js';

export const maxParquetFooterBytes = 16 * 1024 * 1024;
export const maxParquetPageBytes = 128 * 1024 * 1024;
export const maxParquetPageValues = 1024 * 1024;
export const maxParquetGroupRows = 1024 * 1024;
const maxParquetColumnValues = 4 * 1024 * 1024;
const maxParquetGroupValues = 16 * 1024 * 1024;
export const parquetPageLimits = Object.freeze({
  parquetStoredPageBytes: maxParquetPageBytes,
  parquetDecodedPageBytes: maxParquetPageBytes,
  parquetPageValues: maxParquetPageValues,
});

/** Fixed read ceilings shared by Delta table scans and checkpoint reads. */
export const deltaParquetReadLimits = Object.freeze({
  ...parquetPageLimits,
  parquetFooterBytes: maxParquetFooterBytes,
  rowGroupRows: maxParquetGroupRows,
  columnValues: maxParquetColumnValues,
  rowGroupValues: maxParquetGroupValues,
});

export type DeltaReadLimitName = keyof typeof deltaParquetReadLimits;

function isReadLimitName(name: unknown): name is DeltaReadLimitName {
  return typeof name === 'string' && Object.hasOwn(deltaParquetReadLimits, name);
}

const directParquetCodes: readonly DeltaErrorCode[] = [
  'COMMIT_CONFLICT', 'COMMIT_STATE_UNKNOWN', 'CORRUPT_DATA', 'FILE_ALREADY_EXISTS',
  'INTERNAL_ERROR', 'INVALID_ARGUMENT', 'INVALID_METADATA', 'INVALID_OPERATION',
  'IO_FAILURE', 'UNSUPPORTED_FEATURE', 'VERSION_ERROR',
];

function assertParquetCount(value: number | bigint, limitName: DeltaReadLimitName, resource: string, unit: string): void {
  const maximum = deltaParquetReadLimits[limitName];
  if ((typeof value !== 'bigint' && !Number.isSafeInteger(value)) || value < 0) {
    throw new DeltaError('CORRUPT_DATA', `Invalid ${resource}`);
  }
  if (value > maximum) {
    throw new DeltaReadLimitError(resource, value, maximum, unit, { limitName });
  }
}

export function assertParquetPageValues(count: number): void {
  assertParquetCount(count, 'parquetPageValues', 'Parquet page value count', 'values');
}

export function parquetRowCount(metadata: {
  readonly num_rows: bigint; readonly row_groups: readonly { readonly num_rows: bigint }[];
}): number {
  const count = Number(metadata.num_rows);
  if (!Number.isSafeInteger(count) || count < 0) {throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet row count');}
  let total = 0n;
  for (const group of metadata.row_groups) {
    if (group.num_rows < 0n) {throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet row group count');}
    total += group.num_rows;
  }
  if (total !== metadata.num_rows) {throw new DeltaError('CORRUPT_DATA', 'Parquet row count does not match its row groups');}
  return count;
}

export function assertParquetRowGroup(
  group: { readonly num_rows: bigint; readonly columns: readonly { readonly meta_data?: {
    readonly num_values: bigint; readonly path_in_schema: readonly string[];
  } | undefined }[] }, columns?: readonly string[],
): void {
  assertParquetCount(group.num_rows, 'rowGroupRows', 'Parquet row group', 'rows');
  const selected = columns && new Set(columns);
  let total = 0n;
  for (const { meta_data: metadata } of group.columns) {
    if (!metadata || selected && !selected.has(metadata.path_in_schema[0] ?? '')) {continue;}
    assertParquetCount(metadata.num_values, 'columnValues', 'Parquet column value count', 'values');
    total += metadata.num_values;
    assertParquetCount(total, 'rowGroupValues', 'Parquet row group value count', 'values');
  }
}

function leafColumns(type: DeltaType): number {
  if (typeof type === 'string') {
    if (type === 'void') {return 0;}
    return type === 'variant' ? 2 : 1;
  }
  if (type.type === 'array') {return leafColumns(type.elementType);}
  if (type.type === 'map') {return leafColumns(type.keyType) + leafColumns(type.valueType);}
  return type.fields.reduce((count, field) => count + leafColumns(field.type), 0);
}

export function parquetFileRowLimit(fields: readonly DeltaField[]): number {
  const columns = fields.reduce((count, field) => count + leafColumns(field.type), 0);
  return Math.min(maxParquetGroupRows, Math.max(1, Math.floor(maxParquetGroupValues / Math.max(1, columns))));
}

export function assertWritableParquetGroups(groups: Parameters<typeof assertParquetRowGroup>[0][]): void {
  try {for (const group of groups) {assertParquetRowGroup(group);}}
  catch (cause) {
    throw new DeltaError('INVALID_ARGUMENT', 'Parquet output exceeds reader limits. Use smaller files or row groups.', { cause });
  }
}

// Read structured diagnostics across Parquet versions and independent bundles.
function readLimitError(error: Error): DeltaReadLimitError | undefined {
  try {
    const field = (name: string): unknown => Object.getOwnPropertyDescriptor(error, name)?.value;
    const resource = field('resource'), unit = field('unit'), actual = field('actual'), limit = field('limit');
    if (typeof resource === 'string' && typeof unit === 'string' && typeof limit === 'number' &&
      (typeof actual === 'number' || typeof actual === 'bigint')) {
      const limitName = field('limitName');
      return new DeltaReadLimitError(resource, actual, limit, unit, {
        cause: error, ...(isReadLimitName(limitName) && { limitName }),
      });
    }
  } catch {
    // Older readers can supply a code and message alone.
  }
}

export function normalizeParquetError(error: unknown): unknown {
  if (error instanceof DeltaError) {return error;}
  if (!(error instanceof Error)) {return error;}
  const message = error.message || 'Invalid or corrupt Parquet data';
  let icebergCode: unknown;
  try {icebergCode = Object.getOwnPropertyDescriptor(error, 'icebergCode')?.value;} catch { /* Ignore hostile thrown values. */ }
  if (typeof icebergCode === 'string') {
    if (icebergCode === 'DATA_SIZE_LIMIT') {
      return readLimitError(error) ?? new DeltaError('CORRUPT_DATA', message, { cause: error });
    }
    const code = directParquetCodes.find((candidate) => candidate === icebergCode);
    if (code !== undefined) {return new DeltaError(code, message, { cause: error });}
    if (icebergCode === 'ACCESS_DENIED' || icebergCode === 'AUTHENTICATION_FAILED'
      || icebergCode === 'FILE_NOT_FOUND' || icebergCode === 'REST_FAILURE'
      || icebergCode === 'SERVICE_UNAVAILABLE' || icebergCode === 'THROTTLED' || icebergCode === 'TIMEOUT') {
      return new DeltaError('IO_FAILURE', message, { cause: error });
    }
    return new DeltaError('CORRUPT_DATA', message, { cause: error });
  }
  return error instanceof RangeError
    ? new DeltaError('CORRUPT_DATA', message, { cause: error })
    : error;
}
