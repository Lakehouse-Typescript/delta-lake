import { DeltaError } from './errors.js';

export const maxParquetPageBytes = 256 * 1024 * 1024;
export const maxParquetPageValues = 16 * 1024 * 1024;

export function assertParquetPageSize(size: number): void {
  if (!Number.isSafeInteger(size) || size < 0 || size > maxParquetPageBytes) {
    throw new DeltaError('CORRUPT_DATA', 'Invalid or oversized Parquet page');
  }
}

export function assertParquetPageValues(count: number): void {
  if (!Number.isSafeInteger(count) || count < 0 || count > maxParquetPageValues) {
    throw new DeltaError('CORRUPT_DATA', 'Invalid or oversized Parquet page value count');
  }
}

export function normalizeParquetError(error: unknown): unknown {
  return error instanceof RangeError
    ? new DeltaError('CORRUPT_DATA', error.message || 'Invalid or corrupt Parquet data', { cause: error })
    : error;
}
