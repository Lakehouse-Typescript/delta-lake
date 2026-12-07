import { DeltaError } from './errors.js';
import type { DeltaErrorCode } from './errors.js';

export const maxParquetPageBytes = 256 * 1024 * 1024;
export const maxParquetPageValues = 16 * 1024 * 1024;
const directParquetCodes: readonly DeltaErrorCode[] = [
  'COMMIT_CONFLICT', 'COMMIT_STATE_UNKNOWN', 'CORRUPT_DATA', 'FILE_ALREADY_EXISTS',
  'INTERNAL_ERROR', 'INVALID_ARGUMENT', 'INVALID_METADATA', 'INVALID_OPERATION',
  'IO_FAILURE', 'UNSUPPORTED_FEATURE', 'VERSION_ERROR',
];

function assertParquetLimit(value: number, maximum: number, description: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > maximum) {
    throw new DeltaError('CORRUPT_DATA', description);
  }
}

export function assertParquetPageValues(count: number): void {
  assertParquetLimit(count, maxParquetPageValues, 'Invalid or oversized Parquet page value count');
}

export function normalizeParquetError(error: unknown): unknown {
  if (error instanceof DeltaError) {return error;}
  if (!(error instanceof Error)) {return error;}
  const message = error.message || 'Invalid or corrupt Parquet data';
  let icebergCode: unknown;
  try {icebergCode = Object.getOwnPropertyDescriptor(error, 'icebergCode')?.value;} catch { /* Ignore hostile thrown values. */ }
  if (typeof icebergCode === 'string') {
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
