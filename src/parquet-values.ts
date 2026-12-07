import { DeltaError } from './errors.js';

export type DecodedValues = unknown[] | Uint8Array | Uint32Array | Int32Array | BigInt64Array | BigUint64Array | Float32Array | Float64Array;

export function decodedValues(value: unknown, errorMessage = 'Invalid decoded Parquet values'): DecodedValues {
  if (Array.isArray(value)) {return Array.from<unknown>(value);}
  if (value instanceof Uint8Array || value instanceof Uint32Array || value instanceof Int32Array
    || value instanceof BigInt64Array || value instanceof BigUint64Array
    || value instanceof Float32Array || value instanceof Float64Array) {return value;}
  throw new DeltaError('CORRUPT_DATA', errorMessage);
}

export function numberValues(value: unknown, optional: boolean): number[] | undefined {
  if (value === undefined && optional) {return;}
  if (!Array.isArray(value)) {throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet levels');}
  return Array.from<unknown>(value).map((level) => {
    if (typeof level !== 'number') {throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet levels');}
    return level;
  });
}
