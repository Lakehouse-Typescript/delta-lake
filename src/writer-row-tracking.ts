import { DeltaError } from './errors.js';
import { isRecord } from './schema.js';
import type { Row } from './schema.js';

export const rowTrackingSymbol: unique symbol = Symbol('delta.rowTracking.values');

export interface RowTrackingValues {
  readonly rowId?: bigint;
  readonly rowCommitVersion?: bigint;
}

export function preserveRowTracking(row: Row, values: RowTrackingValues): void {
  Object.defineProperty(row, rowTrackingSymbol, { value: values, configurable: true, enumerable: true });
}

export function getRowTrackingValues(row: Row): RowTrackingValues | undefined {
  const value: unknown = Object.getOwnPropertyDescriptor(row, rowTrackingSymbol)?.value;
  if (value === undefined) {return;}
  if (!isRecord(value)
    || value.rowId !== undefined && typeof value.rowId !== 'bigint'
    || value.rowCommitVersion !== undefined && typeof value.rowCommitVersion !== 'bigint') {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta row-tracking values');
  }
  return {
    ...(typeof value.rowId === 'bigint' ? { rowId: value.rowId } : {}),
    ...(typeof value.rowCommitVersion === 'bigint' ? { rowCommitVersion: value.rowCommitVersion } : {}),
  };
}
