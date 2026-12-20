import { isRecord } from './schema.js';
import type { CommitInfo } from './protocol.js';

/** Metrics for a committed operation. Fields are present when the operation reports them. */
export interface OperationMetrics {
  readonly addedFiles?: number;
  readonly removedFiles?: number;
  readonly outputRows?: number;
  readonly outputBytes?: number;
  readonly insertedRows?: number;
  readonly updatedRows?: number;
  readonly deletedRows?: number;
  readonly sourceRows?: number;
}

export interface RowMetrics {
  inserted?: number;
  updated?: number;
  deleted?: number;
  source?: number;
}

export function encodeOperationMetrics(
  operation: string, addedFiles: number, removedFiles: number, outputRows: number, outputBytes: number, rows?: RowMetrics,
  blindAppend = false,
): Readonly<Record<string, string>> {
  const metrics: Record<string, string> = {
    numAddedFiles: String(addedFiles), numRemovedFiles: String(removedFiles),
    numOutputRows: String(outputRows), numOutputBytes: String(outputBytes),
  };
  const merge = operation === 'MERGE';
  const inserted = rows?.inserted ?? (blindAppend ? outputRows : undefined);
  if (inserted !== undefined) {metrics[merge ? 'numTargetRowsInserted' : 'numInsertedRows'] = String(inserted);}
  if (rows?.updated !== undefined && (merge || operation === 'UPDATE')) {
    metrics[merge ? 'numTargetRowsUpdated' : 'numUpdatedRows'] = String(rows.updated);
  }
  if (rows?.deleted !== undefined && (merge || operation === 'DELETE')) {
    metrics[merge ? 'numTargetRowsDeleted' : 'numDeletedRows'] = String(rows.deleted);
  }
  if (rows?.source !== undefined) {metrics.numSourceRows = String(rows.source);}
  return metrics;
}

function count(value: unknown): number | undefined {
  if (typeof value === 'string' && /^\d+$/.test(value)) {value = Number(value);}
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {return value;}
}

export function decodeOperationMetrics(info: CommitInfo | undefined): OperationMetrics | undefined {
  const raw = info?.operationMetrics;
  if (!isRecord(raw)) {return;}
  const metrics: Record<string, number> = {};
  const fields: readonly [keyof OperationMetrics, readonly string[]][] = [
    ['addedFiles', ['numAddedFiles']], ['removedFiles', ['numRemovedFiles']],
    ['outputRows', ['numOutputRows']], ['outputBytes', ['numOutputBytes']],
    ['insertedRows', ['numTargetRowsInserted', 'numInsertedRows']],
    ['updatedRows', ['numTargetRowsUpdated', 'numUpdatedRows']],
    ['deletedRows', ['numTargetRowsDeleted', 'numDeletedRows']], ['sourceRows', ['numSourceRows']],
  ];
  for (const [name, keys] of fields) {
    for (const key of keys) {
      const value = count(raw[key]);
      if (value !== undefined) {metrics[name] = value; break;}
    }
  }
  return Object.keys(metrics).length ? metrics : undefined;
}
