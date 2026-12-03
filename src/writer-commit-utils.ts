import { DeltaCommitConflictError, DeltaError, requireDefined } from './errors.js';
import { listLog } from './log.js';
import type { DeltaStorage } from './storage.js';
import type { ClusteringColumn, ClusteringStatistics } from './clustering.js';
import { ClusteringStatisticsCollector } from './clustering.js';
import { dataFileRowCount } from './parquet.js';
import { parseJson, physicalName } from './protocol.js';
import type { Action, AddFile, ColumnMappingMode, Metadata, Protocol, TransactionId } from './protocol.js';
import { isRecord, maxLong, serializePartition } from './schema.js';
import type { DeltaField, DeltaSchema, Row } from './schema.js';
import type { WriteExpressions } from './expressions.js';
import type { ColumnarAppend, CompactionBatch, PreparedFile } from './writer-files.js';
import { partitionValuesFor } from './writer-schema.js';

export interface Plan {
  readonly operation: string;
  readonly parameters?: Readonly<Record<string, string>> | undefined;
  readonly version: bigint;
  readonly protocol: Protocol;
  readonly metadata: Metadata;
  readonly schema: DeltaSchema;
  readonly rows: readonly Row[];
  readonly compaction?: AsyncIterable<CompactionBatch, void, unknown> | undefined;
  readonly columnar?: ColumnarAppend | undefined;
  readonly changes?: readonly Row[] | undefined;
  readonly remove?: readonly AddFile[] | undefined;
  readonly actions?: readonly Action[] | undefined;
  readonly sidecars?: readonly { readonly key: string; readonly bytes: Uint8Array }[] | undefined;
  readonly transaction?: TransactionId | undefined;
  readonly inCommitTimestamp?: number | undefined;
  readonly beforeStage?: (() => Promise<void>) | undefined;
  readonly maxRowsPerFile?: number | undefined;
  readonly dataChange?: boolean | undefined;
  readonly rowIdHighWaterMark?: bigint | undefined;
  readonly rowTrackingDomainMetadataPresent?: boolean | undefined;
  readonly allowRowTrackingHighWaterMarkAdvance?: boolean | undefined;
  readonly writeExpressions?: WriteExpressions | undefined;
  readonly clusteringColumns?: readonly ClusteringColumn[] | undefined;
  readonly clusteringProvider?: string | undefined;
}

export function isMissingFile(error: unknown): boolean {
  return error instanceof Error && 'code' in error && error.code === 'ENOENT';
}

export function sameBytes(left: Uint8Array, right: Uint8Array): boolean {
  if (left.byteLength !== right.byteLength) {return false;}
  for (let index = 0; index < left.byteLength; index++) {
    if (left[index] !== right[index]) {return false;}
  }
  return true;
}

export async function assertCurrentVersion(storage: DeltaStorage, plan: Plan): Promise<void> {
  const index = await listLog(storage);
  const latest = index.latest ?? -1n;
  const baseVersion = plan.version - 1n;
  if (latest === baseVersion || latest === plan.version && index.commits.has(plan.version)) {return;}
  throw new DeltaCommitConflictError(plan.version);
}

export function preparedFileArray(
  files: Iterable<PreparedFile, void, unknown> | AsyncIterable<PreparedFile, void, unknown>,
): files is PreparedFile[] {
  return Array.isArray(files);
}

export function removeActions(
  files: readonly AddFile[], dataChange: boolean, timestamp: number,
  rowTrackingSupported: boolean, rowTrackingSuspended: boolean,
): Action[] {
  return files.map((file) => {
    let baseRowId = file.baseRowId;
    let defaultRowCommitVersion = file.defaultRowCommitVersion;
    if (rowTrackingSuspended) {
      baseRowId = undefined;
      defaultRowCommitVersion = undefined;
    } else if (rowTrackingSupported) {
      baseRowId = rowTrackingLong(file.baseRowId, 'base row ID');
      defaultRowCommitVersion = rowTrackingLong(file.defaultRowCommitVersion, 'default row commit version');
    }
    return {
      remove: {
        path: file.path,
        deletionTimestamp: timestamp,
        dataChange,
        extendedFileMetadata: true,
        partitionValues: file.partitionValues,
        size: file.size,
        ...(file.tags === undefined ? {} : { tags: file.tags }),
        ...(file.deletionVector ? { deletionVector: file.deletionVector } : {}),
        ...(baseRowId === undefined ? {} : { baseRowId }),
        ...(defaultRowCommitVersion === undefined ? {} : { defaultRowCommitVersion }),
      },
    };
  });
}

export function rowTrackingLong(value: number | bigint | null | undefined, name: string): bigint | undefined {
  if (value == null) {return;}
  let result: bigint | undefined;
  if (typeof value === 'bigint') {result = value;}
  else if (Number.isSafeInteger(value)) {result = BigInt(value);}
  if (result === undefined || result < 0n || result > maxLong) {
    throw new DeltaError('INVALID_METADATA', `Invalid Delta row-tracking ${name}`);
  }
  return result;
}

export function byPartition(
  rows: readonly Row[], partitions: readonly DeltaField[], mapping: ColumnMappingMode,
): { values: AddFile['partitionValues']; rows: readonly Row[] }[] {
  if (partitions.length === 0) {return [{ values: {}, rows }];}
  const names = partitions.map((field) => physicalName(field, mapping));
  const groups = new Map<string | null, { values: AddFile['partitionValues']; rows: Row[] }>();
  const partitionKey = names.length === 1
    ? (row: Row) => serializePartition(row[requireDefined(partitions[0]).name], requireDefined(partitions[0]))
    : (row: Row) => JSON.stringify(partitions.map((field) => serializePartition(row[field.name], field)));
  for (const row of rows) {
    const key = partitionKey(row);
    let group = groups.get(key);
    if (!group) {
      group = {
        values: names.length === 1 ? { [requireDefined(names[0])]: key } : partitionValuesFor(row, partitions, mapping),
        rows: [],
      };
      groups.set(key, group);
    }
    group.rows.push(row);
  }
  return [...groups.values()];
}

export function clusteringStatisticsForRows(rows: readonly Row[], columns: readonly ClusteringColumn[]): ClusteringStatistics {
  const collector = new ClusteringStatisticsCollector(columns);
  for (const row of rows) {collector.addRow(row);}
  return collector.finish();
}

export async function cleanup(storage: DeltaStorage, created: readonly string[]): Promise<void> {
  const remove = storage.remove?.bind(storage);
  if (remove) {await Promise.allSettled(created.map(remove));}
}

export async function fileRowCount(storage: DeltaStorage, file: AddFile): Promise<bigint> {
  if (typeof file.stats === 'string') {
    try {
      const stats = parseJson(file.stats);
      if (isRecord(stats)) {
        const value = stats.numRecords;
        if (typeof value === 'bigint' && value >= 0n) {return value;}
        if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {return BigInt(value);}
      }
    } catch { /* Count the file directly when its statistics are unavailable. */ }
  }
  return dataFileRowCount(storage, file);
}

export function withoutRowTracking(action: Action): Action {
  if (!action.add || action.add.baseRowId === undefined && action.add.defaultRowCommitVersion === undefined) {return action;}
  const { baseRowId: _baseRowId, defaultRowCommitVersion: _defaultRowCommitVersion, ...add } = action.add;
  return { ...action, add };
}
