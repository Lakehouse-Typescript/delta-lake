import { DeltaTableMaintenance } from './table-maintenance.js';
import { DeltaError, requireDefined } from './errors.js';
import { createTable } from './table-create.js';
import { loadLatestSnapshot, loadSnapshot, listLog, versionAtTimestamp } from './log.js';
import { UnsupportedDeltaFeatureError, versionNumber } from './protocol.js';
import type { SnapshotState } from './log.js';
import type { FileStorageOptions } from './fs-storage.js';
import type { DeltaStorage } from './storage.js';
import type { DeltaSchema, Row } from './schema.js';
import type { DeltaRow } from './schema-builder.js';
import type { ColumnMappingMode } from './protocol.js';
import type { ColumnarAppend } from './writer.js';
import type { Predicate } from './predicate.js';
import type { ProgressCallback } from './progress.js';
export type { Predicate } from './predicate.js';
import type { ColumnPath } from './schema-evolution.js';
export type { ColumnPath } from './schema-evolution.js';
import { storageFor } from './table-support.js';

export type TableLocation = string | URL | DeltaStorage;
export type RowPredicate = (row: Readonly<Row>) => boolean;

export interface OpenOptions extends FileStorageOptions {
  readonly version?: number | bigint;
  readonly timestamp?: Date | number | string;
}

export interface ReadOptions {
  readonly columns?: readonly string[];
  readonly where?: RowPredicate | Predicate | string;
  readonly limit?: number;
  readonly includeRowTracking?: boolean;
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}

export interface CreateOptions extends FileStorageOptions, WriteOptions {
  readonly name?: string;
  readonly constraints?: Readonly<Record<string, string>>;
  readonly description?: string;
  readonly partitionBy?: readonly string[];
  readonly appendOnly?: boolean;
  readonly changeDataFeed?: boolean;
  readonly inCommitTimestamps?: boolean;
  readonly deletionVectors?: boolean;
  readonly rowTracking?: boolean;
  readonly variantShredding?: boolean;
  readonly materializePartitionColumns?: boolean;
  readonly columnMapping?: ColumnMappingMode;
  readonly clusterBy?: readonly ColumnPath[];
  readonly checkpointPolicy?: 'classic' | 'v2';
  readonly rows?: readonly Row[];
  readonly columnar?: ColumnarAppend;
}

export interface WriteOptions {
  readonly maxRowsPerFile?: number;
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}

export interface OverwriteOptions extends WriteOptions {
  readonly where?: RowPredicate;
  readonly dynamicPartitions?: boolean;
  readonly schema?: DeltaSchema;
  readonly partitionBy?: readonly string[];
}

export interface AppendOptions extends WriteOptions {
  readonly sourceSchema?: DeltaSchema;
  readonly transaction?: { readonly appId: string; readonly version: number | bigint };
  readonly retries?: number;
}

export interface MergeOptions extends WriteOptions {
  readonly keys: readonly string[];
  readonly sourceSchema?: DeltaSchema;
  readonly whenMatched?: 'update' | 'delete' | 'keep';
  readonly whenNotMatched?: 'insert' | 'ignore';
}

export type ChangeType = 'insert' | 'delete' | 'update_preimage' | 'update_postimage';

export interface ChangeRow extends Row {
  readonly _change_type: ChangeType;
  readonly _commit_version: bigint;
  readonly _commit_timestamp: Date;
}

export interface RowTrackingMetadata {
  readonly row_id: bigint;
  readonly row_commit_version: bigint;
}

export type RowWithTracking = Row & { readonly _metadata: RowTrackingMetadata };

export class DeltaTable<RowType extends Row = Row> extends DeltaTableMaintenance<DeltaTable<RowType>, RowType> {
  static async open(location: TableLocation, options: OpenOptions = {}): Promise<DeltaTable> {
    const storage = storageFor(location, options);
    const { version, timestamp } = options;
    if (version !== undefined && timestamp !== undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Specify either a version or a timestamp');}
    if (version === undefined && timestamp === undefined) {return new DeltaTable(storage, await loadLatestSnapshot(storage));}
    const index = await listLog(storage);
    if (timestamp === undefined) {return new DeltaTable(storage, await loadSnapshot(storage, index, versionNumber(requireDefined(version))));}
    const latest = await loadSnapshot(storage, index).catch((error: unknown) => {
      if (!(error instanceof UnsupportedDeltaFeatureError)) {throw error;}
      return undefined;
    });
    const target = await versionAtTimestamp(storage, index, timestamp, latest);
    return new DeltaTable(storage, target === latest?.version ? latest : await loadSnapshot(storage, index, target));
  }

  static async create<const Schema extends DeltaSchema>(
    location: TableLocation, schema: Schema, options: CreateOptions = {},
  ): Promise<DeltaTable<DeltaRow<Schema>>> {
    const { storage, state } = await createTable(location, schema, options);
    return new DeltaTable<DeltaRow<Schema>>(storage, state);
  }

  private constructor(storage: DeltaStorage, state: SnapshotState) {
    super(storage, state, (nextState) => new DeltaTable<RowType>(storage, nextState));
    this._setSameSnapshotFactory(() => this);
  }
}
