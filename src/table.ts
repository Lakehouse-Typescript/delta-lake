import type { BatchSource, BufferOptions } from './streaming-batches.js';
import { DeltaTableMaintenance } from './table-maintenance.js';
import { createTable } from './table-create.js';
import { loadOpenSnapshot } from './log.js';
import type { SnapshotOptions, SnapshotState } from './log.js';
export type { SnapshotOptions } from './log.js';
import type { FileStorageOptions } from './fs-storage.js';
import type { DeltaStorage } from './storage.js';
import type { DeltaField, DeltaSchema, Row } from './schema.js';
import type { DeltaRow, DeltaWriteRow } from './schema-builder.js';
import { assertSnapshotSchema } from './schema-compatibility.js';
import type { ColumnMappingMode } from './protocol.js';
import type { ColumnarBatch } from './writer.js';
import type { ReadColumnName, ReadOptionsBase, ReadSelection } from './read-options.js';
import type { RowFilter } from './predicate.js';
import type { ProgressCallback } from './progress.js';
export type { Predicate, RowFilter, RowPredicate } from './predicate.js';
import type { ColumnPath } from './schema-evolution.js';
export type { ColumnPath } from './schema-evolution.js';
import type { AddedRow, AddedWriteRow, DefaultWriteRow, DroppedRow, RenamedRow, WidenedRow, WidenedWriteRow } from './table-row-types.js';
import { storageFor } from './table-support.js';

export type TableLocation = string | URL | DeltaStorage;

export interface SnapshotSchemaOptions<Schema extends DeltaSchema = DeltaSchema> {
  readonly schema?: Schema;
}

export interface OpenOptions<Schema extends DeltaSchema = DeltaSchema>
  extends FileStorageOptions, SnapshotOptions, SnapshotSchemaOptions<Schema> {}

export type StorageOpenOptions<Schema extends DeltaSchema = DeltaSchema> = SnapshotOptions & SnapshotSchemaOptions<Schema>;
type SchemaSelection<Schema extends DeltaSchema> = { readonly schema: Schema };

export interface ReadOptions<
  RowType extends object = Row,
  Columns extends ReadSelection<RowType> = readonly ReadColumnName<RowType>[],
> extends ReadOptionsBase<RowType, Columns> {
  readonly includeRowTracking?: boolean;
}

interface CreateSettings extends FileStorageOptions, WriteOptions, BufferOptions {
  readonly transaction?: AppendOptions['transaction'];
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
}

export interface WriteOptions {
  readonly maxRowsPerFile?: number;
  /** Required for generated expressions that convert zoned timestamps to dates. */
  readonly timeZone?: string;
  /** Maximum UTF-8 bytes per string, up to 64 MiB. */
  readonly maxStringBytes?: number;
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}

export interface ConflictRetryOptions {
  /** Replan on the latest snapshot after a commit conflict. Defaults to zero for mutations. */
  readonly retries?: number;
}

export interface OptimizeOptions extends WriteOptions, ConflictRetryOptions {
  readonly copyRowGroups?: boolean;
  /** Replan after a commit conflict. Defaults to eight retries. */
  readonly retries?: number;
}

type CreateData<RowType extends object> =
  | { readonly rows?: never; readonly columnar?: never; readonly batches?: BatchSource<RowType> }
  | { readonly rows: readonly RowType[]; readonly columnar?: never; readonly batches?: never }
  | { readonly rows?: never; readonly columnar: ColumnarBatch<RowType>; readonly batches?: never }
;

export type CreateOptions<RowType extends object = Row> = CreateSettings & CreateData<RowType>;

export type StorageCreateOptions<RowType extends object = Row> = Omit<CreateSettings, keyof FileStorageOptions> & CreateData<RowType>;

export interface FilterOptions extends WriteOptions, ConflictRetryOptions {
  /** Allow pure row callbacks to run again on fresh rows when retries are enabled. */
  readonly retryCallbacks?: boolean;
}

export interface DeleteOptions<RowType extends object = Row> extends FilterOptions {
  readonly where: RowFilter<RowType>;
}

export interface UpdateOptions<RowType extends object = Row> extends FilterOptions {
  readonly where: RowFilter<RowType>;
  readonly values: Readonly<Partial<RowType>> | ((row: Readonly<RowType>) => Readonly<Partial<RowType>>);
}

export interface HistoryOptions {
  readonly limit?: number;
}

export interface ReplaceSchemaOptions<Schema extends DeltaSchema = DeltaSchema> extends WriteOptions {
  readonly where?: never;
  readonly dynamicPartitions?: never;
  readonly schema: Schema;
  readonly retries?: 0;
  readonly partitionBy?: readonly string[];
}

export type OverwriteOptions<RowType extends object = Row> = WriteOptions & ConflictRetryOptions & (
  | {
    readonly where?: never;
    readonly dynamicPartitions?: false;
    readonly schema?: never;
    readonly partitionBy?: never;
  }
  | {
    readonly where: RowFilter<RowType>;
    readonly dynamicPartitions?: false;
    readonly schema?: never;
    readonly partitionBy?: never;
  }
  | {
    readonly where?: never;
    readonly dynamicPartitions: true;
    readonly schema?: never;
    readonly partitionBy?: never;
  }
  | ReplaceSchemaOptions
);

export interface AppendRetry {
  /** One-based retry number for this append. */
  readonly retry: number;
  readonly conflictVersion: bigint;
  /** Scheduled jittered delay, in milliseconds. */
  readonly backoffMs: number;
  readonly refreshMs: number;
  /** Staged files and bytes available to the next attempt. */
  readonly reusedFiles: number;
  readonly reusedBytes: number;
  /** The refreshed snapshot already covers the submitted transaction. */
  readonly transactionSkipped: boolean;
}

export interface AppendOptions extends WriteOptions, ConflictRetryOptions {
  readonly sourceSchema?: DeltaSchema;
  /** Submit increasing versions in order for each independent application ID. */
  readonly transaction?: { readonly appId: string; readonly version: number | bigint };
  /** Called after each successful conflict refresh, before the next write or replay skip. */
  readonly onRetry?: (retry: AppendRetry) => void;
  /** Retries after a commit conflict; defaults to 32 with bounded jittered backoff. */
  readonly retries?: number;
}

export interface StreamingAppendOptions extends AppendOptions, BufferOptions {
  readonly sourceSchema?: never;
}

/** A one-shot stream can only replace the full table with its existing schema. */
export interface StreamingOverwriteOptions extends WriteOptions, BufferOptions {
  readonly where?: never;
  readonly dynamicPartitions?: false;
  readonly schema?: never;
  readonly partitionBy?: never;
  readonly sourceSchema?: never;
  readonly transaction?: never;
  readonly retries?: 0;
}

export interface KeyMergeOptions<RowType extends object = Row> extends WriteOptions, ConflictRetryOptions {
  readonly keys: readonly ReadColumnName<RowType>[];
  readonly on?: never;
  readonly sourceSchema?: DeltaSchema;
  readonly whenMatched?: 'update' | 'delete' | 'keep';
  readonly whenNotMatched?: 'insert' | 'ignore';
}

/** SQL expressions use the `source` and `target` aliases. */
export type MergeAssignments<RowType extends object = Row> = Readonly<Partial<Record<ReadColumnName<RowType>, string>>>;

export type MergeMatchedClause<RowType extends object = Row> =
  | { readonly action: 'update'; readonly condition?: string; readonly set?: MergeAssignments<RowType> }
  | { readonly action: 'delete'; readonly condition?: string };

export interface MergeInsertClause<RowType extends object = Row> {
  readonly action: 'insert';
  readonly condition?: string;
  readonly values?: MergeAssignments<RowType>;
}

export type MergeBySourceClause<RowType extends object = Row> =
  | { readonly action: 'update'; readonly condition?: string; readonly set: MergeAssignments<RowType> }
  | { readonly action: 'delete'; readonly condition?: string };

export interface ExpressionMergeOptions<RowType extends object = Row> extends WriteOptions, ConflictRetryOptions {
  readonly on: string;
  readonly keys?: never;
  readonly sourceSchema?: DeltaSchema;
  /** Add source columns to the target schema when necessary. Defaults to false. */
  readonly evolveSchema?: boolean;
  readonly whenMatched?: readonly MergeMatchedClause<RowType>[];
  readonly whenNotMatched?: readonly MergeInsertClause<RowType>[];
  readonly whenNotMatchedBySource?: readonly MergeBySourceClause<RowType>[];
}

export type MergeOptions<RowType extends object = Row> = KeyMergeOptions<RowType> | ExpressionMergeOptions<RowType>;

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

export type RowWithTracking<RowType = Row> = RowType & { readonly _metadata: RowTrackingMetadata };

export class DeltaTable<RowType extends object = Row, WriteRow extends object = RowType>
  extends DeltaTableMaintenance<DeltaTable<RowType, WriteRow>, RowType, WriteRow> {
  static open<const Schema extends DeltaSchema>(
    location: string | URL, options: OpenOptions<Schema> & SchemaSelection<Schema>,
  ): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;

  static open<const Schema extends DeltaSchema>(
    location: TableLocation, options: StorageOpenOptions<Schema> & SchemaSelection<Schema>,
  ): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;

  static open<RowType extends object = Row>(
    location: string | URL, options?: OpenOptions & { readonly schema?: undefined },
  ): Promise<DeltaTable<RowType>>;

  static open<RowType extends object = Row>(
    location: TableLocation, options?: StorageOpenOptions & { readonly schema?: undefined },
  ): Promise<DeltaTable<RowType>>;

  static open(location: string | URL, options: OpenOptions): Promise<DeltaTable>;
  static open(location: TableLocation, options: StorageOpenOptions): Promise<DeltaTable>;

  static async open(location: TableLocation, options: OpenOptions = {}): Promise<object> {
    const storage = storageFor(location, options);
    return DeltaTable.#fromSnapshot(storage, await loadOpenSnapshot(storage, options), options);
  }

  static create<const Schema extends DeltaSchema>(
    location: string | URL, schema: Schema, options?: CreateOptions<DeltaWriteRow<NoInfer<Schema>>>,
  ): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;

  static create<const Schema extends DeltaSchema>(
    location: TableLocation, schema: Schema, options?: StorageCreateOptions<DeltaWriteRow<NoInfer<Schema>>>,
  ): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;

  static async create(location: TableLocation, schema: DeltaSchema, options: CreateOptions = {}): Promise<object> {
    const { storage, state } = await createTable(location, schema, options);
    return new DeltaTable(storage, state, true);
  }

  static #fromSnapshot(storage: DeltaStorage, state: SnapshotState, { schema }: SnapshotSchemaOptions): DeltaTable {
    if (schema !== undefined) {assertSnapshotSchema(state.schema, schema);}
    return new DeltaTable(storage, state, schema !== undefined);
  }

  latest<const Schema extends DeltaSchema>(
    options: SchemaSelection<Schema>,
  ): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;
  latest(options?: SnapshotSchemaOptions): Promise<DeltaTable>;
  async latest(options: SnapshotSchemaOptions = {}): Promise<object> {
    return DeltaTable.#fromSnapshot(this._storage, await this._latestSnapshot(), options);
  }

  atVersion<const Schema extends DeltaSchema>(
    version: number | bigint, options: SchemaSelection<Schema>,
  ): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;
  atVersion(version: number | bigint, options?: SnapshotSchemaOptions): Promise<DeltaTable>;
  async atVersion(version: number | bigint, options: SnapshotSchemaOptions = {}): Promise<object> {
    return DeltaTable.#fromSnapshot(this._storage, await this._snapshotAtVersion(version), options);
  }

  atTimestamp<const Schema extends DeltaSchema>(
    timestamp: Date | number | string, options: SchemaSelection<Schema>,
  ): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;
  atTimestamp(timestamp: Date | number | string, options?: SnapshotSchemaOptions): Promise<DeltaTable>;
  async atTimestamp(timestamp: Date | number | string, options: SnapshotSchemaOptions = {}): Promise<object> {
    return DeltaTable.#fromSnapshot(this._storage, await this._snapshotAtTimestamp(timestamp), options);
  }

  addColumns<const Fields extends readonly DeltaField[]>(
    fields: Fields,
  ): Promise<DeltaTable<AddedRow<RowType, Fields>, AddedWriteRow<WriteRow, Fields>>>;
  addColumns(fields: readonly DeltaField[]): Promise<object> {
    return this._addColumns(fields);
  }

  renameColumn<const Path extends ColumnPath, const Name extends string>(
    column: Path, name: Name,
  ): Promise<DeltaTable<RenamedRow<RowType, Path, Name>, RenamedRow<WriteRow, Path, Name>>>;
  renameColumn(column: ColumnPath, name: string): Promise<object> {
    return this._renameColumn(column, name);
  }

  dropColumn<const Path extends ColumnPath>(column: Path): Promise<DeltaTable<DroppedRow<RowType, Path>, DroppedRow<WriteRow, Path>>>;
  dropColumn(column: ColumnPath): Promise<object> {
    return this._dropColumn(column);
  }

  widenColumn<const Path extends ColumnPath, const Type extends string>(
    column: Path, type: Type,
  ): Promise<DeltaTable<WidenedRow<RowType, Path, Type>, WidenedWriteRow<WriteRow, Path, Type>>>;
  widenColumn(column: ColumnPath, type: string): Promise<object> {
    return this._widenColumn(column, type);
  }

  setColumnDefault<const Path extends ColumnPath, const Expression extends string | null>(
    column: Path, expression: Expression,
  ): Promise<DeltaTable<RowType, DefaultWriteRow<RowType, WriteRow, Path, Expression>>>;
  setColumnDefault(column: ColumnPath, expression: string | null): Promise<object> {
    return this._setColumnDefault(column, expression);
  }

  restore<const Schema extends DeltaSchema>(
    version: number | bigint, options: SchemaSelection<Schema>,
  ): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;
  restore(version: number | bigint, options?: SnapshotSchemaOptions): Promise<DeltaTable>;
  async restore(version: number | bigint, options: SnapshotSchemaOptions = {}): Promise<object> {
    const { schema } = options;
    const restored = await this._restore(version, schema);
    return schema === undefined
      ? restored
      : new DeltaTable(this._storage, restored._state, true);
  }

  /** @internal SQL validates values against the runtime schema of this snapshot. */
  _sqlSnapshot(): DeltaTable {
    return new DeltaTable(this._storage, this._state, true);
  }

  private constructor(storage: DeltaStorage, state: SnapshotState, checkRebaseSchema: boolean) {
    super(storage, state, (nextState) => new DeltaTable<RowType, WriteRow>(storage, nextState, checkRebaseSchema), checkRebaseSchema);
    this._setSameSnapshotFactory(() => this);
  }
}
