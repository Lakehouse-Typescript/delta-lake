import { ActiveFiles } from './active-files.js';
import { DeltaError, DeltaVersionError, requireDefined } from './errors.js';
import { requireColumns } from './column-projection.js';
import { assertSnapshotIdentity, commitTimestamps, inCommitTimestampStart, listLog, readCommit, readCommitBatches } from './log.js';
import { type ColumnRange, readColumnRanges, readDataBatches } from './parquet.js';
import { prepareRowFilterScan } from './row-filter.js';
import type { RowFilterBinding, RowScanFilter } from './row-filter.js';
import { columnMapping, versionNumber, type AddFile, type CommitInfo, type Metadata, type Protocol } from './protocol.js';
import { containsType, own, setRowValue, type DeltaField, type DeltaSchema, type Row } from './schema.js';
import { rowTrackingProperties, rowTrackingFields, materializedTrackingFields, rowTrackingDefaults, materializeTrackedRow, validateRowIdHighWaterMark, type RowTrackingDefaults } from './table-support.js';
import type { HistoryOptions, ReadOptions, RowTrackingMetadata } from './table.js';
import type { ProjectedFields, ReadColumnName, ReadSelection } from './read-options.js';
import type { RowPredicate } from './predicate.js';
import { schemaBackedReadRow } from './read-row.js';
import { DeltaTableOperations } from './table-operations.js';
import { throwIfAborted } from './progress.js';
import type { ColumnarBatch } from './writer.js';
import { decodeOperationMetrics, type OperationMetrics } from './operation-metrics.js';
import { columnarToArrowBatch, type ArrowBatch } from './arrow-exchange.js';
import { ColumnarResultBuilder, type ColumnarFormat } from './columnar-result.js';

type BoundReadPredicate = NonNullable<RowFilterBinding['bound']>;
type ReadTracking = ReturnType<typeof rowTrackingFields> | undefined;
export interface ColumnarReadResult<RowType extends object = Row, Columns extends keyof RowType = keyof RowType> extends ColumnarBatch<Pick<RowType, Columns>> {
  readonly columns: { readonly [Key in Columns]: ArrayLike<RowType[Key]> };
}

type WithTracking<Fields, Metadata, Tracking extends boolean> = boolean extends Tracking
  ? Fields & { readonly _metadata?: Metadata }
  : Tracking extends true ? Fields & { readonly _metadata: Metadata } : Fields;

type ReadRow<RowType extends object, Columns, Tracking extends boolean> =
  WithTracking<ProjectedFields<RowType, Columns>, RowTrackingMetadata, Tracking>;

type ReadBatch<RowType extends object, Columns, Tracking extends boolean> = {
  readonly rowCount: number;
  readonly columns: WithTracking<
    ProjectedFields<ColumnarReadResult<RowType>['columns'], Columns>, ArrayLike<RowTrackingMetadata>, Tracking
  >;
};

export type ColumnarScanOptions<
  RowType extends object = Row,
  Columns extends ReadSelection<RowType> = readonly ReadColumnName<RowType>[],
> = ReadOptions<RowType, Columns> & {
  /** Maximum number of rows per batch, defaulting to 4,096. */
  readonly batchSize?: number;
};

type ScanFilter = RowScanFilter;

interface ScanContext<RowType extends object = Row> {
  readonly schema: DeltaSchema;
  readonly metadata: Metadata;
  readonly protocol: Protocol;
  readonly snapshotVersion: bigint;
  readonly tracking: ReadTracking;
  readonly trackingFields: DeltaField[];
  readonly projected: readonly DeltaField[];
  readonly filteredFields: readonly DeltaField[];
  readonly callback: RowPredicate<RowType> | undefined;
  readonly callbackHasVariant: boolean;
  readonly bound: BoundReadPredicate | undefined;
  readonly partitions: Set<string>;
  readonly filter: ScanFilter | undefined;
  readonly mode: ReturnType<typeof columnMapping>;
  readonly columns: readonly Extract<keyof RowType, string>[] | undefined;
  readonly limit: number | undefined;
  readonly signal: AbortSignal | undefined;
  readonly onProgress: ReadOptions<RowType>['onProgress'];
  readonly totalFiles: number | undefined;
}

interface ScanItem {
  readonly file: AddFile;
  readonly fields: readonly DeltaField[];
  readonly filter: ScanFilter | undefined;
}

function schemaBackedColumnarResult<RowType extends object, Columns extends keyof RowType = keyof RowType>(
  columns: Record<string, ArrayLike<unknown>>, rowCount: number,
): ColumnarReadResult<RowType, Columns> {
  return { columns, rowCount } as ColumnarReadResult<RowType, Columns>;
}

function rowsWithTracking<RowType extends object>(
  batch: Row[], positions: number[], file: AddFile, context: ScanContext<RowType>,
  defaults: RowTrackingDefaults,
): Row[] {
  const tracking = requireDefined(context.tracking);
  if (positions.length !== batch.length) {throw new DeltaError('INVALID_METADATA', 'Delta row tracking could not match rows to physical positions');}
  return batch.map((source, index) => {
    const { row, rowId, rowCommitVersion } = materializeTrackedRow(source, positions[index], file, tracking, defaults);
    if (rowCommitVersion > context.snapshotVersion) {
      throw new DeltaError('INVALID_METADATA', `Delta row commit version exceeds the snapshot version for ${file.path}`);
    }
    row._metadata = { row_id: rowId, row_commit_version: rowCommitVersion };
    return row;
  });
}

function projectScanRow(row: Row, projected: readonly DeltaField[], tracking: ReadTracking): Row {
  const result: Row = {};
  for (const { name } of projected) {setRowValue(result, name, Object.hasOwn(row, name) ? row[name] : undefined);}
  if (tracking && Object.hasOwn(row, '_metadata')) {result._metadata = row._metadata;}
  return result;
}

export abstract class DeltaTableRead<Self extends DeltaTableRead<Self, RowType>, RowType extends object = Row> extends DeltaTableOperations<Self> {
  /** Read a subset of active paths returned by files(), in snapshot order. */
  selectFiles(paths: readonly string[]): Pick<DeltaTableRead<Self, RowType>, 'schema' | 'scan' | 'scanColumnar'> {
    const remaining = new Set(paths);
    if (remaining.size !== paths.length) {
      throw new DeltaError('INVALID_ARGUMENT', 'Duplicate Delta scan path');
    }
    let active = new ActiveFiles();
    for (const [key, file] of this._state.active) {
      if (remaining.delete(file.path)) {active = active.set(key, file);}
      if (!remaining.size) {break;}
    }
    if (remaining.size) {
      throw new DeltaError('INVALID_ARGUMENT', 'Delta scan path is not active in this snapshot');
    }
    const view = this._newSnapshot({ ...this._state, active });
    return { schema: view.schema, scan: view.scan.bind(view), scanColumnar: view.scanColumnar.bind(view) };
  }

  /** Returns metrics recorded in the selected commit, when available. */
  async operationMetrics(version: number | bigint = this.version): Promise<OperationMetrics | undefined> {
    const selected = versionNumber(version);
    if (selected > this.version) {throw new DeltaVersionError(`Delta version ${selected} is unavailable`);}
    const cached = this._state.recentCommits.get(selected);
    if (cached) {return decodeOperationMetrics(cached);}
    await assertSnapshotIdentity(this._storage, this._state);
    const info = (await readCommit(this._storage, selected)).find((action) => action.commitInfo)?.commitInfo;
    return decodeOperationMetrics(info);
  }
  /** @internal */
  protected async _prepareScan(
    { columns, where, timeZone = 'UTC', limit, includeRowTracking = false, signal, onProgress }: ReadOptions<RowType> = {},
  ): Promise<ScanContext<RowType> | undefined> {
    throwIfAborted(signal);
    if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta row limit');}
    const { schema, protocol, metadata } = this._state;
    const tracking = includeRowTracking ? this._checkScanTracking(protocol, metadata, schema) : undefined;
    const trackingFields = materializedTrackingFields(tracking);
    const projected = requireColumns(schema, columns);
    const { callback, bound, filteredFields, filter } = prepareRowFilterScan(where, schema, projected, 'read filter', timeZone);
    if (limit === 0) {return;}
    if (tracking) {await validateRowIdHighWaterMark(this._storage, this._state, true);}
    return {
      schema, protocol, metadata, snapshotVersion: this._state.version, tracking, trackingFields, projected,
      filteredFields, callback, bound, partitions: new Set(metadata.partitionColumns), filter,
      callbackHasVariant: !!callback && filteredFields.some(field => containsType(field.type, 'variant')),
      mode: columnMapping(protocol, metadata), columns, limit, signal, onProgress, totalFiles: undefined,
    };
  }

  /** @internal */
  protected _checkScanTracking(protocol: Protocol, metadata: Metadata, schema: DeltaSchema): ReadTracking {
    if (!rowTrackingProperties(protocol, metadata).enabled) {
      throw new DeltaError('INVALID_METADATA', 'Delta row tracking metadata requires delta.enableRowTracking to be true');
    }
    return rowTrackingFields(protocol, metadata, schema);
  }

  /** @internal */
  protected *_planScanFiles(context: ScanContext<RowType>): Generator<ScanItem, void, unknown> {
    for (const file of this._state.active.values()) {
      const match = context.bound ? context.bound.forFile(file, context.partitions, context.mode) : true;
      if (match === false) {continue;}
      // A SQL callback may still need columns outside the projection even
      // when the part of its expression used for pruning is always true.
      if (match === true && context.filter) {
        yield { file, fields: context.projected, filter: undefined };
      } else {
        yield { file, fields: context.filteredFields, filter: context.filter };
      }
    }
  }

  /** @internal */
  protected async *_readScanItem(
    item: ScanItem, context: ScanContext<RowType>, remaining?: number,
  ): AsyncGenerator<Row[], void, unknown> {
    if (!context.tracking) {
      yield* readDataBatches(this._storage, item.file, item.fields, context.metadata.partitionColumns, context.mode, undefined, {
        filter: item.filter, limit: remaining, signal: context.signal,
      });
      return;
    }
    const positions: number[] = [];
    const filter = item.filter ? {
      ...item.filter, projection: new Set([...item.filter.projection, ...context.trackingFields]),
    } : undefined;
    const fields = [...item.fields, ...context.trackingFields.filter((field) => !item.fields.includes(field))];
    const unmappedFields = new Set(context.trackingFields);
    const defaults = rowTrackingDefaults(item.file);
    for await (const batch of readDataBatches(this._storage, item.file, fields, context.metadata.partitionColumns,
      context.mode, undefined, {
        filter, limit: remaining, onPhysicalRow: (position) => positions.push(position), unmappedFields, signal: context.signal,
      })) {
      yield rowsWithTracking(batch, positions, item.file, context, defaults);
      positions.length = 0;
    }
  }

  /** @internal */
  protected async *_readCollectedScanBatches(
    files: Iterable<ScanItem, void, unknown>, context: ScanContext<RowType>,
  ): AsyncGenerator<Row[], void, unknown> {
    const pending: ScanItem[] = [];
    const flush = async (): Promise<Row[][][]> => Promise.all(pending.map(async (item) => {
      const batches: Row[][] = [];
      for await (const batch of this._readScanItem(item, context)) {batches.push(batch);}
      return batches;
    }));
    const maxPendingBytes = 2 * 1024 * 1024;
    let pendingBytes = 0;
    for (const item of files) {
      const size = Number(item.file.size);
      const bytes = size > 0 ? size : maxPendingBytes;
      if (pending.length >= 2 && pendingBytes + bytes > maxPendingBytes) {
        for (const batches of await flush()) {yield* batches;}
        pending.length = 0;
        pendingBytes = 0;
      }
      pending.push(item);
      pendingBytes += bytes;
      if (pending.length < 4 && (pending.length < 2 || pendingBytes < maxPendingBytes)) {continue;}
      for (const batches of await flush()) {yield* batches;}
      pending.length = 0;
      pendingBytes = 0;
    }
    if (pending.length) {for (const batches of await flush()) {yield* batches;}}
  }

  /** @internal */
  protected *_selectScanRows(
    batch: Row[], item: ScanItem, context: ScanContext<RowType>, returned: number, batchSize: number,
  ): Generator<Row[], void, unknown> {
    const callback = requireDefined(context.callback);
    const project = context.columns && item.fields !== context.projected;
    // A streamed batch can span several Parquet batches and files. Stop at
    // the next consumer boundary so callbacks never run ahead of demand.
    let capacity = batchSize - (returned % batchSize);
    let selected: Row[] = [];
    for (const row of batch) {
      const matches = callback(schemaBackedReadRow<RowType>(row, context.callbackHasVariant));
      throwIfAborted(context.signal);
      if (!matches) {continue;}
      selected.push(project ? projectScanRow(row, context.projected, context.tracking) : row);
      if (++returned === context.limit) {break;}
      if (selected.length === capacity) {
        yield selected;
        selected = [];
        capacity = batchSize;
      }
    }
    if (selected.length) {yield selected;}
  }

  /** @internal */
  protected async *_scanSequentially(
    files: Iterable<ScanItem, void, unknown>, context: ScanContext<RowType>, callbackBatchSize = 1,
  ): AsyncGenerator<Row[], void, unknown> {
    // Keep per-match progress and cancellation points for observed scans.
    const batchSize = context.onProgress || context.signal ? 1 : callbackBatchSize;
    let returned = 0;
    let filesProcessed = 0;
    let rowsProcessed = 0;
    const progress = () => {
      context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed,
        ...(context.totalFiles === undefined ? {} : { filesTotal: context.totalFiles }), rowsProcessed });
      throwIfAborted(context.signal);
    };
    for (const item of files) {
      throwIfAborted(context.signal);
      const remaining = (context.limit ?? Infinity) - returned;
      for await (const batch of this._readScanItem(item, context, context.callback ? undefined : remaining)) {
        throwIfAborted(context.signal);
        rowsProcessed += batch.length;
        if (!context.callback) {
          returned += batch.length;
          progress();
          yield batch;
        } else {
          for (const selected of this._selectScanRows(batch, item, context, returned, batchSize)) {
            returned += selected.length;
            progress();
            yield selected;
          }
          progress();
        }
        if (returned === context.limit) {return;}
      }
      filesProcessed++;
      progress();
    }
  }

  /** @internal */
  protected async *_scanBatches(
    options: ReadOptions<RowType> = {}, collect = false,
  ): AsyncGenerator<Row[], void, unknown> {
    const context = await this._prepareScan(options);
    if (!context) {return;}
    const files = this._planScanFiles(context);
    if (context.signal || context.onProgress) {
      const planned = [...files];
      yield* this._scanSequentially(planned, { ...context, totalFiles: planned.length });
      return;
    }
    if (collect && !context.callback && context.limit === undefined) {
      yield* this._readCollectedScanBatches(files, context);
      return;
    }
    yield* this._scanSequentially(files, context, collect ? Infinity : 1);
  }

  scan<const Columns extends ReadSelection<RowType> = undefined>(
    options: ReadOptions<RowType, Columns> & { readonly includeRowTracking: true },
  ): AsyncGenerator<ReadRow<RowType, Columns, true>, void, unknown>;

  scan<const Columns extends ReadSelection<RowType> = undefined>(
    options?: ReadOptions<RowType, Columns> & { readonly includeRowTracking?: false },
  ): AsyncGenerator<ReadRow<RowType, Columns, false>, void, unknown>;

  scan<const Columns extends ReadSelection<RowType> = undefined>(
    options?: ReadOptions<RowType, Columns>,
  ): AsyncGenerator<ReadRow<RowType, Columns, boolean>, void, unknown>;

  async *scan(options?: ReadOptions<RowType>): AsyncGenerator<object, void, unknown> {
    const hasVariant = containsType(this._state.schema, 'variant');
    for await (const batch of this._scanBatches(options)) {
      for (const row of batch) {
        yield schemaBackedReadRow<RowType>(row, hasVariant);
        throwIfAborted(options?.signal);
      }
    }
  }

  scanColumnar<const Columns extends ReadSelection<RowType> = undefined>(
    options: ColumnarScanOptions<RowType, Columns> & { readonly includeRowTracking: true },
  ): AsyncGenerator<ReadBatch<RowType, Columns, true>, void, unknown>;

  scanColumnar<const Columns extends ReadSelection<RowType> = undefined>(
    options?: ColumnarScanOptions<RowType, Columns> & { readonly includeRowTracking?: false },
  ): AsyncGenerator<ReadBatch<RowType, Columns, false>, void, unknown>;

  scanColumnar<const Columns extends ReadSelection<RowType> = undefined>(
    options?: ColumnarScanOptions<RowType, Columns>,
  ): AsyncGenerator<ReadBatch<RowType, Columns, boolean>, void, unknown>;

  async *scanColumnar(options: ColumnarScanOptions<RowType> = {}): AsyncGenerator<{
    readonly rowCount: number; readonly columns: object;
  }, void, unknown> {
    for await (const batch of this._scanColumnar(options)) {
      yield schemaBackedColumnarResult<RowType>(batch.columns, batch.rowCount);
    }
  }

  private async *_columnRanges(
    options: ReadOptions<RowType>, names: readonly string[], batchSize = Infinity,
  ): AsyncGenerator<ColumnRange, void, unknown> {
    const context = await this._prepareScan(options);
    if (!context) {return;}
    const files = this._planScanFiles(context);
    const planned = context.onProgress ? [...files] : undefined;
    if (context.callback || context.tracking) {
      for await (const rows of this._scanSequentially(planned ?? files, { ...context, totalFiles: planned?.length }, batchSize)) {
        const columns = names.map((name) => ({ name, get: (index: number) => own(rows[index], name) }));
        yield { columns, start: 0, length: rows.length };
      }
      return;
    }
    let filesProcessed = 0;
    let rowsProcessed = 0;
    const progress = () => context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed,
      ...(planned ? { filesTotal: planned.length } : {}), rowsProcessed });
    const limit = context.limit ?? Infinity;
    for (const item of planned ?? files) {
      throwIfAborted(context.signal);
      const ranges = readColumnRanges(this._storage, item.file, item.fields, context.metadata.partitionColumns, context.mode,
        { filter: item.filter, signal: context.signal, limit: limit - rowsProcessed });
      for await (const range of ranges) {
        rowsProcessed += range.length;
        progress();
        throwIfAborted(context.signal);
        yield range;
        if (rowsProcessed === limit) {return;}
      }
      filesProcessed++;
      progress();
      throwIfAborted(context.signal);
    }
  }

  private _columnNames(options: ReadOptions<RowType>): string[] {
    const names = [...(options.columns ?? this._state.schema.fields.map(({ name }) => name))];
    if (options.includeRowTracking) {names.push('_metadata');}
    return names;
  }

  private async *_scanColumnar(
    { batchSize = 4096, ...options }: ColumnarScanOptions<RowType>, format: ColumnarFormat = 'javascript',
  ): AsyncGenerator<{
    columns: Record<string, ArrayLike<unknown>>; rowCount: number;
  }, void, unknown> {
    if (!Number.isSafeInteger(batchSize) || batchSize < 1) {
      throw new DeltaError('INVALID_ARGUMENT', 'Columnar batch size must be a positive safe integer');
    }
    const names = this._columnNames(options);
    const empty = () => new ColumnarResultBuilder(names, this._state.schema.fields, batchSize, format);
    let columns = empty();
    let count = 0;
    for await (const range of this._columnRanges(options, names, batchSize)) {
      let start = range.start;
      const end = start + range.length;
      while (start < end) {
        throwIfAborted(options.signal);
        const take = Math.min(batchSize - count, end - start);
        columns.appendRange(range, start, take);
        start += take;
        count += take;
        if (count === batchSize) {
          yield { columns: columns.finish(), rowCount: count };
          throwIfAborted(options.signal);
          columns = empty();
          count = 0;
        }
      }
    }
    if (count) {
      yield { columns: columns.finish(), rowCount: count };
      throwIfAborted(options.signal);
    }
  }

  /** Scan bounded Apache Arrow RecordBatches with the same projection and filters as `scan()`. */
  async *scanArrow(options: ColumnarScanOptions<RowType> = {}): AsyncGenerator<ArrowBatch, void, unknown> {
    const names = [...(options.columns ?? this._state.schema.fields.map(({ name }) => name))];
    const fields = names.map((name) => {
      const field = this._state.schema.fields.find((candidate) => candidate.name === name);
      if (!field) {throw new DeltaError('INVALID_ARGUMENT', `Unknown Delta column: ${name}`);}
      return field;
    });
    if (options.includeRowTracking) {
      fields.push({
        name: '_metadata',
        type: {
          type: 'struct',
          fields: [
            { name: 'row_id', type: 'long', nullable: false, metadata: {} },
            { name: 'row_commit_version', type: 'long', nullable: false, metadata: {} },
          ],
        },
        nullable: false,
        metadata: {},
      });
    }
    for await (const columnar of this._scanColumnar(options, 'arrow')) {
      const columns = Object.fromEntries(fields.map(({ name }) => [name, Array.from(requireDefined(columnar.columns[name]))]));
      yield columnarToArrowBatch(fields, columnar.rowCount, columns);
    }
  }

  read<const Columns extends ReadSelection<RowType> = undefined>(
    options: ReadOptions<RowType, Columns> & { readonly includeRowTracking: true },
  ): Promise<Array<ReadRow<RowType, Columns, true>>>;

  read<const Columns extends ReadSelection<RowType> = undefined>(
    options?: ReadOptions<RowType, Columns> & { readonly includeRowTracking?: false },
  ): Promise<Array<ReadRow<RowType, Columns, false>>>;

  read<const Columns extends ReadSelection<RowType> = undefined>(
    options?: ReadOptions<RowType, Columns>,
  ): Promise<Array<ReadRow<RowType, Columns, boolean>>>;

  async read(options?: ReadOptions<RowType>): Promise<object[]> {
    const hasVariant = containsType(this._state.schema, 'variant');
    const rows: RowType[] = [];
    for await (const batch of this._scanBatches(options, true)) {
      for (const row of batch) {rows.push(schemaBackedReadRow<RowType>(row, hasVariant));}
    }
    return rows;
  }

  readColumnar<const Columns extends ReadSelection<RowType> = undefined>(
    options: ReadOptions<RowType, Columns> & { readonly includeRowTracking: true },
  ): Promise<ReadBatch<RowType, Columns, true>>;

  readColumnar<const Columns extends ReadSelection<RowType> = undefined>(
    options?: ReadOptions<RowType, Columns> & { readonly includeRowTracking?: false },
  ): Promise<ReadBatch<RowType, Columns, false>>;

  readColumnar<const Columns extends ReadSelection<RowType> = undefined>(
    options?: ReadOptions<RowType, Columns>,
  ): Promise<ReadBatch<RowType, Columns, boolean>>;

  async readColumnar(options: ReadOptions<RowType> = {}): Promise<{ readonly rowCount: number; readonly columns: object }> {
    const names = this._columnNames(options);
    const columns = new ColumnarResultBuilder(names, this._state.schema.fields);
    let rowCount = 0;
    for await (const range of this._columnRanges(options, names)) {
      throwIfAborted(options.signal);
      columns.appendRange(range);
      rowCount += range.length;
    }
    return { columns: columns.finish(), rowCount };
  }

async history(options: HistoryOptions = {}): Promise<(CommitInfo & { version: bigint })[]> {
    if (options === null || typeof options !== 'object') {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta history options');}
    const { limit = Infinity } = options;
    if (limit !== Infinity && (!Number.isSafeInteger(limit) || limit < 0)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta history limit');}
    await assertSnapshotIdentity(this._storage, this._state);
    if (limit === 0) {return [];}
    const clock = inCommitTimestampStart(this._state);
    const index = await listLog(this._storage, undefined, clock?.version !== 0n);
    const versions = [...index.commits.keys()].filter((version) => version <= this.version)
      .sort((a, b) => a > b ? -1 : 1).slice(0, limit);
    const { recentCommits } = this._state;
    const loaded = new Map<bigint, CommitInfo>();
    for await (const batch of readCommitBatches(this._storage, versions.filter((version) => !recentCommits.has(version)))) {
      for (const { version, actions } of batch) {loaded.set(version, actions.find((action) => action.commitInfo)?.commitInfo ?? {});}
    }
    const history = versions.map((version) => ({ ...structuredClone(recentCommits.get(version) ?? loaded.get(version)), version }));
    const commitInfo = new Map(recentCommits);
    for (const [version, info] of loaded) {commitInfo.set(version, info);}
    // Only legacy modification times depend on earlier entries in the log.
    const oldest = versions.at(-1);
    if (oldest === undefined) {return [];}
    const commits = clock && oldest >= clock.version
      ? new Map(versions.map(version => [version, requireDefined(index.commits.get(version))]))
      : new Map([...index.commits].filter(([version]) => version <= this.version));
    const timestamps = await commitTimestamps(this._storage, { ...index, commits }, this._state, commitInfo);
    for (let index = 0; index < history.length; index++) {
      const commit = requireDefined(history[index]);
      if (commit.timestamp === undefined && !clock) {continue;}
      const timestamp = timestamps.get(commit.version);
      if (timestamp !== undefined) {history[index] = { ...commit, timestamp };}
    }
    return history;
  }
}
