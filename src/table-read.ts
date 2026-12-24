import { ActiveFiles } from './active-files.js';
import { DeltaError, DeltaVersionError, requireDefined } from './errors.js';
import { requireColumns } from './column-projection.js';
import { commitTimestamps, listLog, readCommit, readCommitBatches } from './log.js';
import { openFlatColumns, readDataBatches } from './parquet.js';
import { prepareRowFilterScan } from './row-filter.js';
import type { RowFilterBinding, RowScanFilter } from './row-filter.js';
import { columnMapping, inCommitTimestampsEnabled, versionNumber, type AddFile, type CommitInfo, type Metadata, type Protocol } from './protocol.js';
import { own, parsePartition, setRowValue, type DeltaField, type DeltaSchema, type Row } from './schema.js';
import { rowTrackingProperties, rowTrackingFields, materializedTrackingFields, rowTrackingDefaults, materializeTrackedRow, validateRowIdHighWaterMark, type RowTrackingDefaults } from './table-support.js';
import type { HistoryOptions, ReadOptions, RowWithTracking } from './table.js';
import type { RowPredicate } from './predicate.js';
import { schemaBackedReadRow } from './read-row.js';
import { DeltaTableOperations } from './table-operations.js';
import { throwIfAborted } from './progress.js';
import type { ColumnarBatch } from './writer.js';
import { decodeOperationMetrics, type OperationMetrics } from './operation-metrics.js';
import { columnarToArrowBatch, type ArrowBatch } from './arrow-exchange.js';
import { ColumnarResultBuilder } from './columnar-result.js';

type BoundReadPredicate = NonNullable<RowFilterBinding['bound']>;
type ReadTracking = ReturnType<typeof rowTrackingFields> | undefined;
export interface ColumnarReadResult<RowType extends object = Row, Columns extends keyof RowType = keyof RowType> extends ColumnarBatch<Pick<RowType, Columns>> {
  readonly columns: { readonly [Key in Columns]: ArrayLike<RowType[Key]> };
}

export type ColumnarScanOptions<RowType extends object = Row> = ReadOptions<RowType> & {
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

function schemaBackedReadRows<RowType extends object>(rows: readonly Row[]): RowType[] {
  return rows.map((row) => schemaBackedReadRow<RowType>(row));
}

function schemaBackedColumnarResult<RowType extends object, Columns extends keyof RowType = keyof RowType>(
  columns: Record<string, ArrayLike<unknown>>, rowCount: number,
): ColumnarReadResult<RowType, Columns> {
  return { columns, rowCount } as ColumnarReadResult<RowType, Columns>;
}

function partitionColumnValues<RowType extends object>(item: ScanItem, context: ScanContext<RowType>): Map<DeltaField, unknown> {
  const values = new Map<DeltaField, unknown>();
  for (const field of item.fields) {
    if (!context.partitions.has(field.name)) {continue;}
    const value = item.file.partitionValues[field.name];
    if (!Object.hasOwn(item.file.partitionValues, field.name) || value === undefined) {
      throw new DeltaError('CORRUPT_DATA', `Missing Delta partition value for ${field.name}`);
    }
    values.set(field, parsePartition(value, field));
  }
  return values;
}

function appendFlatColumnGroup(
  group: ArrayLike<unknown>[], item: ScanItem, physicalFields: readonly DeltaField[], selected: readonly DeltaField[],
  fieldValues: Map<DeltaField, ArrayLike<unknown>>, partitionValues: Map<DeltaField, unknown>,
  columns: ColumnarResultBuilder,
): { readonly rowsRead: number; readonly rowsSelected: number } | undefined {
  if (group.length !== physicalFields.length) {return;}
  const length = requireDefined(group[0]).length;
  if (group.some((values) => values.length !== length)) {return;}
  physicalFields.forEach((field, index) => fieldValues.set(field, requireDefined(group[index])));
  const select = item.filter?.bindColumns((field) => {
    const values = fieldValues.get(field);
    if (values) {return (index) => values[index];}
    if (partitionValues.has(field)) {const value = partitionValues.get(field); return () => value;}
    return () => undefined;
  });
  let rowsSelected = 0;
  for (let rowIndex = 0; rowIndex < length; rowIndex++) {
    if (select && select(rowIndex) !== true) {continue;}
    rowsSelected++;
    for (const field of selected) {
      const values = fieldValues.get(field);
      const value = values ? values[rowIndex] : partitionValues.get(field);
      columns.append(field.name, value);
    }
  }
  return { rowsRead: length, rowsSelected };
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
    const info = this._state.recentCommits.get(selected)
      ?? (await readCommit(this._storage, selected)).find((action) => action.commitInfo)?.commitInfo;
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
      yield { file, fields: context.filteredFields, filter: context.filter };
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
    batch: Row[], item: ScanItem, context: ScanContext<RowType>, remaining: number,
  ): Generator<{ row: Row; remaining: number }, void, unknown> {
    for (const row of batch) {
      if (!requireDefined(context.callback)(schemaBackedReadRow<RowType>(row))) {continue;}
      remaining--;
      yield { row: context.columns && item.fields !== context.projected ? projectScanRow(row, context.projected, context.tracking) : row, remaining };
      if (remaining === 0) {return;}
    }
  }

  /** @internal */
  protected async *_scanSequentially(
    files: Iterable<ScanItem, void, unknown>, context: ScanContext<RowType>,
  ): AsyncGenerator<Iterable<Row, void, unknown>, void, unknown> {
    let remaining = context.limit ?? Infinity;
    let filesProcessed = 0;
    let rowsProcessed = 0;
    for (const item of files) {
      throwIfAborted(context.signal);
      for await (const batch of this._readScanItem(item, context, context.callback ? undefined : remaining)) {
        throwIfAborted(context.signal);
        rowsProcessed += batch.length;
        if (!context.callback) {
          remaining -= batch.length;
          context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed,
            ...(context.totalFiles === undefined ? {} : { filesTotal: context.totalFiles }), rowsProcessed });
          yield batch;
        } else {
          for (const selected of this._selectScanRows(batch, item, context, remaining)) {
            throwIfAborted(context.signal);
            remaining = selected.remaining;
            context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed,
              ...(context.totalFiles === undefined ? {} : { filesTotal: context.totalFiles }), rowsProcessed });
            yield [selected.row];
          }
          context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed,
            ...(context.totalFiles === undefined ? {} : { filesTotal: context.totalFiles }), rowsProcessed });
        }
        if (remaining === 0) {return;}
      }
      filesProcessed++;
      context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed,
        ...(context.totalFiles === undefined ? {} : { filesTotal: context.totalFiles }), rowsProcessed });
    }
  }

  /** @internal */
  protected async *_scanBatches(
    options: ReadOptions<RowType> = {}, collect = false,
  ): AsyncGenerator<Iterable<Row, void, unknown>, void, unknown> {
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
    yield* this._scanSequentially(files, context);
  }

scan<const Columns extends readonly Extract<keyof RowType, string>[]>(
  options: ReadOptions<RowType, Columns> & { readonly columns: Columns; readonly includeRowTracking: true },
): AsyncGenerator<RowWithTracking<Pick<RowType, Columns[number]>>, void, unknown>;

scan<const Columns extends readonly Extract<keyof RowType, string>[]>(
  options: ReadOptions<RowType, Columns> & { readonly columns: Columns },
): AsyncGenerator<Pick<RowType, Columns[number]>, void, unknown>;

scan(options: ReadOptions<RowType> & { readonly includeRowTracking: true }): AsyncGenerator<RowWithTracking<RowType>, void, unknown>;

scan(options?: ReadOptions<RowType>): AsyncGenerator<RowType, void, unknown>;

async *scan(options?: ReadOptions<RowType>): AsyncGenerator<object, void, unknown> {
    for await (const batch of this._scanBatches(options)) {
      for (const row of batch) {yield schemaBackedReadRow<RowType>(row);}
    }
  }

  scanColumnar<const Columns extends readonly Extract<keyof RowType, string>[]>(
    options: ReadOptions<RowType, Columns> & { readonly columns: Columns; readonly includeRowTracking: true; readonly batchSize?: number },
  ): AsyncGenerator<ColumnarReadResult<RowWithTracking<Pick<RowType, Columns[number]>>>, void, unknown>;

  scanColumnar<const Columns extends readonly Extract<keyof RowType, string>[]>(
    options: ReadOptions<RowType, Columns> & { readonly columns: Columns; readonly batchSize?: number },
  ): AsyncGenerator<ColumnarReadResult<Pick<RowType, Columns[number]>>, void, unknown>;

  scanColumnar(options: ColumnarScanOptions<RowType> & { readonly includeRowTracking: true }): AsyncGenerator<ColumnarReadResult<RowWithTracking<RowType>>, void, unknown>;
  scanColumnar(options?: ColumnarScanOptions<RowType>): AsyncGenerator<ColumnarReadResult<RowType>, void, unknown>;

  async *scanColumnar(options: ColumnarScanOptions<RowType> = {}): AsyncGenerator<ColumnarReadResult<RowType>, void, unknown> {
    for await (const batch of this._scanColumnar(options)) {
      yield schemaBackedColumnarResult<RowType>(batch.columns, batch.rowCount);
    }
  }

  private async *_scanColumnar({ batchSize = 4096, ...options }: ColumnarScanOptions<RowType>): AsyncGenerator<{
    columns: Record<string, ArrayLike<unknown>>; rowCount: number;
  }, void, unknown> {
    if (!Number.isSafeInteger(batchSize) || batchSize < 1) {throw new DeltaError('INVALID_ARGUMENT', 'Columnar batch size must be a positive safe integer');}
    const names = [...(options.columns ?? this._state.schema.fields.map(({ name }) => name))];
    if (options.includeRowTracking) {names.push('_metadata');}
    const empty = () => new ColumnarResultBuilder(names, this._state.schema.fields, batchSize);
    let columns = empty();
    let count = 0;
    for await (const batch of this._scanBatches(options)) {
      for (const row of batch) {
        throwIfAborted(options.signal);
        for (const name of names) {columns.append(name, own(row, name));}
        if (++count === batchSize) {
          yield { columns: columns.finish(), rowCount: count };
          columns = empty();
          count = 0;
        }
      }
    }
    if (count) {yield { columns: columns.finish(), rowCount: count };}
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
    for await (const columnar of this._scanColumnar(options)) {
      const columns = Object.fromEntries(fields.map(({ name }) => [name, Array.from(requireDefined(columnar.columns[name]))]));
      yield columnarToArrowBatch(fields, columnar.rowCount, columns);
    }
  }

read<const Columns extends readonly Extract<keyof RowType, string>[]>(
  options: ReadOptions<RowType, Columns> & { readonly columns: Columns; readonly includeRowTracking: true },
): Promise<Array<RowWithTracking<Pick<RowType, Columns[number]>>>>;

read<const Columns extends readonly Extract<keyof RowType, string>[]>(
  options: ReadOptions<RowType, Columns> & { readonly columns: Columns },
): Promise<Array<Pick<RowType, Columns[number]>>>;

read(options: ReadOptions<RowType> & { readonly includeRowTracking: true }): Promise<Array<RowWithTracking<RowType>>>;

read(options?: ReadOptions<RowType>): Promise<RowType[]>;

async read(options?: ReadOptions<RowType>): Promise<object[]> {
    const batches: Row[][] = [];
    let count = 0;
    for await (const batch of this._scanBatches(options, true)) {
      const concrete: Row[] = Array.from(batch);
      batches.push(concrete);
      count += concrete.length;
    }
    if (batches.length <= 1) {return schemaBackedReadRows<RowType>(batches[0] ?? []);}
    const rows = new Array<Row>(count);
    let offset = 0;
    for (const batch of batches) {
      for (let index = 0; index < batch.length; index++) {rows[offset++] = requireDefined(batch[index]);}
    }
    return schemaBackedReadRows<RowType>(rows);
  }

  readColumnar<const Columns extends readonly Extract<keyof RowType, string>[]>(
    options: ReadOptions<RowType, Columns> & { readonly columns: Columns; readonly includeRowTracking: true },
  ): Promise<ColumnarReadResult<RowWithTracking<Pick<RowType, Columns[number]>>>>;

  readColumnar<const Columns extends readonly Extract<keyof RowType, string>[]>(
    options: ReadOptions<RowType, Columns> & { readonly columns: Columns },
  ): Promise<ColumnarReadResult<Pick<RowType, Columns[number]>>>;

  readColumnar(options: ReadOptions<RowType> & { readonly includeRowTracking: true }): Promise<ColumnarReadResult<RowWithTracking<RowType>>>;

  readColumnar(options?: ReadOptions<RowType>): Promise<ColumnarReadResult<RowType>>;

  async readColumnar(options: ReadOptions<RowType> = {}): Promise<{ readonly rowCount: number; readonly columns: object }> {
    const optimized = await this._readFlatColumnar(options);
    if (optimized) {return optimized;}
    const names: string[] = [...(options.columns ?? this._state.schema.fields.map(({ name }) => name))];
    if (options.includeRowTracking) {names.push('_metadata');}
    const columns = new ColumnarResultBuilder(names, this._state.schema.fields);
    let count = 0;
    for await (const batch of this._scanBatches(options)) {
      for (const row of batch) {
        for (const name of names) {columns.append(name, own(row, name));}
        count++;
      }
    }
    return schemaBackedColumnarResult<RowType>(columns.finish(), count);
  }

  private async _readFlatColumnar(options: ReadOptions<RowType>): Promise<ColumnarReadResult<RowType> | undefined> {
    if (typeof options.where === 'string' || typeof options.where === 'function' || options.includeRowTracking || options.limit !== undefined) {
      return;
    }
    const context = await this._prepareScan(options);
    if (!context) {
      const names = options.columns ?? this._state.schema.fields.map(({ name }) => name);
      return schemaBackedColumnarResult<RowType>(new ColumnarResultBuilder(names, this._state.schema.fields).finish(), 0);
    }
    if (context.mode !== 'none') {return;}
    const files = [...this._planScanFiles(context)];
    if (files.some(({ file }) => file.deletionVector)) {return;}
    const selected = context.projected;
    const columns = new ColumnarResultBuilder(selected.map(({ name }) => name), selected);
    let rowsProcessed = 0;
    let rowsSelected = 0;
    let filesProcessed = 0;
    for (const item of files) {
      throwIfAborted(context.signal);
      const physicalFields = item.fields.filter((field) => !context.partitions.has(field.name));
      if (!physicalFields.length) {return;}
      const groups = await openFlatColumns(this._storage, item.file, physicalFields, context.signal);
      if (!groups) {return;}
      const fieldValues = new Map<DeltaField, ArrayLike<unknown>>();
      const partitionValues = partitionColumnValues(item, context);
      for await (const group of groups) {
        throwIfAborted(context.signal);
        if (!group) {return;}
        const result = appendFlatColumnGroup(group, item, physicalFields, selected, fieldValues, partitionValues, columns);
        if (result === undefined) {return;}
        rowsProcessed += result.rowsRead;
        rowsSelected += result.rowsSelected;
        context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed, filesTotal: files.length, rowsProcessed });
      }
      filesProcessed++;
      context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed, filesTotal: files.length, rowsProcessed });
    }
    return schemaBackedColumnarResult<RowType>(columns.finish(), rowsSelected);
  }

async history(options: HistoryOptions = {}): Promise<(CommitInfo & { version: bigint })[]> {
    if (options === null || typeof options !== 'object') {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta history options');}
    const { limit = Infinity } = options;
    if (limit !== Infinity && (!Number.isSafeInteger(limit) || limit < 0)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta history limit');}
    const index = await listLog(this._storage, undefined, true);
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
    const historyIndex = {
      ...index,
      commits: new Map([...index.commits].filter(([version]) => version <= this.version)),
    };
    const timestamps = await commitTimestamps(this._storage, historyIndex, this._state, commitInfo);
    const hasInCommitTimestamps = inCommitTimestampsEnabled(this._state.protocol, this._state.metadata);
    for (let index = 0; index < history.length; index++) {
      const commit = requireDefined(history[index]);
      if (commit.timestamp === undefined && !hasInCommitTimestamps) {continue;}
      const timestamp = timestamps.get(commit.version);
      if (timestamp !== undefined) {history[index] = { ...commit, timestamp };}
    }
    return history;
  }
}
