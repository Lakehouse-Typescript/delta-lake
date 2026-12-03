import { DeltaError, requireDefined } from './errors.js';
import { commitTimestamps, listLog, readCommitBatches } from './log.js';
import { readDataBatches, readFlatColumns } from './parquet.js';
import { bindPredicate } from './predicate.js';
import { compile } from './expression-parser.js';
import { columnMapping, inCommitTimestampsEnabled, type AddFile, type CommitInfo, type Metadata, type Protocol } from './protocol.js';
import { own, parsePartition, setRowValue, type DeltaField, type DeltaSchema, type Row } from './schema.js';
import { requireColumns, rowTrackingProperties, rowTrackingFields, materializedTrackingFields, trackingNonNegativeLong, defaultRowId, validateRowIdHighWaterMark } from './table-support.js';
import type { ReadOptions, RowPredicate, RowWithTracking } from './table.js';
import { DeltaTableOperations } from './table-operations.js';
import { throwIfAborted } from './progress.js';

type BoundReadPredicate = ReturnType<typeof bindPredicate>;
type ReadTracking = ReturnType<typeof rowTrackingFields> | undefined;
export interface ColumnarReadResult<RowType extends Row = Row> {
  readonly columns: Partial<{ readonly [Key in keyof RowType]: readonly RowType[Key][] }>;
  readonly length: number;
}

type ScanFilter = {
  readonly projection: Set<DeltaField>;
  readonly nullOnly: Set<DeltaField>;
  readonly nullColumn: string | undefined;
  readonly bindColumns: BoundReadPredicate['bindColumns'];
};

interface ScanContext {
  readonly schema: DeltaSchema;
  readonly metadata: Metadata;
  readonly protocol: Protocol;
  readonly snapshotVersion: bigint;
  readonly tracking: ReadTracking;
  readonly trackingFields: DeltaField[];
  readonly projected: readonly DeltaField[];
  readonly filteredFields: readonly DeltaField[];
  readonly callback: RowPredicate | undefined;
  readonly bound: BoundReadPredicate | undefined;
  readonly partitions: Set<string>;
  readonly filter: ScanFilter | undefined;
  readonly mode: ReturnType<typeof columnMapping>;
  readonly columns: readonly string[] | undefined;
  readonly limit: number | undefined;
  readonly signal: AbortSignal | undefined;
  readonly onProgress: ReadOptions['onProgress'];
  readonly totalFiles: number | undefined;
}

interface ScanItem {
  readonly file: AddFile;
  readonly fields: readonly DeltaField[];
  readonly filter: ScanFilter | undefined;
}

function schemaBackedReadRow<RowType extends Row>(row: Row): RowType {
  return row as RowType;
}

function schemaBackedReadRows<RowType extends Row>(rows: readonly Row[]): RowType[] {
  return rows as RowType[];
}

function schemaBackedColumnarResult<RowType extends Row>(
  columns: Record<string, unknown[]>, length: number,
): ColumnarReadResult<RowType> {
  return { columns, length } as ColumnarReadResult<RowType>;
}

function partitionColumnValues(item: ScanItem, context: ScanContext): Map<DeltaField, unknown> {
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
  columns: Record<string, unknown[]>,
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
      requireDefined(columns[field.name]).push(value);
    }
  }
  return { rowsRead: length, rowsSelected };
}

function rowsWithTracking(
  batch: Row[], positions: number[], file: AddFile, context: ScanContext,
  baseRowId: bigint | undefined, defaultCommitVersion: bigint | undefined,
): Row[] {
  const tracking = requireDefined(context.tracking);
  if (positions.length !== batch.length) {throw new DeltaError('INVALID_METADATA', 'Delta row tracking could not match rows to physical positions');}
  return batch.map((source, index) => {
    const position = requireDefined(positions[index]);
    const materializedId = tracking.id ? trackingNonNegativeLong(own(source, tracking.id.name), 'materialized row ID') : undefined;
    const materializedVersion = tracking.commitVersion
      ? trackingNonNegativeLong(own(source, tracking.commitVersion.name), 'materialized row commit version') : undefined;
    const rowId = materializedId ?? defaultRowId(baseRowId, position);
    const rowCommitVersion = materializedVersion ?? defaultCommitVersion;
    if (rowId === undefined || rowCommitVersion === undefined) {
      throw new DeltaError('INVALID_METADATA', `Delta row tracking metadata is missing for ${file.path}`);
    }
    if (rowCommitVersion > context.snapshotVersion) {
      throw new DeltaError('INVALID_METADATA', `Delta row commit version exceeds the snapshot version for ${file.path}`);
    }
    const row = { ...source };
    if (tracking.id) {delete row[tracking.id.name];}
    if (tracking.commitVersion) {delete row[tracking.commitVersion.name];}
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

export abstract class DeltaTableRead<Self extends DeltaTableRead<Self, RowType>, RowType extends Row = Row> extends DeltaTableOperations<Self> {
protected async _prepareScan({ columns, where, limit, includeRowTracking = false, signal, onProgress }: ReadOptions = {}): Promise<ScanContext | undefined> {
    throwIfAborted(signal);
    if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta row limit');}
    const { schema, protocol, metadata } = this._state;
    const tracking = includeRowTracking ? this._checkScanTracking(protocol, metadata, schema) : undefined;
    const trackingFields = materializedTrackingFields(tracking);
    const projected = requireColumns(schema, columns);
    let callback = typeof where === 'function' ? where : undefined;
    let sqlReferences: ReadonlySet<string> | undefined;
    let bound = where && typeof where === 'object' ? bindPredicate(where, schema) : undefined;
    if (typeof where === 'string') {
      const compiled = compile(where, schema, 'read filter');
      const { expression } = compiled;
      sqlReferences = compiled.references;
      if (expression.type !== 'boolean' && expression.type !== 'null') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Boolean SQL filter');}
      callback = (row) => expression.read(row) === true;
      if (compiled.predicate) {
        try {
          bound = bindPredicate(compiled.predicate, schema);
          callback = undefined;
        } catch {
          // Keep SQL evaluation for expressions whose literals cannot bind to the Delta column type.
        }
      }
    }
    let filteredFields = projected;
    if (callback) {
      filteredFields = sqlReferences
        ? [...new Set([...projected, ...schema.fields.filter(({ name }) => sqlReferences?.has(name))])]
        : schema.fields;
    }
    else if (bound) {filteredFields = [...new Set([...projected, ...bound.fields])];}
    const filter = bound ? {
      projection: new Set(projected),
      nullOnly: new Set([...bound.fields].filter((field) => !bound.valueFields.has(field) && !projected.includes(field))),
      nullColumn: typeof where === 'object' && where?.op === 'is-null' ? where.column : undefined,
      bindColumns: bound.bindColumns,
    } : undefined;
    if (limit === 0) {return;}
    if (tracking) {await validateRowIdHighWaterMark(this._storage, this._state, true);}
    return {
      schema, protocol, metadata, snapshotVersion: this._state.version, tracking, trackingFields, projected,
      filteredFields, callback, bound, partitions: new Set(metadata.partitionColumns), filter,
      mode: columnMapping(protocol, metadata), columns, limit, signal, onProgress, totalFiles: undefined,
    };
  }

  protected _checkScanTracking(protocol: Protocol, metadata: Metadata, schema: DeltaSchema): ReadTracking {
    if (!rowTrackingProperties(protocol, metadata).enabled) {
      throw new DeltaError('INVALID_METADATA', 'Delta row tracking metadata requires delta.enableRowTracking to be true');
    }
    return rowTrackingFields(protocol, metadata, schema);
  }

  protected *_planScanFiles(context: ScanContext): Generator<ScanItem, void, unknown> {
    for (const file of this._state.active.values()) {
      const match = context.bound ? context.bound.forFile(file, context.partitions, context.mode) : true;
      if (match === false) {continue;}
      yield { file, fields: context.filteredFields, filter: context.filter };
    }
  }

  protected async *_readScanItem(
    item: ScanItem, context: ScanContext, remaining?: number,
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
    const baseRowId = trackingNonNegativeLong(item.file.baseRowId, 'baseRowId');
    const defaultCommitVersion = trackingNonNegativeLong(item.file.defaultRowCommitVersion, 'defaultRowCommitVersion');
    for await (const batch of readDataBatches(this._storage, item.file, fields, context.metadata.partitionColumns,
      context.mode, undefined, {
        filter, limit: remaining, onPhysicalRow: (position) => positions.push(position), unmappedFields, signal: context.signal,
      })) {
      yield rowsWithTracking(batch, positions, item.file, context, baseRowId, defaultCommitVersion);
      positions.length = 0;
    }
  }

  protected async *_readCollectedScanBatches(
    files: Iterable<ScanItem, void, unknown>, context: ScanContext,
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

  protected *_selectScanRows(
    batch: Row[], item: ScanItem, context: ScanContext, remaining: number,
  ): Generator<{ row: Row; remaining: number }, void, unknown> {
    for (const row of batch) {
      if (!requireDefined(context.callback)(row)) {continue;}
      remaining--;
      yield { row: context.columns && item.fields !== context.projected ? projectScanRow(row, context.projected, context.tracking) : row, remaining };
      if (remaining === 0) {return;}
    }
  }

  protected async *_scanSequentially(
    files: Iterable<ScanItem, void, unknown>, context: ScanContext,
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

  protected async *_scanBatches(options: ReadOptions = {}, collect = false): AsyncGenerator<Iterable<Row, void, unknown>, void, unknown> {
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

scan(options: ReadOptions & { readonly includeRowTracking: true }): AsyncGenerator<RowType & RowWithTracking, void, unknown>;

scan(options?: ReadOptions): AsyncGenerator<RowType, void, unknown>;

async *scan(options?: ReadOptions): AsyncGenerator<RowType, void, unknown> {
    for await (const batch of this._scanBatches(options)) {
      for (const row of batch) {yield schemaBackedReadRow<RowType>(row);}
    }
  }

read(options: ReadOptions & { readonly includeRowTracking: true }): Promise<Array<RowType & RowWithTracking>>;

read(options?: ReadOptions): Promise<RowType[]>;

async read(options?: ReadOptions): Promise<RowType[]> {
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

  readColumnar(options: ReadOptions & { readonly includeRowTracking: true }): Promise<ColumnarReadResult<RowType & RowWithTracking>>;

  readColumnar(options?: ReadOptions): Promise<ColumnarReadResult<RowType>>;

  async readColumnar(options: ReadOptions = {}): Promise<ColumnarReadResult<RowType>> {
    const optimized = await this._readFlatColumnar(options);
    if (optimized) {return optimized;}
    const rows = await this.read(options);
    const names = [...(options.columns ?? this._state.schema.fields.map(({ name }) => name))];
    if (options.includeRowTracking) {names.push('_metadata');}
    const columns: Record<string, unknown[]> = Object.fromEntries(names.map((name) => [name, []]));
    for (const row of rows) {for (const name of names) {requireDefined(columns[name]).push(row[name]);}}
    return schemaBackedColumnarResult<RowType>(columns, rows.length);
  }

  private async _readFlatColumnar(options: ReadOptions): Promise<ColumnarReadResult<RowType> | undefined> {
    if (typeof options.where === 'string' || typeof options.where === 'function' || options.includeRowTracking || options.limit !== undefined) {
      return;
    }
    const context = await this._prepareScan(options);
    if (!context) {
      const names = options.columns ?? this._state.schema.fields.map(({ name }) => name);
      return schemaBackedColumnarResult<RowType>(Object.fromEntries(names.map((name) => [name, []])), 0);
    }
    if (context.mode !== 'none') {return;}
    const files = [...this._planScanFiles(context)];
    if (files.some(({ file }) => file.deletionVector)) {return;}
    const selected = context.projected;
    const columns: Record<string, unknown[]> = Object.fromEntries(selected.map(({ name }) => [name, []]));
    let rowsProcessed = 0;
    let rowsSelected = 0;
    let filesProcessed = 0;
    for (const item of files) {
      throwIfAborted(context.signal);
      const physicalFields = item.fields.filter((field) => !context.partitions.has(field.name));
      if (!physicalFields.length) {return;}
      const groups = await readFlatColumns(this._storage, item.file, physicalFields, context.signal);
      if (!groups) {return;}
      const fieldValues = new Map<DeltaField, ArrayLike<unknown>>();
      const partitionValues = partitionColumnValues(item, context);
      for (const group of groups) {
        throwIfAborted(context.signal);
        const result = appendFlatColumnGroup(group, item, physicalFields, selected, fieldValues, partitionValues, columns);
        if (result === undefined) {return;}
        rowsProcessed += result.rowsRead;
        rowsSelected += result.rowsSelected;
        context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed, filesTotal: files.length, rowsProcessed });
      }
      filesProcessed++;
      context.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed, filesTotal: files.length, rowsProcessed });
    }
    return schemaBackedColumnarResult<RowType>(columns, rowsSelected);
  }

async history(limit = Infinity): Promise<(CommitInfo & { version: bigint })[]> {
    if (limit !== Infinity && (!Number.isSafeInteger(limit) || limit < 0)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta history limit');}
    const index = await listLog(this._storage);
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
