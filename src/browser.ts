import { DeltaError, requireDefined } from './errors.js';
import { listLog, loadLatestSnapshot, loadSnapshot, versionAtTimestamp } from './log.js';
import type { SnapshotState } from './log.js';
import { readDataBatches } from './parquet-batch-read.js';
import { bindPredicate } from './predicate.js';
import type { Predicate } from './predicate.js';
import { compile } from './expression-parser.js';
import { columnMapping, UnsupportedDeltaFeatureError, versionNumber } from './protocol.js';
import type { AddFile } from './protocol.js';
import type { DeltaStorage } from './storage.js';
import type { DeltaField, DeltaSchema, Row } from './schema.js';
import { throwIfAborted } from './progress.js';
import type { ProgressCallback } from './progress.js';

export interface BrowserOpenOptions {
  readonly version?: number | bigint;
  readonly timestamp?: Date | number | string;
}

export type BrowserRowPredicate = (row: Readonly<Row>) => boolean;

export interface BrowserReadOptions {
  readonly columns?: readonly string[];
  readonly where?: BrowserRowPredicate | Predicate | string;
  readonly limit?: number;
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}

type Bound = ReturnType<typeof bindPredicate>;

interface ScanFile {
  readonly file: AddFile;
  readonly fields: readonly DeltaField[];
  readonly filter: {
    readonly projection: Set<DeltaField>;
    readonly nullOnly: Set<DeltaField>;
    readonly nullColumn: string | undefined;
    readonly bindColumns: Bound['bindColumns'];
  } | undefined;
}

interface BrowserScanContext {
  readonly files: readonly ScanFile[];
  readonly projected: readonly DeltaField[];
  readonly callback: BrowserRowPredicate | undefined;
  readonly mapping: ReturnType<typeof columnMapping>;
  readonly metadata: SnapshotState['metadata'];
}

function schemaBackedBrowserRow<RowType extends Row>(row: Row): RowType {
  return row as RowType;
}

function columns(schema: DeltaSchema, names: readonly string[] | undefined): readonly DeltaField[] {
  if (names === undefined) {return schema.fields;}
  if (new Set(names).size !== names.length) {throw new DeltaError('INVALID_OPERATION', 'Delta column projection contains duplicates');}
  return names.map((name) => {
    const field = schema.fields.find((candidate) => candidate.name === name);
    if (!field) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${name}`);}
    return field;
  });
}

function project(row: Row, fields: readonly DeltaField[]): Row {
  const result: Row = {};
  for (const { name } of fields) {
    if (Object.hasOwn(row, name)) {result[name] = row[name];}
  }
  return result;
}

function prepareScan(state: SnapshotState, options: BrowserReadOptions): BrowserScanContext {
  const { schema, metadata, protocol } = state;
  const projected = columns(schema, options.columns);
  let callback: BrowserRowPredicate | undefined = typeof options.where === 'function' ? options.where : undefined;
  if (typeof options.where === 'string') {
    const { expression } = compile(options.where, schema, 'read filter');
    if (expression.type !== 'boolean' && expression.type !== 'null') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Boolean SQL filter');}
    callback = (row) => expression.read(row) === true;
  }
  const bound = options.where && typeof options.where === 'object' ? bindPredicate(options.where, schema) : undefined;
  let filtered = projected;
  if (callback) {filtered = schema.fields;}
  else if (bound) {filtered = [...new Set([...projected, ...bound.fields])];}
  const filter = bound ? {
    projection: new Set(projected),
    nullOnly: new Set([...bound.fields].filter((field) => !bound.valueFields.has(field) && !projected.includes(field))),
    nullColumn: typeof options.where === 'object' && options.where?.op === 'is-null' ? options.where.column : undefined,
    bindColumns: bound.bindColumns,
  } : undefined;
  const partitions = new Set(metadata.partitionColumns);
  const mapping = columnMapping(protocol, metadata);
  const files: ScanFile[] = [];
  for (const file of state.active.values()) {
    const match = bound ? bound.forFile(file, partitions, mapping) : true;
    if (match === false) {continue;}
    files.push({ file, fields: callback || match === undefined ? filtered : projected, filter: match === undefined ? filter : undefined });
  }
  return { files, projected, callback, mapping, metadata };
}

async function* readRows<RowType extends Row>(
  storage: DeltaStorage, context: BrowserScanContext, options: BrowserReadOptions,
): AsyncGenerator<RowType, void, unknown> {
  const total = context.files.length;
  let filesProcessed = 0;
  let rowsProcessed = 0;
  let remaining = options.limit ?? Infinity;
  for (const item of context.files) {
    throwIfAborted(options.signal);
    for await (const batch of readDataBatches(
      storage, item.file, item.fields, context.metadata.partitionColumns, context.mapping, undefined,
      { filter: item.filter, limit: context.callback ? undefined : remaining, signal: options.signal },
    )) {
      throwIfAborted(options.signal);
      rowsProcessed += batch.length;
      for (const row of batch) {
        if (context.callback && !context.callback(row)) {continue;}
        const output = context.callback && options.columns ? project(row, context.projected) : row;
        remaining--;
        options.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed, filesTotal: total, rowsProcessed });
        yield schemaBackedBrowserRow<RowType>(output);
        if (remaining === 0) {return;}
      }
      options.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed, filesTotal: total, rowsProcessed });
    }
    filesProcessed++;
    options.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed, filesTotal: total, rowsProcessed });
  }
}

async function openSnapshot(storage: DeltaStorage, options: BrowserOpenOptions): Promise<SnapshotState> {
  const { version, timestamp } = options;
  if (version !== undefined && timestamp !== undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Specify either a version or a timestamp');}
  if (version === undefined && timestamp === undefined) {return loadLatestSnapshot(storage);}
  const index = await listLog(storage);
  if (timestamp === undefined) {return loadSnapshot(storage, index, versionNumber(requireDefined(version)));}
  const latest = await loadSnapshot(storage, index).catch((error: unknown) => {
    if (!(error instanceof UnsupportedDeltaFeatureError)) {throw error;}
    return undefined;
  });
  const target = await versionAtTimestamp(storage, index, timestamp, latest);
  return target === latest?.version ? requireDefined(latest) : loadSnapshot(storage, index, target);
}

export class BrowserDeltaTable<RowType extends Row = Row> {
  readonly #storage: DeltaStorage;
  readonly #state: SnapshotState;

  private constructor(storage: DeltaStorage, state: SnapshotState) {
    this.#storage = storage;
    this.#state = state;
  }

  static async open(storage: DeltaStorage, options: BrowserOpenOptions = {}): Promise<BrowserDeltaTable> {
    return new BrowserDeltaTable(storage, await openSnapshot(storage, options));
  }

  get version(): bigint {return this.#state.version;}

  get schema(): DeltaSchema {return structuredClone(this.#state.schema);}

  files(): readonly AddFile[] {return structuredClone([...this.#state.active.values()]);}

  async latest(): Promise<BrowserDeltaTable<RowType>> {
    return new BrowserDeltaTable(this.#storage, await loadLatestSnapshot(this.#storage));
  }

  async *scan(options: BrowserReadOptions = {}): AsyncGenerator<RowType, void, unknown> {
    throwIfAborted(options.signal);
    if (options.limit !== undefined && (!Number.isSafeInteger(options.limit) || options.limit < 0)) {
      throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta row limit');
    }
    if (options.limit === 0) {return;}
    yield* readRows<RowType>(this.#storage, prepareScan(this.#state, options), options);
  }

  async read(options: BrowserReadOptions = {}): Promise<RowType[]> {
    const rows: RowType[] = [];
    for await (const row of this.scan(options)) {rows.push(row);}
    return rows;
  }
}

export async function openBrowserTable(storage: DeltaStorage, options: BrowserOpenOptions = {}): Promise<BrowserDeltaTable> {
  return BrowserDeltaTable.open(storage, options);
}

export const openTable = openBrowserTable;

export { HttpStorage } from './http-storage.js';
export type { HttpHeaders, HttpStorageLister, HttpStorageOptions } from './http-storage.js';
export { R2BindingStorage } from './r2-binding-storage.js';
export type { R2BindingObject, R2BindingObjectMetadata, R2BucketBinding, R2BindingStorageOptions } from './r2-binding-storage.js';
export { s, inferSchema } from './schema-builder.js';
export type { DeltaRow, TypedDeltaSchema } from './schema-builder.js';
export type { DeltaStorage, StorageEntry, StorageFile, ByteRange } from './storage.js';
export type { DeltaField, DeltaSchema, DeltaType, Row } from './schema.js';
export type { Predicate } from './predicate.js';
