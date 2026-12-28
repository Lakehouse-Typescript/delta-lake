import { DeltaError } from './errors.js';
import { loadLatestSnapshot, loadOpenSnapshot } from './log.js';
import type { SnapshotOptions, SnapshotState } from './log.js';
import { readDataBatches } from './parquet-batch-read.js';
import { requireColumns } from './column-projection.js';
import { prepareRowFilterScan } from './row-filter.js';
import type { RowScanFilter } from './row-filter.js';
import type { RowPredicate } from './predicate.js';
import { columnMapping } from './protocol.js';
import type { AddFile } from './protocol.js';
import type { DeltaStorage } from './storage.js';
import { containsType, setRowValue, type DeltaField, type DeltaSchema, type Row } from './schema.js';
import type { DeltaRow } from './schema-builder.js';
import { assertSnapshotSchema } from './schema-compatibility.js';
import { throwIfAborted } from './progress.js';
import { schemaBackedReadRow } from './read-row.js';
import type { ReadColumnName, ReadOptionsBase } from './read-options.js';

export interface BrowserOpenOptions<Schema extends DeltaSchema = DeltaSchema> extends SnapshotOptions {
  readonly schema?: Schema;
}

export type BrowserRowPredicate<RowType extends object = Row> = RowPredicate<RowType>;

export interface BrowserReadOptions<
  RowType extends object = Row,
  Columns extends readonly ReadColumnName<RowType>[] = readonly ReadColumnName<RowType>[],
> extends ReadOptionsBase<RowType, Columns> {}

interface ScanFile {
  readonly file: AddFile;
  readonly fields: readonly DeltaField[];
  readonly filter: RowScanFilter | undefined;
}

interface BrowserScanContext<RowType extends object = Row> {
  readonly files: readonly ScanFile[];
  readonly projected: readonly DeltaField[];
  readonly callback: BrowserRowPredicate<RowType> | undefined;
  readonly hasVariant: boolean;
  readonly mapping: ReturnType<typeof columnMapping>;
  readonly metadata: SnapshotState['metadata'];
}

function project(row: Row, fields: readonly DeltaField[]): Row {
  const result: Row = {};
  for (const { name } of fields) {
    if (Object.hasOwn(row, name)) {setRowValue(result, name, row[name]);}
  }
  return result;
}

function prepareScan<RowType extends object>(state: SnapshotState, options: BrowserReadOptions<RowType>): BrowserScanContext<RowType> | undefined {
  throwIfAborted(options.signal);
  if (options.limit !== undefined && (!Number.isSafeInteger(options.limit) || options.limit < 0)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta row limit');
  }
  const { schema, metadata, protocol } = state;
  const projected = requireColumns(schema, options.columns);
  const { callback, bound, filteredFields, filter } = prepareRowFilterScan(
    options.where, schema, projected, 'read filter', options.timeZone,
  );
  if (options.limit === 0) {return;}
  const partitions = new Set(metadata.partitionColumns);
  const mapping = columnMapping(protocol, metadata);
  const files: ScanFile[] = [];
  for (const file of state.active.values()) {
    const match = bound ? bound.forFile(file, partitions, mapping) : true;
    if (match === false) {continue;}
    files.push({ file, fields: callback || match === undefined ? filteredFields : projected, filter: match === undefined ? filter : undefined });
  }
  return { files, projected, callback, mapping, metadata, hasVariant: containsType(schema, 'variant') };
}

async function* readBatches<RowType extends object>(
  storage: DeltaStorage, context: BrowserScanContext<RowType>, options: BrowserReadOptions<RowType>,
): AsyncGenerator<Generator<RowType, void, unknown>, void, unknown> {
  const total = context.files.length;
  let filesProcessed = 0;
  let rowsProcessed = 0;
  let remaining = options.limit ?? Infinity;
  const progress = () => {
    options.onProgress?.({ operation: 'read', phase: 'reading', filesProcessed, filesTotal: total, rowsProcessed });
    throwIfAborted(options.signal);
  };
  // Evaluate lazily within each decoded batch. scan() can pause at any row,
  // while read() can consume the whole batch without awaiting each match.
  function* select(batch: Row[]): Generator<RowType, void, unknown> {
    throwIfAborted(options.signal);
    for (const row of batch) {
      const matches = !context.callback || context.callback(schemaBackedReadRow<RowType>(row, context.hasVariant));
      throwIfAborted(options.signal);
      if (!matches) {continue;}
      const output = context.callback && options.columns ? project(row, context.projected) : row;
      remaining--;
      progress();
      yield schemaBackedReadRow<RowType>(output, context.hasVariant);
      throwIfAborted(options.signal);
      if (remaining === 0) {return;}
    }
  }
  for (const item of context.files) {
    throwIfAborted(options.signal);
    for await (const batch of readDataBatches(
      storage, item.file, item.fields, context.metadata.partitionColumns, context.mapping, undefined,
      { filter: item.filter, limit: context.callback ? undefined : remaining, signal: options.signal },
    )) {
      throwIfAborted(options.signal);
      rowsProcessed += batch.length;
      yield select(batch);
      if (remaining === 0) {return;}
      progress();
    }
    filesProcessed++;
    progress();
  }
}

export class BrowserDeltaTable<RowType extends object = Row> {
  readonly #storage: DeltaStorage;
  readonly #state: SnapshotState;

  private constructor(storage: DeltaStorage, state: SnapshotState) {
    this.#storage = storage;
    this.#state = state;
  }

  static open<const Schema extends DeltaSchema>(
    storage: DeltaStorage, options: BrowserOpenOptions<Schema> & { readonly schema: Schema },
  ): Promise<BrowserDeltaTable<DeltaRow<Schema>>>;
  static open<RowType extends object = Row>(
    storage: DeltaStorage, options?: BrowserOpenOptions & { readonly schema?: undefined },
  ): Promise<BrowserDeltaTable<RowType>>;
  static open(storage: DeltaStorage, options: BrowserOpenOptions): Promise<BrowserDeltaTable>;
  static async open(storage: DeltaStorage, options: BrowserOpenOptions = {}): Promise<object> {
    const state = await loadOpenSnapshot(storage, options);
    if (options.schema !== undefined) {assertSnapshotSchema(state.schema, options.schema);}
    return new BrowserDeltaTable(storage, state);
  }

  get version(): bigint {return this.#state.version;}

  get schema(): DeltaSchema {return structuredClone(this.#state.schema);}

  files(): readonly AddFile[] {return structuredClone([...this.#state.active.values()]);}

  latest<const Schema extends DeltaSchema>(options: { readonly schema: Schema }): Promise<BrowserDeltaTable<DeltaRow<Schema>>>;
  latest(options?: Pick<BrowserOpenOptions, 'schema'>): Promise<BrowserDeltaTable>;
  async latest({ schema }: Pick<BrowserOpenOptions, 'schema'> = {}): Promise<object> {
    const state = await loadLatestSnapshot(this.#storage, this.#state);
    if (schema !== undefined) {assertSnapshotSchema(state.schema, schema);}
    return new BrowserDeltaTable(this.#storage, state);
  }

  scan<const Columns extends readonly ReadColumnName<RowType>[]>(
    options: BrowserReadOptions<RowType, Columns> & { readonly columns: Columns },
  ): AsyncGenerator<Pick<RowType, Columns[number]>, void, unknown>;

  scan(options?: BrowserReadOptions<RowType>): AsyncGenerator<RowType, void, unknown>;

  async *scan(options: BrowserReadOptions<RowType> = {}): AsyncGenerator<object, void, unknown> {
    const context = prepareScan(this.#state, options);
    if (!context) {return;}
    for await (const batch of readBatches(this.#storage, context, options)) {
      for (const row of batch) {yield row;}
    }
  }

  read<const Columns extends readonly ReadColumnName<RowType>[]>(
    options: BrowserReadOptions<RowType, Columns> & { readonly columns: Columns },
  ): Promise<Array<Pick<RowType, Columns[number]>>>;

  read(options?: BrowserReadOptions<RowType>): Promise<RowType[]>;

  async read(options: BrowserReadOptions<RowType> = {}): Promise<object[]> {
    const rows: RowType[] = [];
    if (options.signal || options.onProgress) {
      for await (const row of this.scan(options)) {rows.push(row);}
      return rows;
    }
    const context = prepareScan(this.#state, options);
    if (!context) {return rows;}
    for await (const batch of readBatches(this.#storage, context, options)) {
      for (const row of batch) {rows.push(row);}
    }
    return rows;
  }
}

export const openTable = BrowserDeltaTable.open;

export { HttpStorage } from './http-storage.js';
export type { HttpHeaders, HttpStorageLister, HttpStorageOptions } from './http-storage.js';
export { R2BindingStorage } from './r2-binding-storage.js';
export type { R2BindingObject, R2BindingObjectMetadata, R2BucketBinding, R2BindingStorageOptions } from './r2-binding-storage.js';
export { s, inferSchema } from './schema-builder.js';
export type { DeltaRow, TypedDeltaSchema, VariantValue } from './schema-builder.js';
export { VARIANT_NULL } from './schema.js';
export type { DeltaStorage, StorageEntry, StorageFile, ByteRange } from './storage.js';
export type { DeltaField, DeltaSchema, DeltaType, Row } from './schema.js';
export type { Predicate, RowFilter } from './predicate.js';
