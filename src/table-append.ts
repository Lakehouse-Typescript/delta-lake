import { validateBatchSource, type BatchSource, type BufferOptions } from './streaming-batches.js';
import { DeltaCommitConflictError, DeltaCommitOutcomeUnknownError, DeltaError } from './errors.js';
import { sameWriteDefinition, stagedWrite, type StagedWrite } from './staged-write.js';
import type { WriteExpressions } from './expressions.js';
import type { SnapshotState } from './log.js';
import type { Action } from './protocol.js';
import { cleanup } from './writer-commit-utils.js';
import { minLong, rowNormalizer, type DeltaSchema, type Row } from './schema.js';
import { captureRows, captureWriteOptions } from './write-input.js';
import type { DeltaWriteRow } from './schema-builder.js';
import { planSourceSchema } from './schema-evolution.js';
import { captureIntegralRows } from './writer-files.js';
import { captureColumnarInput, rowsFromColumns, type ColumnarBatch } from './writer.js';
import { changed, transactionId } from './table-support.js';
import type { DeltaTable, AppendOptions, StreamingAppendOptions, StreamingOverwriteOptions, WriteOptions } from './table.js';
import { DeltaTableRead } from './table-read.js';
import { throwIfAborted } from './progress.js';
import { waitForWriteRetry, writeRetryCount } from './write-retry.js';
import type { ArrowBatch } from './arrow-exchange.js';
import { arrowBatchToRows, arrowBatchesToColumnar } from './arrow-exchange-read.js';

const defaultAppendConflictRetries = 32;

function transactionCovered(
  table: { transactionVersion(appId: string): bigint | undefined }, transaction: ReturnType<typeof transactionId>,
): boolean {
  return transaction !== undefined && (table.transactionVersion(transaction.appId) ?? minLong - 1n) >= BigInt(transaction.version);
}

function validateTransactionBatch(rows: unknown, transactions: unknown): void {
  if (!Array.isArray(rows) || !Array.isArray(transactions) || !transactions.length) {
    throw new DeltaError('INVALID_ARGUMENT', 'Expected rows and a non-empty array of Delta transactions');
  }
}

function appendSourceSchema({ sourceSchema }: AppendOptions, batches?: BatchSource): DeltaSchema | undefined {
  // Schema evolution consumes rows or a single columnar batch, never a stream.
  if (batches && sourceSchema !== undefined) {
    throw new DeltaError('INVALID_ARGUMENT', 'Streaming appends use the table schema. Use append or appendArrow with sourceSchema');
  }
  return sourceSchema;
}

function noInput(rows: readonly Row[], transaction: ReturnType<typeof transactionId>, sourceSchema?: DeltaSchema, columnar?: ColumnarBatch, stream?: object): boolean {
  return !stream && columnar === undefined && rows.length === 0 && !transaction && sourceSchema === undefined;
}

function reuseMetrics(staged: StagedWrite | undefined) {
  return { reusedFiles: staged?.paths.length ?? 0, reusedBytes: staged?.metrics.bytes ?? 0 };
}

function trackStream(source?: BatchSource) {
  let started = false;
  return {
    batches: source && (async function* () {
      started = true;
      for await (const batch of source) {yield batch;}
    })(),
    canRefresh(staged: boolean, transactional: boolean) {
      return !started || staged || transactional;
    },
    canRetry(staged: boolean, skipped: boolean, initial: SnapshotState, current: SnapshotState) {
      // A competing writer may already have committed this batch along with a schema change.
      return !source || skipped || ((!started || staged) && sameWriteDefinition(initial, current));
    },
  };
}

export type WriteInput<Options, Field extends string, Fallback extends object> =
  [Options] extends [Readonly<Record<Field, infer Schema extends DeltaSchema>>] ? DeltaWriteRow<Schema> : Fallback;
export type WriteResult<Options, Field extends string, Unchanged> = Field extends keyof Options
  ? [Options[Field]] extends [undefined] ? Unchanged : DeltaTable : Unchanged;

export function isRowInput<Value extends object>(input: readonly Value[] | ColumnarBatch): input is readonly Value[] {
  return Array.isArray(input);
}

export abstract class DeltaTableAppend<
  Self extends DeltaTableAppend<Self, RowType, WriteRow>, RowType extends object = Row, WriteRow extends object = RowType,
> extends DeltaTableRead<Self, RowType> {
  append<const Options extends AppendOptions = Omit<AppendOptions, 'sourceSchema'>>(
    input: readonly WriteInput<NoInfer<Options>, 'sourceSchema', WriteRow>[] | ColumnarBatch<WriteInput<NoInfer<Options>, 'sourceSchema', WriteRow>>,
    options?: Options,
  ): Promise<WriteResult<Options, 'sourceSchema', Self>>;
  async append(input: readonly object[] | ColumnarBatch, options: AppendOptions = {}): Promise<object> {
    throwIfAborted(options.signal);
    if (input == null) {throw new DeltaError('INVALID_ARGUMENT', 'Expected rows or a columnar batch');}
    if (!isRowInput(input)) {return this._append([], options, input);}
    const columnar = 'sourceSchema' in options ? undefined : captureIntegralRows(input, this._state.schema);
    return columnar ? this._append([], options, columnar) : this._append(captureRows(input), options);
  }

  /**
   * Publish rows and one progress marker per stream in a single version.
   * On a conflict, refresh and rebuild the rows against the new markers.
   * Retrying the original rows here could duplicate a subset of the batch.
   */
  async appendWithTransactions(
    input: readonly WriteRow[], transactions: readonly NonNullable<AppendOptions['transaction']>[],
  ): Promise<Self> {
    validateTransactionBatch(input, transactions);
    const columnar = captureIntegralRows(input, this._state.schema);
    const rows = columnar ? [] : captureRows(input);
    const ids = new Set<string>();
    const actions: Action[] = [];
    let covered = 0;
    for (const marker of transactions) {
      const txn = transactionId(marker);
      if (!txn || ids.has(txn.appId)) {
        throw new DeltaError('INVALID_ARGUMENT', 'Expected one transaction per distinct application ID');
      }
      ids.add(txn.appId);
      if (transactionCovered(this, txn)) {covered++;}
      actions.push({ txn });
    }
    if (covered === actions.length) {return this._sameSnapshot();}
    if (covered) {
      throw new DeltaError('COMMIT_CONFLICT', 'Some transactions are already committed. Rebuild the batch from the latest offsets');
    }
    return this._write('WRITE', rows, { mode: 'Append' }, {}, { actions, columnar });
  }

  /** Atomically appends a one-shot stream of batches. Eligible conflicts reuse fully staged files. */
  async appendBatches(
    batches: BatchSource<WriteRow>,
    options: StreamingAppendOptions = {},
  ): Promise<Self> {
    validateBatchSource(batches);
    return this._append([], options, undefined, batches);
  }

  /** Replace every visible row in one commit, including an empty replacement. */
  async overwriteBatches(batches: BatchSource<WriteRow>, options: StreamingOverwriteOptions = {}): Promise<Self> {
    throwIfAborted(options.signal);
    validateBatchSource(batches);
    return this._replaceStream(batches, options);
  }

  /** Replace the snapshot with one stream of Arrow record batches in a single commit. */
  async overwriteArrowBatches(
    batches: AsyncIterable<ArrowBatch, void, unknown> | Iterable<ArrowBatch, void, unknown>,
    options: StreamingOverwriteOptions = {},
  ): Promise<Self> {
    throwIfAborted(options.signal);
    validateBatchSource(batches);
    return this._replaceStream(arrowBatchesToColumnar(batches, this._state.schema), options);
  }

  private _replaceStream(batches: BatchSource, options: StreamingOverwriteOptions): Promise<Self> {
    options = captureWriteOptions(options);
    if (options.where !== undefined || options.dynamicPartitions !== undefined && options.dynamicPartitions !== false
      || options.schema !== undefined || options.partitionBy !== undefined || options.sourceSchema !== undefined) {
      throw new DeltaError('INVALID_ARGUMENT', 'overwriteBatches only supports full replacement with the table schema');
    }
    if (options.transaction !== undefined || options.retries !== undefined && options.retries !== 0) {
      throw new DeltaError('INVALID_ARGUMENT', 'overwriteBatches does not support transactions or retries');
    }
    this._checkRewrite(options.timeZone);
    return this._write('WRITE', [], { mode: 'Overwrite' }, options, {
      remove: [...this._state.active.values()], columnarBatches: batches, bufferOptions: options,
      deletedRows: this._changeData() ? this._scanDeletedRows(options.signal) : undefined,
    });
  }

  private _overwriteDeleteBatches(signal: AbortSignal | undefined, collect = false) {
    // Public scan() unwraps Variant scalars, losing the original Parquet types.
    return this._scanBatches(signal ? { signal } : {}, collect);
  }

  private async *_scanDeletedRows(signal?: AbortSignal): AsyncGenerator<Row, void, unknown> {
    for await (const batch of this._overwriteDeleteBatches(signal)) {yield* batch;}
  }

  /** @internal */
  protected async _overwriteAllRows(
    rows: readonly Row[], options: WriteOptions, expressions: WriteExpressions | undefined,
  ): Promise<Self> {
    let materialized = rows;
    let changes: Row[] | undefined;
    if (this._changeData()) {
      materialized = Array.from(rows, expressions?.insert ?? rowNormalizer(this._state.schema));
      changes = [];
      for await (const batch of this._overwriteDeleteBatches(options.signal, true)) {
        for (const row of batch) {changes.push(changed(row, 'delete'));}
      }
      for (const row of materialized) {changes.push(changed(row, 'insert'));}
    }
    return this._rewrite('WRITE', materialized, { mode: 'Overwrite' }, options, changes, expressions);
  }

  /** Append one Apache Arrow RecordBatch using the table or supplied source schema. */
  async appendArrow<const Options extends AppendOptions = Omit<AppendOptions, 'sourceSchema'>>(
    batch: ArrowBatch, options?: Options,
  ): Promise<WriteResult<Options, 'sourceSchema', Self>> {return this.append<Options>(arrowBatchToRows<WriteInput<NoInfer<Options>, 'sourceSchema', WriteRow>>(batch, options?.sourceSchema ?? this._state.schema), options);}

  /** Append a synchronous or asynchronous stream of Apache Arrow RecordBatches in one commit. */
  async appendArrowBatches(
    batches: AsyncIterable<ArrowBatch, void, unknown> | Iterable<ArrowBatch, void, unknown>,
    options: StreamingAppendOptions = {},
  ): Promise<Self> {
    validateBatchSource(batches);
    return this._append([], options, undefined, arrowBatchesToColumnar(batches, this._state.schema));
  }

/** @internal */
protected async _append(rows: readonly Row[], options: AppendOptions & BufferOptions, columnar?: ColumnarBatch, batches?: BatchSource): Promise<Self> {
    throwIfAborted(options.signal);
    options = captureWriteOptions(options);
    const sourceSchema = appendSourceSchema(options, batches);
    const stream = trackStream(batches);
    // Capture the marker once, before an asynchronous refresh or a one-shot producer can advance it.
    const transaction = transactionId(options.transaction);
    const retries = writeRetryCount(options.retries, defaultAppendConflictRetries, 'Append');
    let table = batches && transaction ? await this._refreshForWrite() : this._sameSnapshot();
    const initial = table._state;
    let retained: { conflict: StagedWrite; base: SnapshotState } | undefined;
    try {
      for (let attempt = 0; ; attempt++) {
        throwIfAborted(options.signal);
        if (table._state.metadata.id !== this._state.metadata.id) {throw new DeltaError('COMMIT_CONFLICT', 'Delta table identity changed during append');}
        if (transactionCovered(table, transaction)) {return table;}
        if (noInput(rows, transaction, sourceSchema, columnar, batches)) {return table;}
        try {
          if (retained) {
            const result = await table._write('WRITE', [], { mode: 'Append' }, options, {
              transaction, actions: retained.conflict.actions, reusedFileMetrics: retained.conflict.metrics,
            });
            retained = undefined;
            return result;
          }
          if (columnar !== undefined) {columnar = captureColumnarInput(columnar);}
          if (sourceSchema === undefined) {
            return await table._write('WRITE', rows, { mode: 'Append' }, options, {
              transaction, columnar, columnarBatches: stream.batches, bufferOptions: options, retainStagedFilesOnConflict: attempt < retries,
            });
          }
          return await table._appendSource(rows, options, columnar, sourceSchema, transaction);
        } catch (error) {
          const staged = stagedWrite(error);
          if (staged?.kind === 'append') {retained = { conflict: staged, base: table._state };}
          if (error instanceof DeltaCommitOutcomeUnknownError) {retained = undefined;}
          if (!(error instanceof DeltaCommitConflictError) || attempt >= retries) {throw error;}
          if (!stream.canRefresh(Boolean(retained), Boolean(transaction))) {throw error;}
          const conflictVersion = table.version + 1n;
          const backoffMs = await waitForWriteRetry(attempt, options.signal);
          const start = performance.now();
          table = await table._refreshForWrite();
          const refreshMs = performance.now() - start;
          const transactionSkipped = transactionCovered(table, transaction);
          if (!stream.canRetry(Boolean(retained), transactionSkipped, initial, table._state)) {throw error;}
          if (retained && !sameWriteDefinition(retained.base, table._state)) {
            await cleanup(this._storage, retained.conflict.paths);
            retained = undefined;
          }
          options.onRetry?.({
            retry: attempt + 1, conflictVersion, backoffMs, refreshMs, transactionSkipped,
            ...reuseMetrics(transactionSkipped ? undefined : retained?.conflict),
          });
        }
      }
    } finally {
      if (retained) {await cleanup(this._storage, retained.conflict.paths);}
    }
  }


  private async _appendSource(
    rows: readonly Row[], options: AppendOptions, columnar: ColumnarBatch | undefined,
    sourceSchema: DeltaSchema, transaction: ReturnType<typeof transactionId>,
  ): Promise<Self> {
    const { schema, protocol, metadata } = this._state;
    const evolution = planSourceSchema(schema, sourceSchema, protocol, metadata);
    const extra = evolution.schema === schema ? {} : this._schemaChange(evolution.schema, evolution.configuration);
    if (columnar) {
      const unknown = Object.keys(columnar.columns).find((name) => !evolution.sourceColumns.has(name));
      if (unknown !== undefined) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta source column: ${unknown}`);}
    }
    const source = columnar ? rowsFromColumns(columnar, sourceSchema) : rows;
    const incoming = Array.from(source, (row) => evolution.project(evolution.normalize(row)));
    if (incoming.length === 0 && evolution.schema === schema && !transaction) {return this._sameSnapshot();}
    return this._write('WRITE', incoming, { mode: 'Append' }, options, { ...extra, transaction });
  }
}
