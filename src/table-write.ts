import { DeltaError, requireDefined } from './errors.js';
import { clusteringDomain, clusteringProvider, compareRowsByClusteringColumns, parseClusteringColumns } from './clustering.js';
import { compactionBins, fastCompactionBatch } from './compaction.js';
import { normalizeReplacement } from './flat-row-normalizer.js';
import { requireColumns } from './column-projection.js';
import { DeltaCommitConflictError } from './log.js';
import { readDataBatches, readDataRows } from './parquet.js';
import { bindPartitionKey } from './partition.js';
import { bindRowFilter } from './row-filter.js';
import { checkWriter, columnMapping, columnMappingMaxId, type AddFile } from './protocol.js';
import { minLong, normalizeRow, requireRow, rowNormalizer, validateSchema, type DeltaSchema, type Row } from './schema.js';
import type { DeltaRow, DeltaWriteRow } from './schema-builder.js';
import { planSourceSchema } from './schema-evolution.js';
import { assignMapping, captureColumnarInput, preserveRowTracking, rowsFromColumns, type ColumnarBatch, type CompactionBatch, type RewriteEvent } from './writer.js';
import { materializedRowIdProperty, materializedRowCommitVersionProperty, rowTrackingProperties, rowTrackingFields, materializedTrackingFields, rowTrackingDefaults, materializeTrackedRow, clusteringFileIsSorted, transactionId, changed, preserveWriteExpressions, mergeIdentityHighWaterMarks } from './table-support.js';
import type { DeltaTable, ConflictRetryOptions, DeleteOptions, WriteOptions, OverwriteOptions, ReplaceSchemaOptions, AppendOptions, StreamingAppendOptions, MergeOptions, KeyMergeOptions, ExpressionMergeOptions, UpdateOptions } from './table.js';
import { schemaBackedReadRow } from './read-row.js';
import { DeltaTableRead } from './table-read.js';
import { throwIfAborted } from './progress.js';
import { waitForWriteRetry, writeRetryCount } from './write-retry.js';
import { expressionMerge } from './table-merge-expressions.js';
import { catalogMaintenance } from './catalog-storage.js';
import { type ArrowBatch } from './arrow-exchange.js';
import { arrowBatchToRows, arrowBatchesToColumnar } from './arrow-exchange-read.js';
import {
  validateMergePolicy, validateMergeFields, validateEvolutionKeys, sourceNormalizer, collectMergeSourceRows,
  mergeSourceFiles, mergeTransform, mergeInserts, normalizeMergeChanges, type MergeSetup,
} from './table-merge.js';

const defaultAppendConflictRetries = 8;

type WriteInput<Options, Field extends string, Fallback extends object> =
  [Options] extends [Readonly<Record<Field, infer Schema extends DeltaSchema>>] ? DeltaWriteRow<Schema> : Fallback;
type WriteResult<Options, Field extends string, Unchanged> = Field extends keyof Options
  ? [Options[Field]] extends [undefined] ? Unchanged : DeltaTable : Unchanged;
type OverwriteResult<Options, Unchanged> = [Options] extends [ReplaceSchemaOptions<infer Schema>]
  ? DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>> : WriteResult<Options, 'schema', Unchanged>;
type MergeResult<Options, Unchanged> = Options extends ExpressionMergeOptions
  ? 'evolveSchema' extends keyof Options ? true extends Options['evolveSchema'] ? DeltaTable : Unchanged : Unchanged
  : WriteResult<Options, 'sourceSchema', Unchanged>;

function isRowInput<Value extends object>(input: readonly Value[] | ColumnarBatch): input is readonly Value[] {
  return Array.isArray(input);
}

export abstract class DeltaTableWrite<
  Self extends DeltaTableWrite<Self, RowType, WriteRow>, RowType extends object = Row, WriteRow extends object = RowType,
> extends DeltaTableRead<Self, RowType> {
  private async _mutate(
    options: ConflictRetryOptions & Pick<WriteOptions, 'signal'>, canReplan: boolean, operation: (table: Self) => Promise<Self>,
  ): Promise<Self> {
    const retries = writeRetryCount(options.retries, 0, 'Mutation');
    if (retries && !canReplan) {
      throw new DeltaError('INVALID_ARGUMENT', 'Conflict retries require a mutation without callbacks or schema replacement');
    }
    let table = this._sameSnapshot();
    const refresh = async (): Promise<Self> => {
      throwIfAborted(options.signal);
      const latest = await table._refreshForWrite();
      const base = this._state;
      const next = latest._state;
      if (base.metadata.id !== next.metadata.id || base.metadata.schemaString !== next.metadata.schemaString
        || JSON.stringify(base.metadata.partitionColumns) !== JSON.stringify(next.metadata.partitionColumns)
        || JSON.stringify(base.protocol) !== JSON.stringify(next.protocol)) {
        throw new DeltaError('COMMIT_CONFLICT', 'Delta table definition changed during mutation; plan again on the latest snapshot');
      }
      return latest;
    };
    if (retries) {table = await refresh();}
    for (let attempt = 0; ; attempt++) {
      throwIfAborted(options.signal);
      try {return await operation(table);}
      catch (error) {
        if (!(error instanceof DeltaCommitConflictError) || attempt >= retries) {throw error;}
        await waitForWriteRetry(attempt, options.signal);
        table = await refresh();
      }
    }
  }

  append<const Options extends AppendOptions = Omit<AppendOptions, 'sourceSchema'>>(
    input: readonly WriteInput<NoInfer<Options>, 'sourceSchema', WriteRow>[] | ColumnarBatch<WriteInput<NoInfer<Options>, 'sourceSchema', WriteRow>>,
    options?: Options,
  ): Promise<WriteResult<Options, 'sourceSchema', Self>>;
  async append(input: readonly object[] | ColumnarBatch, options: AppendOptions = {}): Promise<object> {
    throwIfAborted(options.signal);
    return isRowInput(input)
      ? this._append(Array.from(input, requireRow), options)
      : this._append([], options, input);
  }

  /** Atomically appends a one-shot stream of batches. Conflicts are returned to the caller. */
  async appendBatches(
    batches: AsyncIterable<ColumnarBatch<WriteRow>, void, unknown> | Iterable<ColumnarBatch<WriteRow>, void, unknown>,
    options: StreamingAppendOptions = {},
  ): Promise<Self> {
    throwIfAborted(options.signal);
    const transaction = transactionId(options.transaction);
    let table = this._sameSnapshot();
    if (transaction) {
      table = await this._refreshForWrite();
      if (table._state.metadata.id !== this._state.metadata.id) {throw new DeltaError('COMMIT_CONFLICT', 'Delta table identity changed during append');}
      if ((table.transactionVersion(transaction.appId) ?? minLong - 1n) >= BigInt(transaction.version)) {return table;}
    }
    const stream = (async function* () {for await (const batch of batches) {yield batch;}})();
    return table._write('WRITE', [], { mode: 'Append' }, options, { columnarBatches: stream, transaction });
  }

  /** Append one Apache Arrow RecordBatch using the table or supplied source schema. */
  async appendArrow<const Options extends AppendOptions = Omit<AppendOptions, 'sourceSchema'>>(
    batch: ArrowBatch, options?: Options,
  ): Promise<WriteResult<Options, 'sourceSchema', Self>> {return this.append<Options>(arrowBatchToRows<WriteInput<NoInfer<Options>, 'sourceSchema', WriteRow>>(batch, options?.sourceSchema ?? this._state.schema), options);}

  /** Append a synchronous or asynchronous stream of Apache Arrow RecordBatches in one commit. */
  appendArrowBatches(batches: AsyncIterable<ArrowBatch, void, unknown> | Iterable<ArrowBatch, void, unknown>, options: StreamingAppendOptions = {}): Promise<Self> {return this.appendBatches(arrowBatchesToColumnar<WriteRow>(batches, this._state.schema), options);}

/** @internal */
protected async _append(rows: readonly Row[], options: AppendOptions, columnar?: ColumnarBatch): Promise<Self> {
    const transaction = transactionId(options.transaction);
    const retries = writeRetryCount(options.retries, defaultAppendConflictRetries, 'Append');
    let table: Self = this._sameSnapshot();
    for (let attempt = 0; ; attempt++) {
      throwIfAborted(options.signal);
      if (table._state.metadata.id !== this._state.metadata.id) {throw new DeltaError('COMMIT_CONFLICT', 'Delta table identity changed during append');}
      if (transaction && (table.transactionVersion(transaction.appId) ?? minLong - 1n) >= BigInt(transaction.version)) {return table;}
      if (columnar === undefined && rows.length === 0 && !transaction && options.sourceSchema === undefined) {return table;}
      try {
        if (columnar !== undefined) {
          columnar = captureColumnarInput(columnar);
        }
        if (options.sourceSchema === undefined) {
          return await table._write('WRITE', rows, { mode: 'Append' }, options, { transaction, columnar });
        }
        const { schema, protocol, metadata } = table._state;
        const evolution = planSourceSchema(schema, options.sourceSchema, protocol, metadata);
        const extra = evolution.schema === schema ? {} : table._schemaChange(evolution.schema, evolution.configuration);
        if (columnar) {
          const unknown = Object.keys(columnar.columns).find((name) => !evolution.sourceColumns.has(name));
          if (unknown !== undefined) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta source column: ${unknown}`);}
        }
        const source = columnar ? rowsFromColumns(columnar, options.sourceSchema) : rows;
        const incoming = Array.from(source, (row) => evolution.project(evolution.normalize(row)));
        if (incoming.length === 0 && evolution.schema === schema && !transaction) {return table;}
        return await table._write('WRITE', incoming, { mode: 'Append' }, options, { ...extra, transaction });
      } catch (error) {
        if (!(error instanceof DeltaCommitConflictError) || attempt >= retries) {throw error;}
        await waitForWriteRetry(attempt, options.signal);
        table = await table._refreshForWrite();
      }
    }
  }

  overwrite<const Options extends OverwriteOptions<RowType> = Exclude<
    OverwriteOptions<RowType>, ReplaceSchemaOptions
  >>(
    input: readonly WriteInput<NoInfer<Options>, 'schema', WriteRow>[] | ColumnarBatch<WriteInput<NoInfer<Options>, 'schema', WriteRow>>,
    options?: Options,
  ): Promise<OverwriteResult<Options, Self>>;
  async overwrite(input: readonly Row[] | ColumnarBatch, options: OverwriteOptions<RowType> = {}): Promise<object> {
    throwIfAborted(options.signal);
    const captured = isRowInput(input) ? input : captureColumnarInput(input);
    return this._mutate(options, typeof options.where !== 'function' && options.schema === undefined,
      (table) => table._overwriteInput(captured, options));
  }

  private async _overwriteInput(input: readonly Row[] | ColumnarBatch, options: OverwriteOptions<RowType>): Promise<Self> {
    if (isRowInput(input)) {return this._overwrite(input, options);}
    const columnar = input;
    if (options.where !== undefined || options.dynamicPartitions === true || options.schema !== undefined
      || options.partitionBy !== undefined || this._changeData()) {
      return this._overwrite(rowsFromColumns(columnar, options.schema ?? this._state.schema), options);
    }
    this._checkRewrite();
    return this._write('WRITE', [], { mode: 'Overwrite' }, options, {
      remove: [...this._state.active.values()], columnar,
    });
  }

/** @internal */
protected async _overwrite(rows: readonly Row[], options: OverwriteOptions<RowType>): Promise<Self> {
    throwIfAborted(options.signal);
    const { where, dynamicPartitions, schema, partitionBy } = options;
    if (where !== undefined && dynamicPartitions === true || (where !== undefined || dynamicPartitions === true) && schema !== undefined) {
      throw new DeltaError('INVALID_OPERATION', 'Predicate overwrite, dynamic partition overwrite, and schema replacement are separate write modes');
    }
    if (partitionBy !== undefined && schema === undefined) {throw new DeltaError('INVALID_OPERATION', 'Changing partition columns requires a replacement schema');}
    if (where !== undefined || dynamicPartitions === true) {return this._overwriteSelected(rows, options);}

    const expressions = this._checkRewrite();
    if (schema) {
      if (this._changeData()) {throw new DeltaError('INVALID_OPERATION', 'Schema replacement on a change-enabled table is unsupported');}
      validateSchema(schema);
      const { metadata, protocol } = this._state;
      let replacement = schema;
      const configuration = { ...metadata.configuration };
      if (columnMapping(protocol, metadata) !== 'none') {
        const mapped = assignMapping(schema, columnMappingMaxId(metadata, this._state.schema));
        replacement = mapped.schema;
        configuration['delta.columnMapping.maxColumnId'] = String(mapped.maxId);
      }
      replacement = mergeIdentityHighWaterMarks(this._state.schema, replacement);
      const extra = this._schemaChange(replacement, configuration, [...(partitionBy ?? metadata.partitionColumns)], protocol);
      if (extra.protocol.writerFeatures?.includes('rowTracking') && (rowTrackingProperties(extra.protocol, extra.metadata).enabled
        || extra.metadata.configuration[materializedRowIdProperty] || extra.metadata.configuration[materializedRowCommitVersionProperty])) {
        rowTrackingFields(extra.protocol, extra.metadata, replacement);
      }
      return this._write('WRITE', rows, { mode: 'Overwrite' }, options, {
        ...extra, remove: [...this._state.active.values()],
      });
    }
    const cdf = this._changeData();
    const materialized = cdf && expressions ? Array.from(rows, expressions.insert) : rows;
    const changes = cdf ? [
      ...(await this.read(options.signal ? { signal: options.signal } : {})).map((row) => changed(requireRow(row), 'delete')),
      ...materialized.map((row) => changed(expressions ? row : normalizeRow(row, this._state.schema), 'insert')),
    ] : undefined;
    return this._rewrite('WRITE', materialized, { mode: 'Overwrite' }, options, changes, expressions);
  }

/** @internal */
protected async _overwriteSelected(rows: readonly Row[], options: OverwriteOptions<RowType>): Promise<Self> {
    throwIfAborted(options.signal);
    const { schema, protocol, metadata, active } = this._state;
    const expressions = checkWriter(protocol, metadata, schema, false);
    const incoming = Array.from(rows, expressions?.insert ?? rowNormalizer(schema));
    const mapping = columnMapping(protocol, metadata);
    const partitions = requireColumns(schema, metadata.partitionColumns);
    const remove: AddFile[] = [];
    const added = [...incoming];
    const changes = this._changeData() ? incoming.map((row) => changed(row, 'insert')) : undefined;
    const tracking = rowTrackingProperties(protocol, metadata).enabled
      ? rowTrackingFields(protocol, metadata, schema) : undefined;
    const trackingFields = materializedTrackingFields(tracking);
    const storage = this._storage;
    const signal = options.signal;
    const scan = async function* (file: AddFile): AsyncGenerator<Row, void, unknown> {
      if (!tracking) {
        yield* readDataRows(storage, file, schema.fields, metadata.partitionColumns, mapping, undefined, { signal });
        return;
      }
      const positions: number[] = [];
      const defaults = rowTrackingDefaults(file);
      for await (const sourceBatch of readDataBatches(storage, file, [...schema.fields, ...trackingFields],
        metadata.partitionColumns, mapping, undefined, {
          unmappedFields: new Set(trackingFields), onPhysicalRow: (position) => positions.push(position), signal,
        })) {
        for (let index = 0; index < sourceBatch.length; index++) {
          const source = requireDefined(sourceBatch[index]);
          const { row, rowId, rowCommitVersion } = materializeTrackedRow(source, positions[index], file, tracking, defaults);
          preserveRowTracking(row, { rowId, rowCommitVersion });
          yield row;
        }
        positions.length = 0;
      }
    };
    const where = options.where;
    const filter = where === undefined
      ? undefined
      : bindRowFilter(where, schema, 'overwrite filter', options.timeZone);
    const matches = filter?.matches;
    const partitionNames = new Set(metadata.partitionColumns);

    if (matches) {
      if (incoming.some((row) => !matches(schemaBackedReadRow<RowType>(row)))) {throw new DeltaError('INVALID_OPERATION', 'Incoming rows do not satisfy the overwrite predicate');}
      for (const file of active.values()) {
        throwIfAborted(signal);
        if (filter?.bound?.forFile(file, partitionNames, mapping) === false) {continue;}
        const kept: Row[] = [];
        let matched = false;
        for await (const row of scan(file)) {
          if (matches(schemaBackedReadRow<RowType>(row))) {
            matched = true;
            changes?.push(changed(row, 'delete'));
        } else {kept.push(preserveWriteExpressions(row, expressions));}
        }
        if (matched) {
          remove.push(file);
          for (const row of kept) {added.push(row);}
        }
      }
    } else {
      if (partitions.length === 0) {throw new DeltaError('INVALID_OPERATION', 'Dynamic overwrite requires a partitioned table');}
      const key = bindPartitionKey(partitions, mapping);
      const replaced = new Set(incoming.map(key.forRow));
      for (const file of active.values()) {
        throwIfAborted(signal);
        if (!replaced.has(key.forFile(file.partitionValues))) {continue;}
        remove.push(file);
        if (changes) {for await (const row of scan(file)) {changes.push(changed(row, 'delete'));}}
      }
    }
    if (!remove.length && !added.length) {return this._sameSnapshot();}
    return this._write('WRITE', added, { mode: 'Overwrite' }, options, { remove, changes, writeExpressions: expressions });
  }

async delete(options: DeleteOptions<RowType>): Promise<Self> {
  return this._mutate(options ?? {}, typeof options?.where !== 'function', (table) => table._delete(options));
}

private async _delete(options: DeleteOptions<RowType>): Promise<Self> {
    const where = options?.where;
    const expressions = this._checkRewrite();
    if (!where) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta delete predicate');}
  const plan = await this._collectRewrites(() => null, where, this._state.active.values(), expressions, options.timeZone, options.signal);
    return this._write('DELETE', [], {}, options, { ...plan, writeExpressions: expressions });
  }

async update(options: UpdateOptions<RowType>): Promise<Self> {
  const canReplan = typeof options?.where !== 'function' && typeof options?.values !== 'function';
  return this._mutate(options ?? {}, canReplan, (table) => table._update(options));
}

private async _update(options: UpdateOptions<RowType>): Promise<Self> {
    const where = options?.where;
    const values = options?.values;
    const expressions = this._checkRewrite();
    if (!where) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta update predicate');}
    if (values === undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta update values');}
    const normalize = normalizeReplacement(this._state.schema);
    const plan = await this._collectRewrites((row) => {
      const patch = typeof values === 'function' ? values(schemaBackedReadRow<RowType>(row)) : values;
      return expressions ? expressions.update(row, patch) : normalize({ ...row, ...patch });
    }, where, this._state.active.values(), expressions, options.timeZone, options.signal);
    return this._write('UPDATE', [], {}, options, { ...plan, writeExpressions: expressions });
  }

/** @internal */
protected _prepareMerge(source: readonly Row[], options: KeyMergeOptions<RowType>): MergeSetup {
    const { schema, metadata, protocol, active } = this._state;
    const { matched, unmatched } = validateMergePolicy(options);
    const fields = validateMergeFields(schema, options.keys);
    const evolution = options.sourceSchema === undefined ? undefined : planSourceSchema(schema, options.sourceSchema, protocol, metadata);
    const nextSchema = evolution?.schema ?? schema;
    const extra = evolution && nextSchema !== schema ? this._schemaChange(nextSchema, evolution.configuration) : undefined;
    const expressions = checkWriter(extra?.protocol ?? protocol, extra?.metadata ?? metadata, nextSchema, matched !== 'keep');
    validateEvolutionKeys(evolution, options.keys);
    const normalize = sourceNormalizer(schema, evolution, expressions);
    const normalizeOutput = expressions?.insert ?? rowNormalizer(nextSchema);
    const sources = collectMergeSourceRows(source, options.keys, fields, evolution, normalize, expressions);
    return {
      schema, nextSchema, metadata, protocol, fields, matched, unmatched, evolution, extra, expressions,
      ...sources, normalizeOutput,
      files: mergeSourceFiles(sources.sourceByKey, options.keys, schema, active, metadata, protocol),
    };
  }

  merge<const Options extends MergeOptions<RowType>>(
    source: readonly WriteInput<NoInfer<Options>, 'sourceSchema', WriteRow>[], options: Options,
  ): Promise<MergeResult<Options, Self>>;
  async merge(source: readonly Row[], options: MergeOptions<RowType>): Promise<object> {
    return this._mutate(options ?? {}, true, (table) => table._merge(source, options));
  }

  private async _merge(source: readonly Row[], options: MergeOptions<RowType>): Promise<Self> {
    if (options?.on !== undefined && options.keys !== undefined) {
      throw new DeltaError('INVALID_ARGUMENT', 'Delta merge keys and a SQL merge condition are mutually exclusive');
    }
    if (options?.on !== undefined) {return this._mergeExpression(source, options);}
    if (!options || !Array.isArray(options.keys)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta merge keys or a SQL merge condition');}
    const setup = this._prepareMerge(source, options);
    const seen = new Set<unknown>();
    const plan = await this._collectRewrites(mergeTransform(setup, seen), undefined, setup.files, setup.expressions, 'UTC', options.signal);
    plan.rowMetrics.source = source.length;
  const changeData = this._changeData();
  const rewriteEvents = (async function* (): AsyncGenerator<RewriteEvent, void, unknown> {
    for await (const event of plan.rewriteEvents) {
      if (event.type === 'changes' && setup.nextSchema !== setup.schema) {
        const changes = [...event.rows];
        normalizeMergeChanges(changes, setup);
        yield { ...event, rows: changes };
      } else {yield event;}
    }
    const inserts = mergeInserts(setup, seen);
    plan.rowMetrics.inserted = inserts.length;
    if (inserts.length) {yield { type: 'rows', rows: inserts };}
    if (changeData && inserts.length) {
      yield { type: 'changes', rows: inserts.map((row) => changed(row, 'insert')) };
    }
  })();
  return this._write('MERGE', [], {}, options, {
    ...setup.extra, rewriteEvents, rowMetrics: plan.rowMetrics, writeExpressions: setup.expressions,
  });
  }

  private async _mergeExpression(source: readonly Row[], options: ExpressionMergeOptions<RowType>): Promise<Self> {
    const { schema, metadata, protocol, active } = this._state;
    if (options.evolveSchema !== undefined && typeof options.evolveSchema !== 'boolean') {
      throw new DeltaError('INVALID_ARGUMENT', 'Expected a boolean Delta merge schema evolution setting');
    }
    if (options.evolveSchema && options.sourceSchema === undefined) {
      throw new DeltaError('INVALID_ARGUMENT', 'Delta merge schema evolution requires a source schema');
    }
    const evolution = options.evolveSchema && options.sourceSchema
      ? planSourceSchema(schema, options.sourceSchema, protocol, metadata) : undefined;
    const nextSchema = evolution?.schema ?? schema;
    const extra = evolution && nextSchema !== schema ? this._schemaChange(nextSchema, evolution.configuration) : undefined;
    const removesFiles = Boolean(options.whenMatched?.length || options.whenNotMatchedBySource?.length);
    const expressions = checkWriter(extra?.protocol ?? protocol, extra?.metadata ?? metadata, nextSchema, removesFiles);
    const merge = expressionMerge(source, options, schema, nextSchema, evolution, expressions);
    const files = source.length || options.whenNotMatchedBySource?.length ? active.values() : [];
    const plan = await this._collectRewrites(merge.transform, undefined, files, expressions, options.timeZone, options.signal);
    plan.rowMetrics.source = source.length;
    const changeData = this._changeData();
    const rewriteEvents = (async function* (): AsyncGenerator<RewriteEvent, void, unknown> {
      for await (const event of plan.rewriteEvents) {
        if (event.type === 'changes' && nextSchema !== schema) {
          const changes = [...event.rows];
          normalizeMergeChanges(changes, {
            schema, nextSchema, expressions, normalizeOutput: rowNormalizer(nextSchema),
          });
          yield { ...event, rows: changes };
        } else {yield event;}
      }
      const inserts = merge.inserts();
      plan.rowMetrics.inserted = inserts.length;
      if (inserts.length) {yield { type: 'rows', rows: inserts };}
      if (changeData && inserts.length) {
        yield { type: 'changes', rows: inserts.map((row) => changed(row, 'insert')) };
      }
    })();
    return this._write('MERGE', [], {}, options, { ...extra, rewriteEvents, rowMetrics: plan.rowMetrics, writeExpressions: expressions });
  }

async optimize(options: WriteOptions & { readonly copyRowGroups?: boolean } = {}): Promise<Self> {
    throwIfAborted(options.signal);
    await catalogMaintenance(this._storage, 'optimize', this.version);
    const { active, metadata, schema, protocol } = this._state;
    const maxRows = options.maxRowsPerFile ?? 100_000;
    if (!Number.isSafeInteger(maxRows) || maxRows < 1) {throw new DeltaError('INVALID_ARGUMENT', 'maxRowsPerFile must be a positive safe integer');}
    const mapping = columnMapping(protocol, metadata);
    const clusterColumns = protocol.writerFeatures?.includes('clustering')
      ? parseClusteringColumns(this._state.domainMetadata.get(clusteringDomain), schema, mapping) : [];
    if (clusterColumns.length && options.copyRowGroups) {
      throw new DeltaError('INVALID_OPERATION', 'Copying Parquet row groups cannot be combined with clustering');
    }
    const partition = bindPartitionKey(requireColumns(schema, metadata.partitionColumns), mapping);
    const rowLimit = Math.min(maxRows, 100_000);
    let files: Iterable<AddFile, void, unknown> = active.values();
    let includeSingleton: ((file: AddFile) => boolean) | undefined;
    if (clusterColumns.length) {
      const eligible: AddFile[] = [];
      const singletonPaths = new Set<string>();
      for (const file of active.values()) {
        throwIfAborted(options.signal);
        if (file.clusteringProvider === undefined) {
          eligible.push(file);
          singletonPaths.add(file.path);
        } else if (file.clusteringProvider === clusteringProvider) {
          eligible.push(file);
          if (!await clusteringFileIsSorted(this._storage, file, schema, metadata, protocol, clusterColumns)) {
            singletonPaths.add(file.path);
          }
        }
      }
      files = eligible;
      includeSingleton = (file) => singletonPaths.has(file.path);
    }
    const bins = await compactionBins(
      this._storage, files, (file) => partition.forFile(file.partitionValues), rowLimit, includeSingleton,
      { ...(options.signal === undefined ? {} : { signal: options.signal }),
        ...(options.onProgress === undefined ? {} : { onProgress: options.onProgress }), filesTotal: active.size },
    );
    throwIfAborted(options.signal);
    if (!bins.length) {return this._sameSnapshot();}
    return this._write('OPTIMIZE', [], {}, options, {
      remove: bins.flat(), dataChange: false,
      compaction: this._compactionBatches(bins, options.copyRowGroups === true, rowLimit, options),
      ...(clusterColumns.length ? { clusteringColumns: clusterColumns, clusteringProvider } : {}),
    });
  }

/** @internal */
protected async *_compactionBatches(
    bins: AddFile[][], copyGroups: boolean, maxRows: number, options: Pick<WriteOptions, 'signal' | 'onProgress'> = {},
  ): AsyncGenerator<CompactionBatch, void, unknown> {
    const { schema, metadata, protocol } = this._state;
    const mapping = columnMapping(protocol, metadata);
    const tracking = rowTrackingProperties(protocol, metadata).enabled
      ? rowTrackingFields(protocol, metadata, schema) : undefined;
    const trackingFields = materializedTrackingFields(tracking);
    const clusteringColumns = protocol.writerFeatures?.includes('clustering')
      ? parseClusteringColumns(this._state.domainMetadata.get(clusteringDomain), schema, mapping) : [];
    const flat = mapping === 'none' && metadata.partitionColumns.length === 0 && schema.fields.length > 0
      && clusteringColumns.length === 0
      && schema.fields.every(({ type }) => type === 'long' || type === 'integer' || type === 'string');
    const filesTotal = bins.reduce((count, bin) => count + bin.length, 0);
    let filesProcessed = 0;
    for (const bin of bins) {
      throwIfAborted(options.signal);
      const fast = await fastCompactionBatch(
        this._storage, bin, schema.fields, tracking, flat, copyGroups, maxRows, metadata.configuration, options.signal,
      );
      if (fast) {
        filesProcessed += bin.length;
        options.onProgress?.({ operation: 'optimize', phase: 'writing', filesProcessed, filesTotal });
        yield fast;
        continue;
      }
      const rows: Row[] = [];
      for (const file of bin) {
        throwIfAborted(options.signal);
        const positions: number[] = [];
        const selection = tracking ? {
          unmappedFields: new Set(trackingFields),
          onPhysicalRow: (position: number) => positions.push(position),
        } : undefined;
        const defaults = tracking ? rowTrackingDefaults(file) : undefined;
        const fields = [...schema.fields, ...trackingFields];
        for await (const sourceBatch of readDataBatches(
          this._storage, file, fields, metadata.partitionColumns, mapping, undefined,
          selection ? { ...selection, signal: options.signal } : { signal: options.signal },
        )) {
          throwIfAborted(options.signal);
          const batch = sourceBatch.map((source, index) => {
            if (!tracking) {return { ...source };}
            const { row, rowId, rowCommitVersion } = materializeTrackedRow(
              source, positions[index], file, tracking, requireDefined(defaults),
            );
            preserveRowTracking(row, { rowId, rowCommitVersion });
            return row;
          });
          positions.length = 0;
          if (rows.length + batch.length > maxRows) {throw new DeltaError('INVALID_OPERATION', 'Compaction input exceeds the planned row limit');}
          for (const row of batch) {rows.push(row);}
        }
        filesProcessed++; options.onProgress?.({ operation: 'optimize', phase: 'writing', filesProcessed, filesTotal });
      }
      if (clusteringColumns.length) {rows.sort((left, right) => compareRowsByClusteringColumns(left, right, clusteringColumns));} if (rows.length) {yield { rows };}
    }
  }
}
