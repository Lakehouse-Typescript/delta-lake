import { DeltaCommitConflictError, DeltaCommitOutcomeUnknownError, DeltaError, requireDefined } from './errors.js';
import { sameWriteDefinition, stagedWrite, unchangedInputs, type StagedWrite } from './staged-write.js';
import type { SnapshotState } from './log.js';
import { cleanup } from './writer-commit-utils.js';
import { clusteringDomain, clusteringProvider, compareRowsByClusteringColumns, parseClusteringColumns } from './clustering.js';
import { compactionBins, fastCompactionBatch } from './compaction.js';
import { normalizeReplacement } from './flat-row-normalizer.js';
import { requireColumns } from './column-projection.js';
import { readDataBatches, readDataRows } from './parquet.js';
import { bindPartitionKey } from './partition.js';
import { bindRowFilter } from './row-filter.js';
import { checkWriter, columnMapping, columnMappingMaxId, type AddFile } from './protocol.js';
import { DEFAULT } from './expressions.js';
import { checkRow, normalizeField, rowNormalizer, validateSchema, type Row } from './schema.js';
import type { DeltaRow, DeltaWriteRow } from './schema-builder.js';
import { planSourceSchema } from './schema-evolution.js';
import { assignMapping, captureColumnarInput, preserveRowTracking, rowsFromColumns, type ColumnarBatch, type CompactionBatch, type RewriteEvent } from './writer.js';
import { materializedRowIdProperty, materializedRowCommitVersionProperty, rowTrackingProperties, rowTrackingFields, materializedTrackingFields, rowTrackingDefaults, materializeTrackedRow, clusteringFileIsSorted, changed, preserveWriteExpressions, mergeIdentityHighWaterMarks } from './table-support.js';
import type { DeltaTable, ConflictRetryOptions, DeleteOptions, WriteOptions, OverwriteOptions, ReplaceSchemaOptions, MergeOptions, KeyMergeOptions, ExpressionMergeOptions, UpdateOptions, OptimizeOptions } from './table.js';
import { schemaBackedReadRow } from './read-row.js';
import { DeltaTableAppend, isRowInput, type WriteInput, type WriteResult } from './table-append.js';
import { throwIfAborted } from './progress.js';
import { queueRewrite, waitForWriteRetry, writeRetryCount } from './write-retry.js';
import { expressionMerge, boundMerge } from './table-merge-expressions.js';
import { catalogMaintenance } from './catalog-storage.js';
import {
  validateMergePolicy, validateMergeFields, validateEvolutionKeys, sourceNormalizer, collectMergeSourceRows,
  mergeSourceFiles, pruneMergeFiles, findExistingKeys, mergeTransform, mergeInserts, normalizeMergeChanges, normalizeMergeRows, type MergeSetup,
} from './table-merge.js';

const defaultOptimizeConflictRetries = 8;

type OverwriteResult<Options, Unchanged> = [Options] extends [ReplaceSchemaOptions<infer Schema>]
  ? DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>> : WriteResult<Options, 'schema', Unchanged>;
type MergeResult<Options, Unchanged> = Options extends ExpressionMergeOptions
  ? 'evolveSchema' extends keyof Options ? true extends Options['evolveSchema'] ? DeltaTable : Unchanged : Unchanged
  : WriteResult<Options, 'sourceSchema', Unchanged>;

export abstract class DeltaTableWrite<
  Self extends DeltaTableWrite<Self, RowType, WriteRow>, RowType extends object = Row, WriteRow extends object = RowType,
> extends DeltaTableAppend<Self, RowType, WriteRow> {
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
    this._checkRewrite(options.timeZone);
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

    const expressions = this._checkRewrite(options.timeZone);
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
    let materialized = rows;
    let changes: Row[] | undefined;
    if (this._changeData()) {
      materialized = Array.from(rows, expressions?.insert ?? rowNormalizer(this._state.schema));
      changes = await this._overwriteDeletes(options.signal);
      for (const row of materialized) {changes.push(changed(row, 'insert'));}
    }
    return this._rewrite('WRITE', materialized, { mode: 'Overwrite' }, options, changes, expressions);
  }

  private async _overwriteDeletes(signal?: AbortSignal): Promise<Row[]> {
    const changes: Row[] = [];
    // Public reads unwrap Variant scalars and lose the original Parquet encoding.
    for await (const batch of this._scanBatches(signal ? { signal } : {}, true)) {
      for (const row of batch) {changes.push(changed(row, 'delete'));}
    }
    return changes;
  }

/** @internal */
protected async _overwriteSelected(rows: readonly Row[], options: OverwriteOptions<RowType>): Promise<Self> {
    throwIfAborted(options.signal);
    const { schema, protocol, metadata, active } = this._state;
    const expressions = checkWriter(protocol, metadata, schema, false, options.timeZone);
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
  const canReplan = options?.retryCallbacks === true || typeof options?.where !== 'function';
  const run = () => this._mutate(options ?? {}, canReplan, (table) => table._delete(options));
  return options?.retries && canReplan ? queueRewrite(this._storage, options.signal, run) : run();
}

private async _delete(options: DeleteOptions<RowType>): Promise<Self> {
    const where = options?.where;
    const expressions = this._checkRewrite(options.timeZone);
    if (!where) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta delete predicate');}
  const plan = await this._collectRewrites(() => null, where, this._state.active.values(), expressions, options.timeZone, options.signal);
    return this._write('DELETE', [], {}, options, { ...plan, writeExpressions: expressions });
  }

async update(options: UpdateOptions<RowType>): Promise<Self> {
  const canReplan = options?.retryCallbacks === true
    || (typeof options?.where !== 'function' && typeof options?.values !== 'function');
  const run = () => this._mutate(options ?? {}, canReplan, (table) => table._update(options));
  return options?.retries && canReplan ? queueRewrite(this._storage, options.signal, run) : run();
}

private async _update(options: UpdateOptions<RowType>): Promise<Self> {
    const where = options?.where;
    const values = options?.values;
    const expressions = this._checkRewrite(options.timeZone);
    if (!where) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta update predicate');}
    if (values === undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta update values');}
    if (typeof values !== 'function') {
      const { fields } = this._state.schema;
      const patch: Row = values;
      checkRow(patch, new Set(fields.map(({ name }) => name)));
      for (const field of fields) {
        if (!Object.hasOwn(patch, field.name)) {continue;}
        const value = patch[field.name];
        if (expressions && (value === DEFAULT || value === undefined)) {continue;}
        normalizeField(patch, field);
      }
    }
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
    const expressions = checkWriter(extra?.protocol ?? protocol, extra?.metadata ?? metadata, nextSchema, matched !== 'keep', options.timeZone);
    validateEvolutionKeys(evolution, options.keys);
    const normalize = sourceNormalizer(schema, evolution, expressions);
    const normalizeOutput = expressions?.insert ?? rowNormalizer(nextSchema);
    const { sourceByKey, withoutKeys, valuesByColumn } = collectMergeSourceRows(
      source, options.keys, fields, evolution, normalize, expressions,
    );
    return {
      schema, nextSchema, metadata, protocol, fields, matched, unmatched, evolution, extra, expressions,
      sourceByKey, withoutKeys, normalizeOutput,
      ...mergeSourceFiles(sourceByKey, valuesByColumn, options.keys, schema, active, metadata, protocol),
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
    const plan = setup.matched === 'keep' ? undefined : await this._collectRewrites(
      mergeTransform(setup, seen), undefined, setup.files, setup.expressions, 'UTC', options.signal, setup.candidates,
    );
    const rowMetrics = plan?.rowMetrics ?? { updated: 0, deleted: 0 };
    rowMetrics.source = source.length;
    const changeData = this._changeData();
    const storage = this._storage;
    const rewriteEvents = (async function* (): AsyncGenerator<RewriteEvent, void, unknown> {
      if (!plan) {
        await findExistingKeys(storage, setup, seen, options.signal);
      } else {
        for await (const event of plan.rewriteEvents) {
          if (event.type === 'rows' && setup.nextSchema !== setup.schema) {
            yield { ...event, rows: normalizeMergeRows(event.rows, setup.nextSchema, setup.expressions) };
          } else if (event.type === 'changes' && setup.nextSchema !== setup.schema) {
            const changes = [...event.rows];
            normalizeMergeChanges(changes, setup);
            yield { ...event, rows: changes };
          } else {yield event;}
        }
      }
      const inserts = mergeInserts(setup, seen);
      rowMetrics.inserted = inserts.length;
      if (inserts.length) {yield { type: 'rows', rows: inserts };}
      if (changeData && inserts.length) {
        yield { type: 'changes', rows: inserts.map((row) => changed(row, 'insert')) };
      }
    })();
    return this._write('MERGE', [], {}, options, {
      ...setup.extra, rewriteEvents, rowMetrics, writeExpressions: setup.expressions,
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
    const expressions = checkWriter(extra?.protocol ?? protocol, extra?.metadata ?? metadata, nextSchema, removesFiles, options.timeZone);
    const merge = expressionMerge(source, options, schema, nextSchema, evolution, expressions);
    const scan = merge.filePredicate ? pruneMergeFiles(merge.filePredicate, schema, active, metadata, protocol) : undefined;
    const files = scan?.files ?? (source.length || options.whenNotMatchedBySource?.length ? active.values() : []);
    return this._commitMerge(merge, source.length, files, expressions, options, nextSchema, extra, scan?.candidates);
  }

  /** @internal Commit a SQL engine's bound expressions through the native rewrite path. */
  async _mergeSql(
    sourceCount: number, select: (row: Row) => Row | null | undefined, unmatched: () => Row[],
    options: WriteOptions, modifiesTarget: boolean,
  ): Promise<Self> {
    const { protocol, metadata, schema, active } = this._state;
    const expressions = checkWriter(protocol, metadata, schema, modifiesTarget, options.timeZone);
    return this._commitMerge(boundMerge(schema, expressions, select, unmatched), sourceCount, active.values(), expressions, options, schema);
  }

  private async _commitMerge(
    merge: Pick<ReturnType<typeof expressionMerge>, 'transform' | 'inserts'>, sourceCount: number,
    files: Iterable<AddFile, void, unknown>, expressions: ReturnType<typeof checkWriter>, options: WriteOptions,
    nextSchema: MergeSetup['nextSchema'], extra?: MergeSetup['extra'], candidates?: MergeSetup['candidates'],
  ): Promise<Self> {
    const schema = this._state.schema;
    const plan = await this._collectRewrites(merge.transform, undefined, files, expressions, options.timeZone, options.signal, candidates);
    plan.rowMetrics.source = sourceCount;
    const changeData = this._changeData();
    const rewriteEvents = (async function* (): AsyncGenerator<RewriteEvent, void, unknown> {
      for await (const event of plan.rewriteEvents) {
        if (event.type === 'rows' && nextSchema !== schema) {
          yield { ...event, rows: normalizeMergeRows(event.rows, nextSchema, expressions) };
        } else if (event.type === 'changes' && nextSchema !== schema) {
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

  async optimize(options: OptimizeOptions = {}): Promise<Self> {
    const pending: { value: { files: Extract<StagedWrite, { kind: 'optimize' }>; base: SnapshotState } | undefined } = { value: undefined };
    const discard = async () => {
      if (pending.value) {await cleanup(this._storage, pending.value.files.paths); pending.value = undefined;}
    };
    try {
      const optimized = await this._mutate({ ...options, retries: options.retries ?? defaultOptimizeConflictRetries }, true, async (table) => {
        const retained = pending.value;
        if (retained && sameWriteDefinition(retained.base, table._state) && unchangedInputs(table._state, retained.files.remove)) {
          try {
            const result = await table._write('OPTIMIZE', [], {}, options, {
              remove: retained.files.remove, actions: retained.files.actions, dataChange: false, reusedFileMetrics: retained.files.metrics,
            });
            pending.value = undefined;
            return result;
          } catch (error) {
            if (error instanceof DeltaCommitOutcomeUnknownError) {pending.value = undefined;}
            throw error;
          }
        }
        await discard();
        try {return await table._optimize(options);}
        catch (error) {
          const staged = stagedWrite(error);
          if (staged?.kind === 'optimize') {pending.value = { files: staged, base: table._state };}
          throw error;
        }
      });
      return optimized.version === this.version ? this._sameSnapshot() : optimized;
    } finally {await discard();}
  }

  private async _optimize(options: OptimizeOptions): Promise<Self> {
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
      remove: bins.flat(), dataChange: false, retainStagedFilesOnConflict: options.retries !== 0,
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
