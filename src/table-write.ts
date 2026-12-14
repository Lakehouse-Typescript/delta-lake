import { setTimeout as delay } from 'node:timers/promises';
import type { SnapshotState } from './log.js';
import { DeltaError, requireDefined } from './errors.js';
import { clusteringDomain, clusteringProvider, compareRowsByClusteringColumns, parseClusteringColumns } from './clustering.js';
import { compactionBins, fastCompactionBatch } from './compaction.js';
import { DEFAULT } from './expressions.js';
import type { WriteExpressions } from './expressions.js';
import { normalizeReplacement } from './flat-row-normalizer.js';
import { requireColumns } from './column-projection.js';
import { DeltaCommitConflictError } from './log.js';
import { readDataBatches, readDataRows } from './parquet.js';
import { bindPartitionKey } from './partition.js';
import { bindPredicate } from './predicate.js';
import { bindRowFilter } from './row-filter.js';
import { checkWriter, columnMapping, columnMappingMaxId, type Action, type AddFile, type Metadata, type Protocol } from './protocol.js';
import { checkRow, minLong, normalizeField, normalizeRow, own, requireRow, rowNormalizer, setRowValue, validateSchema, type DeltaField, type DeltaSchema, type Row } from './schema.js';
import type { DeltaRow, DeltaWriteRow } from './schema-builder.js';
import { planSourceSchema } from './schema-evolution.js';
import { assignMapping, captureColumnarInput, preserveRowTracking, rowsFromColumns, type ColumnarAppend, type CompactionBatch, type RewriteEvent } from './writer.js';
import { isChangeType, materializedRowIdProperty, materializedRowCommitVersionProperty, rowTrackingProperties, rowTrackingFields, materializedTrackingFields, rowTrackingDefaults, materializeTrackedRow, clusteringFileIsSorted, transactionId, changed, preserveWriteExpressions, mergeIdentityHighWaterMarks, mergeKey } from './table-support.js';
import type { DeltaTable, DeleteOptions, WriteOptions, OverwriteOptions, ReplaceSchemaOptions, AppendOptions, MergeOptions, UpdateOptions } from './table.js';
import { schemaBackedReadRow } from './read-row.js';
import { DeltaTableRead } from './table-read.js';
import { throwIfAborted } from './progress.js';

type MergeEvolution = ReturnType<typeof planSourceSchema>;
type MergeSchemaChange = { schema: DeltaSchema; protocol: Protocol; metadata: Metadata; actions: Action[] };

const defaultAppendConflictRetries = 8;
const appendConflictRetryInitialDelayMs = 10;
const appendConflictRetryMaxDelayMs = 250;

async function waitForAppendConflictRetry(attempt: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  const maximumDelay = Math.min(
    appendConflictRetryInitialDelayMs * 2 ** attempt,
    appendConflictRetryMaxDelayMs,
  );
  const delayMs = Math.floor(Math.random() * (maximumDelay + 1));
  if (delayMs > 0) {
    await delay(delayMs, undefined, signal === undefined ? undefined : { signal });
  }
  signal?.throwIfAborted();
}

type WriteInput<Options, Field extends string, Fallback extends object> =
  [Options] extends [Readonly<Record<Field, infer Schema extends DeltaSchema>>] ? DeltaWriteRow<Schema> : Fallback;
type WriteResult<Options, Field extends string, Unchanged> = Field extends keyof Options
  ? [Options[Field]] extends [undefined] ? Unchanged : DeltaTable : Unchanged;
type OverwriteResult<Options, Unchanged> = [Options] extends [ReplaceSchemaOptions<infer Schema>]
  ? DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>> : WriteResult<Options, 'schema', Unchanged>;

interface MergeSetup {
  readonly schema: DeltaSchema;
  readonly nextSchema: DeltaSchema;
  readonly metadata: Metadata;
  readonly protocol: Protocol;
  readonly fields: readonly DeltaField[];
  readonly matched: NonNullable<MergeOptions['whenMatched']>;
  readonly unmatched: NonNullable<MergeOptions['whenNotMatched']>;
  readonly evolution: MergeEvolution | undefined;
  readonly extra: MergeSchemaChange | undefined;
  readonly expressions: WriteExpressions | undefined;
  readonly sourceByKey: Map<unknown, Row>;
  readonly withoutKeys: Row[];
  readonly normalizeOutput: (row: Row) => Row;
  readonly files: Iterable<AddFile, void, unknown>;
}

function validateMergePolicy<RowType extends object>(options: MergeOptions<RowType>): { matched: MergeSetup['matched']; unmatched: MergeSetup['unmatched'] } {
  if (!options.keys.length) {throw new DeltaError('INVALID_OPERATION', 'Delta merge requires at least one key column');}
  const matched = options.whenMatched ?? 'update';
  const unmatched = options.whenNotMatched ?? 'insert';
  if (!['update', 'delete', 'keep'].includes(matched) || !['insert', 'ignore'].includes(unmatched)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta merge policy');
  }
  return { matched, unmatched };
}

function validateMergeFields(schema: DeltaSchema, keys: readonly string[]): DeltaField[] {
  const fields = requireColumns(schema, keys);
  if (fields.some((field) => typeof field.type !== 'string' || field.type === 'binary'
    || field.type === 'variant' || field.type === 'void')) {
    throw new DeltaError('INVALID_OPERATION', 'Delta merge keys must be scalar, comparable columns');
  }
  return [...fields];
}

function validateEvolutionKeys(evolution: MergeEvolution | undefined, keys: readonly string[]): void {
  if (!evolution) {return;}
  const sourceNames = new Set(evolution.sourceColumns.values());
  const missing = keys.find((name) => !sourceNames.has(name));
  if (missing !== undefined) {throw new DeltaError('INVALID_OPERATION', `Missing Delta merge key in source schema: ${missing}`);}
}

function sourceNormalizer(
  schema: DeltaSchema, evolution: MergeEvolution | undefined, expressions: WriteExpressions | undefined,
): (row: Row) => Row {
  if (evolution) {return evolution.normalize;}
  const sourceColumns = new Set(schema.fields.map(({ name }) => name));
  if (expressions) {return (row) => {checkRow(row, sourceColumns); return row;};}
  return (row) => {
    checkRow(row, sourceColumns);
    const normalized: Row = {};
    for (const field of schema.fields) {
      if (Object.hasOwn(row, field.name)) {setRowValue(normalized, field.name, normalizeField(row, field));}
    }
    return normalized;
  };
}

function mergeSourceKey(
  row: Row, fields: readonly DeltaField[], keys: readonly string[], expressions: WriteExpressions | undefined,
): unknown {
  const values = expressions ? Object.fromEntries(fields.map((field) => {
    const value = own(row, field.name);
    return [field.name, value == null || value === DEFAULT ? null : normalizeField(row, field)];
  })) : row;
  return mergeKey(values, keys);
}

function collectMergeSourceRows(
  source: readonly Row[], keys: readonly string[], fields: readonly DeltaField[],
  evolution: MergeEvolution | undefined, normalize: (row: Row) => Row, expressions: WriteExpressions | undefined,
): { sourceByKey: Map<unknown, Row>; withoutKeys: Row[] } {
  const sourceByKey = new Map<unknown, Row>();
  const withoutKeys: Row[] = [];
  for (const input of source) {
    const row = normalize(input);
    const projected = evolution ? evolution.project(row) : row;
    const key = mergeSourceKey(projected, fields, keys, expressions);
    if (key === undefined) {withoutKeys.push(row); continue;}
    if (sourceByKey.has(key)) {throw new DeltaError('INVALID_OPERATION', 'Delta merge has multiple source rows for a key');}
    sourceByKey.set(key, row);
  }
  return { sourceByKey, withoutKeys };
}

function mergeSourceFiles(
  sourceByKey: ReadonlyMap<unknown, Row>, keys: readonly string[], schema: DeltaSchema,
  active: SnapshotState['active'], metadata: Metadata, protocol: Protocol,
): Iterable<AddFile, void, unknown> {
  if (!sourceByKey.size) {return [];}
  if (keys.length !== 1 || sourceByKey.size > 4096) {return active.values();}
  const membership = bindPredicate({ op: 'in', column: requireDefined(keys[0]), values: [...sourceByKey.keys()] }, schema);
  const partitions = new Set(metadata.partitionColumns);
  const mapping = columnMapping(protocol, metadata);
  return [...active.values()].filter((file) => membership.forFile(file, partitions, mapping) !== false);
}

function mergeTransform(setup: MergeSetup, seen: Set<unknown>): (row: Row) => Row | null | undefined {
  return (row) => {
    const key = mergeKey(row, setup.fields.map(({ name }) => name));
    const match = key === undefined ? undefined : setup.sourceByKey.get(key);
    if (!match) {return;}
    seen.add(requireDefined(key));
    if (setup.matched === 'keep') {return;}
    if (setup.matched === 'delete') {return null;}
    const patch = setup.evolution ? setup.evolution.merge(row, match) : match;
    if (setup.expressions) {return setup.expressions.update(row, patch);}
    return setup.normalizeOutput({ ...row, ...patch });
  };
}

function mergeInserts(setup: MergeSetup, seen: ReadonlySet<unknown>): Row[] {
  if (setup.unmatched !== 'insert') {return [];}
  const remaining = [...setup.sourceByKey].filter(([key]) => !seen.has(key)).map(([, row]) => row);
  const inserts = [...setup.withoutKeys, ...remaining];
  if (!setup.evolution && !setup.expressions) {return inserts;}
  return inserts.map((row) => setup.normalizeOutput(setup.evolution ? setup.evolution.project(row) : row));
}

function normalizeMergeChanges(changes: Row[], setup: MergeSetup): void {
  if (setup.nextSchema === setup.schema) {return;}
  for (let index = 0; index < changes.length; index++) {
    const { _change_type, ...row } = requireDefined(changes[index]);
    if (!isChangeType(_change_type)) {throw new DeltaError('INVALID_METADATA', 'Invalid Delta change type');}
    changes[index] = changed(setup.normalizeOutput(row), _change_type);
  }
}
export abstract class DeltaTableWrite<
  Self extends DeltaTableWrite<Self, RowType, WriteRow>, RowType extends object = Row, WriteRow extends object = RowType,
> extends DeltaTableRead<Self, RowType> {
  append<const Options extends AppendOptions = Omit<AppendOptions, 'sourceSchema'>>(
    rows: readonly WriteInput<NoInfer<Options>, 'sourceSchema', WriteRow>[], options?: Options,
  ): Promise<WriteResult<Options, 'sourceSchema', Self>>;
  async append(rows: readonly object[], options: AppendOptions = {}): Promise<object> {
    return this._append(Array.from(rows, requireRow), options);
  }

  appendColumnar<const Options extends AppendOptions = Omit<AppendOptions, 'sourceSchema'>>(
    input: ColumnarAppend<WriteInput<NoInfer<Options>, 'sourceSchema', WriteRow>>, options?: Options,
  ): Promise<WriteResult<Options, 'sourceSchema', Self>>;
  async appendColumnar(input: ColumnarAppend, options: AppendOptions = {}): Promise<object> {
    if (this._changeData()) {throw new DeltaError('INVALID_OPERATION', 'Columnar append currently supports tables without change data feed');}
    return this._append([], options, input);
  }

/** @internal */
protected async _append(rows: readonly Row[], options: AppendOptions, columnar?: ColumnarAppend): Promise<Self> {
    const transaction = transactionId(options.transaction);
    const retries = options.retries ?? defaultAppendConflictRetries;
    if (!Number.isSafeInteger(retries) || retries < 0) {throw new DeltaError('INVALID_ARGUMENT', 'Append retries must be a non-negative integer');}
    let table: Self = this._sameSnapshot();
    for (let attempt = 0; ; attempt++) {
      if (table._state.metadata.id !== this._state.metadata.id) {throw new DeltaError('COMMIT_CONFLICT', 'Delta table identity changed during append');}
      if (transaction && (table.transactionVersion(transaction.appId) ?? minLong - 1n) >= BigInt(transaction.version)) {return table;}
      if (columnar === undefined && rows.length === 0 && !transaction && options.sourceSchema === undefined) {return table;}
      try {
        if (columnar !== undefined) {
          if (table._changeData()) {throw new DeltaError('INVALID_OPERATION', 'Columnar append currently supports tables without change data feed');}
          columnar = captureColumnarInput(columnar);
        }
        if (options.sourceSchema === undefined) {
          return await table._write('WRITE', rows, { mode: 'Append' }, options, { transaction, columnar });
        }
        const { schema, protocol, metadata } = table._state;
        const evolution = planSourceSchema(schema, options.sourceSchema, protocol, metadata);
        const extra = evolution.schema === schema ? {} : table._schemaChange(evolution.schema, evolution.configuration);
        if (columnar) {
          const columns = Object.fromEntries(Object.entries(columnar.columns).map(([name, vector]) => {
            const target = evolution.sourceColumns.get(name);
            if (target === undefined) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta source column: ${name}`);}
            return [target, vector];
          }));
          return await table._write('WRITE', [], { mode: 'Append' }, options, {
            ...extra, transaction, columnar: { ...columnar, columns },
          });
        }
        const incoming = Array.from(rows, (row) => evolution.project(evolution.normalize(row)));
        if (incoming.length === 0 && evolution.schema === schema && !transaction) {return table;}
        return await table._write('WRITE', incoming, { mode: 'Append' }, options, { ...extra, transaction });
      } catch (error) {
        if (!(error instanceof DeltaCommitConflictError) || attempt >= retries) {throw error;}
        await waitForAppendConflictRetry(attempt, options.signal);
        table = await table._refreshForWrite();
      }
    }
  }

  overwrite<const Options extends OverwriteOptions<RowType> = Exclude<
    OverwriteOptions<RowType>, ReplaceSchemaOptions
  >>(
    rows: readonly WriteInput<NoInfer<Options>, 'schema', WriteRow>[], options?: Options,
  ): Promise<OverwriteResult<Options, Self>>;
  async overwrite(rows: readonly Row[], options: OverwriteOptions<RowType> = {}): Promise<object> {
    return this._overwrite(rows, options);
  }

/** @internal */
protected async _overwrite(rows: readonly Row[], options: OverwriteOptions<RowType>): Promise<Self> {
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
      ...(await this.read()).map((row) => changed(requireRow(row), 'delete')),
      ...materialized.map((row) => changed(expressions ? row : normalizeRow(row, this._state.schema), 'insert')),
    ] : undefined;
    return this._rewrite('WRITE', materialized, { mode: 'Overwrite' }, options, changes, expressions);
  }

  overwriteColumnar<const Options extends OverwriteOptions<RowType> = Exclude<
    OverwriteOptions<RowType>, ReplaceSchemaOptions
  >>(
    input: ColumnarAppend<WriteInput<NoInfer<Options>, 'schema', WriteRow>>, options?: Options,
  ): Promise<OverwriteResult<Options, Self>>;
  async overwriteColumnar(input: ColumnarAppend, options: OverwriteOptions<RowType> = {}): Promise<object> {
    if (options.where !== undefined || options.dynamicPartitions === true || options.schema !== undefined) {
      const schema = options.schema ?? this._state.schema;
      return this._overwrite(rowsFromColumns(input, schema), options);
    }
    this._checkRewrite();
    if (this._changeData()) {throw new DeltaError('INVALID_OPERATION', 'Columnar overwrite currently supports tables without change data feed');}
    return this._write('WRITE', [], { mode: 'Overwrite' }, options, {
      remove: [...this._state.active.values()], columnar: captureColumnarInput(input),
    });
  }

/** @internal */
protected async _overwriteSelected(rows: readonly Row[], options: OverwriteOptions<RowType>): Promise<Self> {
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
    const scan = async function* (file: AddFile): AsyncGenerator<Row, void, unknown> {
      if (!tracking) {
        yield* readDataRows(storage, file, schema.fields, metadata.partitionColumns, mapping);
        return;
      }
      const positions: number[] = [];
      const defaults = rowTrackingDefaults(file);
      for await (const sourceBatch of readDataBatches(storage, file, [...schema.fields, ...trackingFields],
        metadata.partitionColumns, mapping, undefined, {
          unmappedFields: new Set(trackingFields), onPhysicalRow: (position) => positions.push(position),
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
    const matches = where === undefined
      ? undefined
      : bindRowFilter(where, schema, 'overwrite filter', options.timeZone).matches;

    if (matches) {
      if (incoming.some((row) => !matches(schemaBackedReadRow<RowType>(row)))) {throw new DeltaError('INVALID_OPERATION', 'Incoming rows do not satisfy the overwrite predicate');}
      for (const file of active.values()) {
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
        if (!replaced.has(key.forFile(file.partitionValues))) {continue;}
        remove.push(file);
        if (changes) {for await (const row of scan(file)) {changes.push(changed(row, 'delete'));}}
      }
    }
    if (!remove.length && !added.length) {return this._sameSnapshot();}
    return this._write('WRITE', added, { mode: 'Overwrite' }, options, { remove, changes, writeExpressions: expressions });
  }

async delete(options: DeleteOptions<RowType>): Promise<Self> {
    const where = options?.where;
    const expressions = this._checkRewrite();
    if (!where) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta delete predicate');}
    const plan = await this._collectRewrites(() => null, where, this._state.active.values(), expressions, options.timeZone);
    return this._write('DELETE', [], {}, options, { ...plan, writeExpressions: expressions });
  }

async update(options: UpdateOptions<RowType>): Promise<Self> {
    const where = options?.where;
    const values = options?.values;
    const expressions = this._checkRewrite();
    if (!where) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta update predicate');}
    if (values === undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta update values');}
    const normalize = normalizeReplacement(this._state.schema);
    const plan = await this._collectRewrites((row) => {
      const patch = typeof values === 'function' ? values(schemaBackedReadRow<RowType>(row)) : values;
      return expressions ? expressions.update(row, patch) : normalize({ ...row, ...patch });
    }, where, this._state.active.values(), expressions, options.timeZone);
    return this._write('UPDATE', [], {}, options, { ...plan, writeExpressions: expressions });
  }

/** @internal */
protected _prepareMerge(source: readonly Row[], options: MergeOptions<RowType>): MergeSetup {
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
  ): Promise<WriteResult<Options, 'sourceSchema', Self>>;
  async merge(source: readonly Row[], options: MergeOptions<RowType>): Promise<object> {
    const setup = this._prepareMerge(source, options);
    const seen = new Set<unknown>();
    const plan = await this._collectRewrites(mergeTransform(setup, seen), undefined, setup.files, setup.expressions);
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
    if (inserts.length) {yield { type: 'rows', rows: inserts };}
    if (changeData && inserts.length) {
      yield { type: 'changes', rows: inserts.map((row) => changed(row, 'insert')) };
    }
  })();
  return this._write('MERGE', [], {}, options, {
    ...setup.extra, rewriteEvents, writeExpressions: setup.expressions,
  });
  }

async optimize(options: WriteOptions & { readonly copyRowGroups?: boolean } = {}): Promise<Self> {
    throwIfAborted(options.signal);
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
