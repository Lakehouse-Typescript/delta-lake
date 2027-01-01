import { DeltaError, requireDefined } from './errors.js';
import { clusteringDomain, parseClusteringColumns, type ClusteringColumn } from './clustering.js';
import { checkpointIfDue } from './checkpoint-write.js';
import { prepareDeletionVector } from './deletion-vector-write.js';
import { hasIdentityMetadata } from './expressions.js';
import type { WriteExpressions } from './expressions.js';
import { assertSnapshotIdentity, nextInCommitTimestamp, readCommit, snapshotAfterCommit } from './log.js';
import { readDataBatches } from './parquet.js';
import type { bindPredicate, RowFilter, RowPredicate } from './predicate.js';
import { bindRowFilter } from './row-filter.js';
import { checkWriter, columnMapping, inCommitTimestampsEnabled, schemaJson, protocolWithFeatures, versionNumber, changeDataEnabled, deletionVectorsEnabled, readSchema } from './protocol.js';
import type { Action, AddFile, Metadata, Protocol, TransactionId } from './protocol.js';
import { containsType } from './schema.js';
import type { DeltaField, DeltaSchema, Row } from './schema.js';
import type { DeltaStorage } from './storage.js';
import { checkChangeColumns, commitPlan, getRowTrackingValues, preserveRowTracking } from './writer.js';
import type { ColumnarBatch, CompactionBatch, RewriteEvent } from './writer.js';
import { statsForDeletionVector } from './statistics.js';
import { durabilityProperty, clockProperties, checkWriteDurability, usesInvariants, materializedRowIdProperty, materializedRowCommitVersionProperty, rowTrackingProperties, rowTrackingFields, materializedTrackingFields, rowTrackingDefaults, materializeTrackedRow, rowIdHighWaterMark, validatedRowTrackingStates, validateRowIdHighWaterMark, changed, preserveWriteExpressions, type RowTrackingDefaults } from './table-support.js';
import type { WriteOptions } from './table.js';
import { schemaBackedReadRow } from './read-row.js';
import { DeltaTableCore } from './table-core.js';
import { throwIfAborted } from './progress.js';
import type { RowMetrics } from './operation-metrics.js';

function schemaProtocol(schema: DeltaSchema, baseProtocol: Protocol): Protocol {
  const readers: string[] = [];
  const writers: string[] = [];
  const promoteTimestamp = containsType(schema, 'timestamp_ntz') && !baseProtocol.readerFeatures?.includes('timestampNtz');
  const promoteVariant = containsType(schema, 'variant') && !baseProtocol.readerFeatures?.includes('variantType');
  const identitySupported = baseProtocol.minWriterVersion === 7
    ? baseProtocol.writerFeatures?.includes('identityColumns') === true : baseProtocol.minWriterVersion >= 6;
  const promoteIdentity = hasIdentityMetadata(schema) && !identitySupported;
  const addInvariant = (baseProtocol.minWriterVersion === 7 || promoteTimestamp) && usesInvariants(schema)
    && !baseProtocol.writerFeatures?.includes('invariants');
  if (promoteTimestamp) {readers.push('timestampNtz');}
  if (promoteVariant) {readers.push('variantType');}
  if (addInvariant) {writers.push('invariants');}
  if (promoteIdentity) {writers.push('identityColumns');}
  return readers.length || writers.length ? protocolWithFeatures(baseProtocol, readers, writers) : baseProtocol;
}

type BoundRowPredicate = ReturnType<typeof bindPredicate>;
type RowTrackingFields = ReturnType<typeof rowTrackingFields>;

interface RewriteVector {
  positions: number[];
  previous: number[];
  selected: number[];
  physicalRows: bigint;
}

interface RewriteContext<RowType extends object = Row> {
  readonly storage: DeltaStorage;
  readonly schema: DeltaSchema;
  readonly metadata: Metadata;
  readonly mapping: ReturnType<typeof columnMapping>;
  readonly tracking: RowTrackingFields | undefined;
  readonly trackingFields: DeltaField[];
  readonly bound: BoundRowPredicate | undefined;
  readonly candidates: BoundRowPredicate['bindColumns'] | undefined;
  readonly callback: RowPredicate<RowType> | undefined;
  readonly transform: (row: Row) => Row | null | undefined;
  readonly expressions: WriteExpressions | undefined;
  readonly cdf: boolean;
  readonly useVectors: boolean;
  readonly signal: AbortSignal | undefined;
}

function trackedRewriteRows(
  sourceBatch: Row[], positions: number[], file: AddFile, tracking: RowTrackingFields | undefined,
  defaults: RowTrackingDefaults | undefined,
): Row[] {
  if (!tracking) {return sourceBatch;}
  const rowDefaults = requireDefined(defaults);
  return sourceBatch.map((source, index) => {
    const { row, rowId, rowCommitVersion } = materializeTrackedRow(
      source, positions[index], file, tracking, rowDefaults,
    );
    preserveRowTracking(row, { rowId, rowCommitVersion });
    return row;
  });
}

function transformRewriteBatch<RowType extends object>(
  rows: Row[], vector: RewriteVector | undefined, context: RewriteContext<RowType>,
): { replacement: Row[]; changes: Row[]; touched: boolean } {
  const replacement: Row[] = [];
  const changes: Row[] = [];
  // Vector rewrites already applied bound predicates before projecting rows.
  const select = vector ? undefined : context.bound?.bindColumns(({ name }) => (index) => requireDefined(rows[index])[name]);
  let touched = false;
  for (let index = 0; index < rows.length; index++) {
    const trackedRow = requireDefined(rows[index]);
    const row: Row = { ...trackedRow };
    const values = getRowTrackingValues(trackedRow);
    if (values) {preserveRowTracking(row, values);}
    const selected = context.callback
      ? context.callback(schemaBackedReadRow<RowType>(row)) : !select || select(index) === true;
    const next = selected ? context.transform(row) : undefined;
    if (next === undefined) {
      if (!vector) {replacement.push(preserveWriteExpressions(row, context.expressions));}
      continue;
    }
    touched = true;
    if (vector) {vector.selected.push(requireDefined(vector.positions[index]));}
    if (next !== null) {
      if (context.tracking && values?.rowId !== undefined) {preserveRowTracking(next, { rowId: values.rowId });}
      replacement.push(next);
    }
    if (context.cdf) {
      if (next === null) {changes.push(changed(row, 'delete'));}
      else {changes.push(changed(row, 'update_preimage'), changed(next, 'update_postimage'));}
    }
  }
  return { replacement, changes, touched };
}

function rewriteVectorAction(
  file: AddFile, vector: RewriteVector | undefined,
): { action?: Action; sidecar?: { key: string; bytes: Uint8Array } } {
  if (!vector) {return {};}
  // Projection can skip visible rows. Use the validated physical count from the scan footer.
  const count = vector.physicalRows;
  const deleted = BigInt(vector.previous.length + vector.selected.length);
  if (deleted > count || vector.previous.length !== Number(file.deletionVector?.cardinality ?? 0)) {
    throw new DeltaError('INVALID_OPERATION', `Invalid physical row positions in Delta data file ${file.path}`);
  }
  if (deleted === count) {return {};}
  const prepared = prepareDeletionVector(vector.previous.concat(vector.selected));
  const { stats_parsed: _, ...add } = file;
  return {
    action: { add: { ...add, dataChange: true, deletionVector: prepared.descriptor, stats: statsForDeletionVector(file, count, true) } },
    ...(prepared.sidecar === undefined ? {} : { sidecar: prepared.sidecar }),
  };
}

async function* rewriteFile<RowType extends object>(context: RewriteContext<RowType>, file: AddFile): AsyncGenerator<RewriteEvent, void, unknown> {
  throwIfAborted(context.signal);
  const match = context.bound ? context.bound.forFile(file, new Set(context.metadata.partitionColumns), context.mapping) : true;
  if (match === false) {return;}
  yield { type: 'begin', file };
  const positions: number[] = [];
  const vector: RewriteVector | undefined = context.useVectors
    ? { positions, previous: [], selected: [], physicalRows: 0n } : undefined;
  const fields = [...context.schema.fields, ...context.trackingFields];
  const selection = {
    signal: context.signal,
    ...(context.tracking ? { unmappedFields: new Set(context.trackingFields) } : {}),
    ...(context.tracking || vector ? { onPhysicalRow: (index: number) => positions.push(index) } : {}),
    ...(vector ? {
      onRowCount: (count: bigint) => {vector.physicalRows = count;},
      onMaskedRow: (index: number) => vector.previous.push(index),
    } : {}),
    filter: context.candidates && {
      projection: new Set(fields), nullOnly: new Set<DeltaField>(), bindColumns: context.candidates,
      // Copy-on-write retains all rows in touched files. Vectors retain non-matches in place.
      fileOnly: !vector,
      ...(vector && context.bound ? { mayMatch: context.bound.mayMatch } : {}),
    },
  };
  const defaults = context.tracking ? rowTrackingDefaults(file) : undefined;
  let touched = false;
  for await (const sourceBatch of readDataBatches(
    context.storage, file, fields, context.metadata.partitionColumns, context.mapping, undefined, selection,
  )) {
    throwIfAborted(context.signal);
    const rows = trackedRewriteRows(sourceBatch, positions, file, context.tracking, defaults);
    const batch = transformRewriteBatch(rows, vector, context);
    positions.length = 0;
    touched ||= batch.touched;
    if (batch.replacement.length) {yield { type: 'rows', rows: batch.replacement };}
    if (batch.changes.length) {yield { type: 'changes', rows: batch.changes };}
  }
  if (!touched) {yield { type: 'finish', file, touched: false }; return;}
  const vectorResult = rewriteVectorAction(file, vector);
  yield {
    type: 'finish', file, touched: true,
    ...(vectorResult.action ? { actions: [vectorResult.action] } : {}),
    ...(vectorResult.sidecar ? { sidecars: [vectorResult.sidecar] } : {}),
  };
}

export abstract class DeltaTableOperations<Self extends DeltaTableOperations<Self>> extends DeltaTableCore<Self> {
/** @internal */
protected _schemaChange(
    schema: DeltaSchema, configuration = this._state.metadata.configuration, partitionColumns = this._state.metadata.partitionColumns,
    baseProtocol = this._state.protocol,
  ): { schema: DeltaSchema; protocol: Protocol; metadata: Metadata; actions: Action[] } {
    const previous = this._state.protocol;
    const protocol = schemaProtocol(schema, baseProtocol);
    const metadata = { ...this._state.metadata, configuration, partitionColumns, schemaString: schemaJson(schema) };
    if (this._changeData()) {checkChangeColumns(schema);}
    readSchema(protocol, metadata);
    if (protocol.writerFeatures?.includes('rowTracking') && (rowTrackingProperties(protocol, metadata).enabled
      || configuration[materializedRowIdProperty] || configuration[materializedRowCommitVersionProperty])) {
      rowTrackingFields(protocol, metadata, schema);
    }
    const actions: Action[] = protocol === previous ? [] : [{ protocol }];
    actions.push({ metaData: metadata });
    return { schema, protocol, metadata, actions };
  }

/** @internal */
protected _changeData(): boolean {
    return changeDataEnabled(this._state.protocol, this._state.metadata);
  }

/** @internal */
protected _checkRewrite(timeZone?: string) {
    const { protocol, metadata, schema, active } = this._state;
    return checkWriter(protocol, metadata, schema, active.size > 0, timeZone);
  }

/** @internal */
protected async _collectRewrites<FilterRow extends object = Row>(
    transform: (row: Row) => Row | null | undefined, where?: RowFilter<FilterRow>,
    files: Iterable<AddFile, void, unknown> = this._state.active.values(),
    expressions?: WriteExpressions,
    timeZone = 'UTC',
    signal?: AbortSignal,
    candidates?: BoundRowPredicate['bindColumns'],
  ): Promise<{ rewriteEvents: AsyncIterable<RewriteEvent, void, unknown>; rowMetrics: RowMetrics }> {
    const { schema, protocol, metadata } = this._state;
    const tracking = rowTrackingProperties(protocol, metadata).enabled ? rowTrackingFields(protocol, metadata, schema) : undefined;
    const filter = bindRowFilter(where, schema, 'write filter', timeZone);
    const rowMetrics = { updated: 0, deleted: 0 };
    const measuredTransform = (row: Row): Row | null | undefined => {
      const result = transform(row);
      if (result === null) {rowMetrics.deleted++;}
      else if (result !== undefined) {rowMetrics.updated++;}
      return result;
    };
    const context: RewriteContext<FilterRow> = {
      storage: this._storage, schema, metadata, mapping: columnMapping(protocol, metadata), tracking,
      trackingFields: materializedTrackingFields(tracking), bound: filter.bound,
      candidates: filter.callback ? undefined : candidates ?? filter.bound?.bindColumns,
      callback: filter.callback, transform: measuredTransform, expressions,
      cdf: this._changeData(), useVectors: deletionVectorsEnabled(protocol, metadata), signal,
    };
    const rewriteEvents = (async function* () {
      for (const file of files) {yield* rewriteFile(context, file);}
    })();
    return { rewriteEvents, rowMetrics };
  }

/** @internal */
protected _rewrite(
    operation: string, rows: readonly Row[], parameters: Record<string, string>, options: WriteOptions,
    changes?: readonly Row[], writeExpressions?: WriteExpressions,
  ): Promise<Self> {
    return this._write(operation, rows, parameters, options, {
      remove: [...this._state.active.values()], changes, writeExpressions,
    });
  }

/** @internal */
protected async _write(
    operation: string, rows: readonly Row[], parameters: Record<string, string>, options: WriteOptions,
    extra: {
      remove?: readonly AddFile[] | undefined;
      changes?: readonly Row[] | undefined;
      transaction?: TransactionId | undefined;
      metadata?: Metadata | undefined;
      protocol?: Protocol | undefined;
      schema?: DeltaSchema | undefined;
      actions?: readonly Action[] | undefined;
      sidecars?: readonly { readonly key: string; readonly bytes: Uint8Array }[] | undefined;
      dataChange?: boolean | undefined;
      columnar?: ColumnarBatch | undefined;
      columnarBatches?: import('./streaming-batches.js').BatchSource | undefined;
      readonly bufferOptions?: import('./streaming-batches.js').BufferOptions | undefined;
      readonly deletedRows?: AsyncIterable<object, void, unknown> | undefined;
      rowMetrics?: RowMetrics | undefined;
      compaction?: AsyncIterable<CompactionBatch, void, unknown> | undefined;
      rewriteEvents?: AsyncIterable<RewriteEvent, void, unknown> | undefined;
      allowRowTrackingHighWaterMarkAdvance?: boolean | undefined;
      writeExpressions?: WriteExpressions | undefined;
      clusteringColumns?: readonly ClusteringColumn[] | undefined;
      clusteringProvider?: string | undefined;
      retainStagedFilesOnConflict?: boolean | undefined;
      reusedFileMetrics?: { readonly rows: number; readonly bytes: number } | undefined;
    } = {},
  ): Promise<Self> {
    throwIfAborted(options.signal);
    const version = versionNumber(this.version + 1n);
    const base = this._state;
    checkWriteDurability(this._storage, base.metadata);
    const protocol = extra.protocol ?? base.protocol;
    let metadata = extra.metadata ?? base.metadata;
    let metadataActions = extra.actions;
    if (metadata.configuration[durabilityProperty] !== base.metadata.configuration[durabilityProperty]) {
      throw new DeltaError('INVALID_OPERATION', 'Delta table write durability cannot change in a commit');
    }
    let inCommitTimestamp: number | undefined;
    if (inCommitTimestampsEnabled(protocol, metadata)) {
      inCommitTimestamp = await nextInCommitTimestamp(this._storage, base);
      if (!inCommitTimestampsEnabled(base.protocol, base.metadata)) {
        metadata = { ...metadata, configuration: {
          ...metadata.configuration, [clockProperties[1]]: version.toString(), [clockProperties[2]]: String(inCommitTimestamp),
        } };
        metadataActions = [...(metadataActions ?? []).filter((action) => !action.metaData), { metaData: metadata }];
      }
    }
    const schema = extra.schema ?? base.schema;
    const clusteringColumns = extra.clusteringColumns ?? (protocol.writerFeatures?.includes('clustering')
      ? parseClusteringColumns(base.domainMetadata.get(clusteringDomain), schema, columnMapping(protocol, metadata))
      : undefined);
    const trackingState = rowTrackingProperties(protocol, metadata);
    if (trackingState.enabled
      || metadata.configuration[materializedRowIdProperty] !== undefined
      || metadata.configuration[materializedRowCommitVersionProperty] !== undefined) {
      rowTrackingFields(protocol, metadata, schema);
    }
    if (base.protocol.writerFeatures?.includes('rowTracking') && !trackingState.suspended) {
      const baseTrackingEnabled = rowTrackingProperties(base.protocol, base.metadata).enabled;
      await validateRowIdHighWaterMark(this._storage, base, baseTrackingEnabled && trackingState.enabled);
    }
    const actions = await commitPlan(this._storage, {
      operation, parameters, version, maxRowsPerFile: options.maxRowsPerFile, maxStringBytes: options.maxStringBytes, timeZone: options.timeZone,
      onProgress: options.onProgress, signal: options.signal,
      ...extra, rows, protocol, metadata, schema, actions: metadataActions, inCommitTimestamp,
      rowIdHighWaterMark: rowIdHighWaterMark(base),
      rowTrackingDomainMetadataPresent: base.domainMetadata.has('delta.rowTracking'),
      ...(clusteringColumns === undefined ? {} : { clusteringColumns }),
      ...(extra.clusteringProvider === undefined ? {} : { clusteringProvider: extra.clusteringProvider }),
      beforeStage: async () => {
        throwIfAborted(options.signal);
        await assertSnapshotIdentity(this._storage, base);
        if (base.recentCommits.has(base.version)) {await readCommit(this._storage, base.version);}
      },
    });
    if (!actions.length) {return this._sameSnapshot();}
    const state = snapshotAfterCommit(version, actions, base);
    if (protocol.writerFeatures?.includes('rowTracking') && !trackingState.suspended) {
      validatedRowTrackingStates.set(state, trackingState.enabled);
    }
    await checkpointIfDue(this._storage, state);
    return this._newSnapshot(state);
  }
}
