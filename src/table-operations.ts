import { DeltaError, requireDefined } from './errors.js';
import { clusteringDomain, parseClusteringColumns, type ClusteringColumn } from './clustering.js';
import { checkpointIfDue } from './checkpoint-write.js';
import { prepareDeletionVector } from './deletion-vector-write.js';
import { hasIdentityMetadata } from './expressions.js';
import type { WriteExpressions } from './expressions.js';
import { assertSnapshotIdentity, nextInCommitTimestamp, snapshotAfterCommit } from './log.js';
import { readDataBatches, dataFileRowCount } from './parquet.js';
import { bindPredicate } from './predicate.js';
import type { Predicate } from './predicate.js';
import { checkWriter, columnMapping, inCommitTimestampsEnabled, json, protocolWithFeatures, versionNumber, changeDataEnabled, deletionVectorsEnabled, readSchema } from './protocol.js';
import type { Action, AddFile, Metadata, Protocol, TransactionId } from './protocol.js';
import { containsType, own } from './schema.js';
import type { DeltaField, DeltaSchema, Row } from './schema.js';
import type { DeltaStorage } from './storage.js';
import { checkChangeColumns, commitPlan, getRowTrackingValues, preserveRowTracking } from './writer.js';
import type { ColumnarAppend, CompactionBatch } from './writer.js';
import { statsForDeletionVector } from './statistics.js';
import { durabilityProperty, clockProperties, checkWriteDurability, usesInvariants, materializedRowIdProperty, materializedRowCommitVersionProperty, rowTrackingProperties, rowTrackingFields, materializedTrackingFields, trackingNonNegativeLong, defaultRowId, rowIdHighWaterMark, validatedRowTrackingStates, validateRowIdHighWaterMark, changed, preserveWriteExpressions } from './table-support.js';
import type { RowPredicate, WriteOptions } from './table.js';
import { DeltaTableCore } from './table-core.js';
import { throwIfAborted } from './progress.js';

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
  visible: number;
}

interface RewriteContext {
  readonly storage: DeltaStorage;
  readonly schema: DeltaSchema;
  readonly metadata: Metadata;
  readonly mapping: ReturnType<typeof columnMapping>;
  readonly tracking: RowTrackingFields | undefined;
  readonly trackingFields: DeltaField[];
  readonly bound: BoundRowPredicate | undefined;
  readonly callback: RowPredicate | undefined;
  readonly transform: (row: Row) => Row | null | undefined;
  readonly expressions: WriteExpressions | undefined;
  readonly cdf: boolean;
  readonly useVectors: boolean;
}

interface RewriteFileResult {
  readonly touched: boolean;
  readonly remove?: AddFile;
  readonly rows: Row[];
  readonly changes: Row[];
  readonly actions: Action[];
  readonly sidecars: { key: string; bytes: Uint8Array }[];
}

function trackedRewriteRows(
  sourceBatch: Row[], positions: number[], file: AddFile, tracking: RowTrackingFields | undefined,
  baseRowId: bigint | undefined, defaultCommitVersion: bigint | undefined,
): Row[] {
  if (!tracking) {return sourceBatch;}
  return sourceBatch.map((source, index) => {
    const position = positions[index];
    if (position === undefined) {throw new DeltaError('INVALID_METADATA', 'Delta row tracking could not match rows to physical positions');}
    const row: Row = { ...source };
    const rowId = (tracking.id ? trackingNonNegativeLong(own(source, tracking.id.name), 'materialized row ID') : undefined)
      ?? defaultRowId(baseRowId, position);
    const rowCommitVersion = (tracking.commitVersion
      ? trackingNonNegativeLong(own(source, tracking.commitVersion.name), 'materialized row commit version') : undefined)
      ?? defaultCommitVersion;
    if (rowId === undefined || rowCommitVersion === undefined) {
      throw new DeltaError('INVALID_METADATA', `Delta row tracking metadata is missing for ${file.path}`);
    }
    if (tracking.id) {delete row[tracking.id.name];}
    if (tracking.commitVersion) {delete row[tracking.commitVersion.name];}
    preserveRowTracking(row, { rowId, rowCommitVersion });
    return row;
  });
}

function transformRewriteBatch(
  rows: Row[], vector: RewriteVector | undefined, context: RewriteContext,
): { replacement: Row[]; changes: Row[]; touched: boolean } {
  const replacement: Row[] = [];
  const changes: Row[] = [];
  const select = context.bound?.bindColumns(({ name }) => (index) => requireDefined(rows[index])[name]);
  let touched = false;
  for (let index = 0; index < rows.length; index++) {
    const trackedRow = requireDefined(rows[index]);
    const row: Row = { ...trackedRow };
    const values = getRowTrackingValues(trackedRow);
    if (values) {preserveRowTracking(row, values);}
    const selected = context.callback ? context.callback(row) : !select || select(index) === true;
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

async function rewriteVectorAction(
  storage: DeltaStorage, file: AddFile, vector: RewriteVector | undefined,
): Promise<{ action?: Action; sidecar?: { key: string; bytes: Uint8Array } }> {
  if (!vector || vector.selected.length >= vector.visible) {return {};}
  const count = await dataFileRowCount(storage, file);
  if (count !== BigInt(vector.visible + vector.previous.length)
    || vector.previous.length !== Number(file.deletionVector?.cardinality ?? 0)) {
    throw new DeltaError('INVALID_OPERATION', `Invalid physical row positions in Delta data file ${file.path}`);
  }
  const prepared = prepareDeletionVector(vector.previous.concat(vector.selected));
  const { stats_parsed: _, ...add } = file;
  return {
    action: { add: { ...add, dataChange: true, deletionVector: prepared.descriptor, stats: statsForDeletionVector(file, count, true) } },
    ...(prepared.sidecar === undefined ? {} : { sidecar: prepared.sidecar }),
  };
}

async function collectRewriteFile(context: RewriteContext, file: AddFile): Promise<RewriteFileResult> {
  const match = context.bound ? context.bound.forFile(file, new Set(context.metadata.partitionColumns), context.mapping) : true;
  if (match === false) {return { touched: false, rows: [], changes: [], actions: [], sidecars: [] };}
  const replacement: Row[] = [];
  const changes: Row[] = [];
  const positions: number[] = [];
  const vector: RewriteVector | undefined = context.useVectors
    ? { positions: [], previous: [], selected: [], visible: 0 } : undefined;
  const selection = vector || context.tracking ? {
    ...(context.tracking ? { unmappedFields: new Set(context.trackingFields) } : {}),
    onPhysicalRow: (index: number) => {
      positions.push(index);
      if (vector) {vector.positions.push(index);}
    },
    ...(vector ? { onMaskedRow: (index: number) => vector.previous.push(index) } : {}),
  } : undefined;
  const fields = [...context.schema.fields, ...context.trackingFields];
  const baseRowId = context.tracking ? trackingNonNegativeLong(file.baseRowId, 'baseRowId') : undefined;
  const defaultCommitVersion = context.tracking
    ? trackingNonNegativeLong(file.defaultRowCommitVersion, 'defaultRowCommitVersion') : undefined;
  let touched = false;
  for await (const sourceBatch of readDataBatches(
    context.storage, file, fields, context.metadata.partitionColumns, context.mapping, undefined, selection,
  )) {
    const rows = trackedRewriteRows(sourceBatch, positions, file, context.tracking, baseRowId, defaultCommitVersion);
    positions.length = 0;
    const batch = transformRewriteBatch(rows, vector, context);
    replacement.push(...batch.replacement);
    changes.push(...batch.changes);
    touched ||= batch.touched;
    if (vector) {
      vector.visible += rows.length;
      vector.positions.length = 0;
    }
  }
  if (!touched) {return { touched: false, rows: [], changes, actions: [], sidecars: [] };}
  const vectorResult = await rewriteVectorAction(context.storage, file, vector);
  return {
    touched, remove: file, rows: replacement, changes,
    actions: vectorResult.action ? [vectorResult.action] : [],
    sidecars: vectorResult.sidecar ? [vectorResult.sidecar] : [],
  };
}

export abstract class DeltaTableOperations<Self extends DeltaTableOperations<Self>> extends DeltaTableCore<Self> {
protected _schemaChange(
    schema: DeltaSchema, configuration = this._state.metadata.configuration, partitionColumns = this._state.metadata.partitionColumns,
    baseProtocol = this._state.protocol,
  ): { schema: DeltaSchema; protocol: Protocol; metadata: Metadata; actions: Action[] } {
    const previous = this._state.protocol;
    const protocol = schemaProtocol(schema, baseProtocol);
    const metadata = { ...this._state.metadata, configuration, partitionColumns, schemaString: json(schema) };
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

protected _changeData(): boolean {
    return changeDataEnabled(this._state.protocol, this._state.metadata);
  }

protected _checkRewrite() {
    const { protocol, metadata, schema, active } = this._state;
    return checkWriter(protocol, metadata, schema, active.size > 0);
  }

protected async _collectRewrites(
    transform: (row: Row) => Row | null | undefined, where?: RowPredicate | Predicate,
    files: Iterable<AddFile, void, unknown> = this._state.active.values(),
    expressions?: WriteExpressions,
  ): Promise<{
    remove: AddFile[]; rows: Row[]; changes: Row[]; actions: Action[]; sidecars: { key: string; bytes: Uint8Array }[];
  }> {
    const { schema, protocol, metadata } = this._state;
    const tracking = rowTrackingProperties(protocol, metadata).enabled ? rowTrackingFields(protocol, metadata, schema) : undefined;
    const context: RewriteContext = {
      storage: this._storage, schema, metadata, mapping: columnMapping(protocol, metadata), tracking,
      trackingFields: materializedTrackingFields(tracking), bound: where && typeof where !== 'function' ? bindPredicate(where, schema) : undefined,
      callback: typeof where === 'function' ? where : undefined, transform, expressions,
      cdf: this._changeData(), useVectors: deletionVectorsEnabled(protocol, metadata),
    };
    const result: {
      remove: AddFile[]; rows: Row[]; changes: Row[]; actions: Action[]; sidecars: { key: string; bytes: Uint8Array }[];
    } = { remove: [], rows: [], changes: [], actions: [], sidecars: [] };
    for (const file of files) {
      const collected = await collectRewriteFile(context, file);
      if (!collected.touched) {continue;}
      if (collected.remove) {result.remove.push(collected.remove);}
      result.rows.push(...collected.rows);
      result.changes.push(...collected.changes);
      result.actions.push(...collected.actions);
      result.sidecars.push(...collected.sidecars);
    }
    return result;
  }

protected _rewrite(
    operation: string, rows: readonly Row[], parameters: Record<string, string>, options: WriteOptions,
    changes?: readonly Row[], writeExpressions?: WriteExpressions,
  ): Promise<Self> {
    return this._write(operation, rows, parameters, options, {
      remove: [...this._state.active.values()], changes, writeExpressions,
    });
  }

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
      columnar?: ColumnarAppend | undefined;
      compaction?: AsyncIterable<CompactionBatch, void, unknown> | undefined;
      allowRowTrackingHighWaterMarkAdvance?: boolean | undefined;
      writeExpressions?: WriteExpressions | undefined;
      clusteringColumns?: readonly ClusteringColumn[] | undefined;
      clusteringProvider?: string | undefined;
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
      operation, parameters, version, maxRowsPerFile: options.maxRowsPerFile,
      ...extra, rows, protocol, metadata, schema, actions: metadataActions, inCommitTimestamp,
      rowIdHighWaterMark: rowIdHighWaterMark(base),
      rowTrackingDomainMetadataPresent: base.domainMetadata.has('delta.rowTracking'),
      ...(clusteringColumns === undefined ? {} : { clusteringColumns }),
      ...(extra.clusteringProvider === undefined ? {} : { clusteringProvider: extra.clusteringProvider }),
      beforeStage: () => {
        throwIfAborted(options.signal);
        return assertSnapshotIdentity(this._storage, base);
      },
    });
    const state = snapshotAfterCommit(version, actions, base);
    if (protocol.writerFeatures?.includes('rowTracking') && !trackingState.suspended) {
      validatedRowTrackingStates.set(state, trackingState.enabled);
    }
    await checkpointIfDue(this._storage, state);
    return this._newSnapshot(state);
  }
}
