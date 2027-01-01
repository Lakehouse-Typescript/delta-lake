import { mapInBatches } from './async-batches.js';
import { DeltaError, DeltaVersionError, requireDefined } from './errors.js';
import { clusteringDomain, parseClusteringColumns, type ClusteringColumn } from './clustering.js';
import { deletionMask } from './deletion-vector.js';
import { assertSnapshotIdentity, commitTimestamp, listLog, replayChangeCommits } from './log.js';
import type { SnapshotState } from './log.js';
import { ensureDataExists, metadataCleanupCandidates, removeMetadataCleanupCandidates, removeVacuumCandidates, vacuumCandidates, type VacuumOptions } from './maintenance.js';
import { dataFileRowCount, readDataBatches, readDataRows } from './parquet.js';
import { actionKey, changeDataEnabled, checkWriter, columnMapping, columnMappingMaxId, inCommitTimestampsEnabled, schemaJson, readSchema, versionNumber, type Action, type AddFile, type ChangeFile, type Metadata, type Protocol } from './protocol.js';
import { schemaBackedReadRow } from './read-row.js';
import { containsType, own } from './schema.js';
import type { DeltaSchema, Row } from './schema.js';
import { assertSnapshotSchema } from './schema-compatibility.js';
import { catalogMaintenance } from './catalog-storage.js';
import type { DeltaStorage } from './storage.js';
import { statsForDeletionVector } from './statistics.js';
import { changeField } from './writer.js';
import { throwIfAborted } from './progress.js';
import { isChangeType, clockProperties, checkWriteDurability, materializedRowIdProperty, materializedRowCommitVersionProperty, rowTrackingProperties, rowTrackingFields, clusteringBackfillConcurrency, clusterStatisticsForFile, mergeIdentityHighWaterMarks } from './table-support.js';
import type { ChangeRow, ChangeType } from './table.js';
import { DeltaTableSchema } from './table-schema.js';

interface RestoreSnapshotPlan {
  readonly schema: DeltaSchema;
  readonly metadata: Metadata;
  readonly clusteringColumns?: ClusteringColumn[];
}

function prepareRestoreSnapshot(current: SnapshotState, previous: SnapshotState): RestoreSnapshotPlan {
  const { protocol } = current;
  if (previous.metadata.id !== current.metadata.id) {throw new DeltaError('INVALID_OPERATION', 'Cannot restore a different Delta table');}
  if (previous.protocol.minReaderVersion > protocol.minReaderVersion
    || previous.protocol.readerFeatures?.some((feature) => !protocol.readerFeatures?.includes(feature))
    || columnMapping(previous.protocol, previous.metadata) !== columnMapping(protocol, previous.metadata)) {
    throw new DeltaError('INVALID_METADATA', 'Current Delta protocol cannot read the restored snapshot');
  }
  const restoredSchema = readSchema(protocol, previous.metadata);
  const schema = mergeIdentityHighWaterMarks(current.schema, restoredSchema);
  let metadata = schema === restoredSchema ? previous.metadata : { ...previous.metadata, schemaString: schemaJson(schema) };
  metadata = restoreClockProperties(protocol, current.metadata, metadata);
  metadata = restoreRowTrackingProperties(protocol, current.metadata, metadata, schema);
  metadata = restoreColumnMapping(current, metadata, schema);
  const clusteringColumns = restoreClusteringColumns(current, protocol, metadata, schema);
  return { schema, metadata, ...(clusteringColumns === undefined ? {} : { clusteringColumns }) };
}

function restoreClockProperties(protocol: Protocol, current: Metadata, restored: Metadata): Metadata {
  if (!inCommitTimestampsEnabled(protocol, current)) {return restored;}
  const configuration = { ...restored.configuration };
  for (const key of clockProperties) {
    const value = current.configuration[key];
    if (value === undefined) {delete configuration[key];}
    else {configuration[key] = value;}
  }
  return { ...restored, configuration };
}

function restoreRowTrackingProperties(
  protocol: Protocol, current: Metadata, restored: Metadata, schema: DeltaSchema,
): Metadata {
  if (!protocol.writerFeatures?.includes('rowTracking')) {return restored;}
  const configuration = { ...restored.configuration };
  for (const key of [
    'delta.enableRowTracking', 'delta.rowTrackingSuspended', materializedRowIdProperty, materializedRowCommitVersionProperty,
  ]) {
    const value = current.configuration[key];
    if (value !== undefined) {configuration[key] = value;}
  }
  const metadata = { ...restored, configuration };
  if (rowTrackingProperties(protocol, metadata).enabled
    || metadata.configuration[materializedRowIdProperty] || metadata.configuration[materializedRowCommitVersionProperty]) {
    rowTrackingFields(protocol, metadata, schema);
  }
  return metadata;
}

function restoreColumnMapping(current: SnapshotState, restored: Metadata, schema: DeltaSchema): Metadata {
  if (columnMapping(current.protocol, restored) === 'none') {return restored;}
  const maximum = Math.max(
    columnMappingMaxId(current.metadata, current.schema), columnMappingMaxId(restored, schema),
  );
  return { ...restored, configuration: { ...restored.configuration, 'delta.columnMapping.maxColumnId': String(maximum) } };
}

function restoreClusteringColumns(
  current: SnapshotState, protocol: Protocol, metadata: Metadata, schema: DeltaSchema,
): ClusteringColumn[] | undefined {
  if (!protocol.writerFeatures?.includes('clustering')) {return;}
  try {
    return parseClusteringColumns(
      current.domainMetadata.get(clusteringDomain), schema, columnMapping(protocol, metadata),
    );
  } catch (error) {
    throw new DeltaError('INVALID_OPERATION', 'The restored Delta schema is incompatible with the current clustering columns', { cause: error });
  }
}

async function restoredFileAction(
  storage: DeltaStorage, active: SnapshotState['active'], key: string, file: AddFile,
  schema: DeltaSchema, metadata: Metadata, protocol: Protocol, clusteringColumns: readonly ClusteringColumn[] | undefined,
): Promise<Action | undefined> {
  await ensureDataExists(storage, file.path);
  const count = file.deletionVector ? await dataFileRowCount(storage, file) : undefined;
  if (file.deletionVector && count !== undefined) {(await deletionMask(storage, file.deletionVector)).assertFits(count);}
  if (active.has(key)) {return;}
  let stats = file.stats;
  if (clusteringColumns?.length) {
    stats = (await clusterStatisticsForFile(storage, file, schema, metadata, protocol, clusteringColumns)).stats;
  } else if (count !== undefined) {stats = statsForDeletionVector(file, count);}
  const { stats_parsed: _, ...add } = file;
  const restoredFile = { ...add };
  delete restoredFile.stats;
  return { add: { ...restoredFile, ...(stats === undefined ? {} : { stats }), dataChange: true } };
}

// These application IDs store the next Kafka offset, with the writer epoch in the key.
// Keep later keys at zero so a restore cannot re-enable a superseded writer.
function restoredKafkaOffsets(current: SnapshotState, target: SnapshotState): Action[] {
  const actions: Action[] = [];
  const keys = new Set([...current.transactions.keys(), ...target.transactions.keys()]);
  for (const appId of keys) {
    if (!/^kafka-lakehouse-ts-v1\|[^|]+\|[^|]+\|e\|(?:0|[1-9]\d*)\|p\|(?:0|[1-9]\d*)$/u.test(appId)) {continue;}
    const restored = target.transactions.get(appId) ?? { appId, version: 0n };
    if (current.transactions.get(appId)?.version !== restored.version) {actions.push({ txn: restored });}
  }
  return actions;
}

async function restoredFileActions(
  storage: DeltaStorage, previous: SnapshotState, active: SnapshotState['active'], schema: DeltaSchema,
  metadata: Metadata, protocol: Protocol, clusteringColumns: readonly ClusteringColumn[] | undefined,
): Promise<Action[]> {
  const files = [...previous.active];
  const batchSize = clusteringColumns?.length ? clusteringBackfillConcurrency : 16;
  const actions: Action[] = [];
  for await (const restored of mapInBatches(files, batchSize, ([key, file]) =>
    restoredFileAction(storage, active, key, file, schema, metadata, protocol, clusteringColumns))) {
    for (const action of restored) {if (action) {actions.push(action);}}
  }
  return actions;
}

type ProjectChange = (row: Row, kind: ChangeType) => ChangeRow;

async function* vectorChanges(
  storage: DeltaStorage, original: AddFile, added: AddFile, schema: DeltaSchema, metadata: Metadata,
  mode: ReturnType<typeof columnMapping>, project: ProjectChange,
): AsyncGenerator<ChangeRow, void, unknown> {
  const { deletionVector, ...physical } = original;
  if (!deletionVector && !added.deletionVector) {return;}
  const [before, after] = await Promise.all([
    deletionVector && deletionMask(storage, deletionVector),
    added.deletionVector && deletionMask(storage, added.deletionVector),
  ]);
  // Scan the shared Parquet file once. Only materialize rows whose visibility changed.
  const kinds: ChangeType[] = [];
  const batches = readDataBatches(storage, physical, schema.fields, metadata.partitionColumns, mode, undefined, {
    onRowCount(count) {
      before?.assertFits(count);
      after?.assertFits(count);
    },
    physicalFilter(position) {
      const wasDeleted = before?.has(position) ?? false;
      if (wasDeleted === (after?.has(position) ?? false)) {return false;}
      kinds.push(wasDeleted ? 'insert' : 'delete');
      return true;
    },
  });
  for await (const rows of batches) {
    for (const [index, row] of rows.entries()) {yield project(row, requireDefined(kinds[index]));}
    kinds.length = 0;
  }
}

async function assertChangeIdentity(
  storage: DeltaStorage, pinned: SnapshotState, version: bigint, metadata: Metadata, actions: readonly Action[],
): Promise<void> {
  if (metadata.id !== pinned.metadata.id) {throw new DeltaVersionError('Delta table storage identity changed');}
  // A resumed feed can read an append from a new table without seeing another metadata action.
  // A cached transaction ID lets us check the commit without an extra storage request.
  const expected = pinned.recentCommits.get(version)?.txnId;
  if (typeof expected !== 'string' || !expected) {return assertSnapshotIdentity(storage, pinned);}
  if (actions.find(({ commitInfo }) => commitInfo)?.commitInfo?.txnId !== expected) {
    throw new DeltaVersionError(`Delta commit identity changed at version ${version}`);
  }
}

async function* cdcChanges(
  storage: DeltaStorage, files: readonly ChangeFile[], schema: DeltaSchema, metadata: Metadata,
  mode: ReturnType<typeof columnMapping>, project: ProjectChange,
): AsyncGenerator<ChangeRow, void, unknown> {
  for (const file of files) {
    for await (const row of readDataRows(storage, file, [changeField, ...schema.fields], metadata.partitionColumns, mode, changeField)) {
      const kind = own(row, '_change_type');
      if (!isChangeType(kind)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta change type');}
      yield project(row, kind);
    }
  }
}
export abstract class DeltaTableMaintenance<
  Self extends DeltaTableMaintenance<Self, RowType, WriteRow>, RowType extends object = Row, WriteRow extends object = RowType,
> extends DeltaTableSchema<Self, RowType, WriteRow> {
/** @internal */
protected async _restore(version: number | bigint, expectedSchema?: DeltaSchema): Promise<Self> {
    const targetVersion = versionNumber(version);
    if (targetVersion >= this.version) {throw new DeltaError('INVALID_OPERATION', 'Restore requires a version older than the current snapshot');}
    const previous = await this._snapshotAtVersion(targetVersion);
    const { active, protocol } = this._state;
    const { schema, metadata, clusteringColumns } = prepareRestoreSnapshot(this._state, previous);
    if (expectedSchema !== undefined) {assertSnapshotSchema(schema, expectedSchema);}
    await catalogMaintenance(this._storage, 'restore', this.version);
    const remove = [...active].flatMap(([key, file]) => previous.active.has(key) ? [] : [file]);
    checkWriter(protocol, this._state.metadata, this._state.schema, remove.length > 0);
    const actions: Action[] = [
      { metaData: metadata },
      ...restoredKafkaOffsets(this._state, previous),
      ...await restoredFileActions(this._storage, previous, active, schema, metadata, protocol, clusteringColumns),
    ];
    return this._write('RESTORE', [], { version: targetVersion.toString() }, {}, {
      metadata, schema, actions, remove,
      ...(clusteringColumns === undefined ? {} : { clusteringColumns }),
    });
  }

async vacuumDryRun(options: VacuumOptions = {}): Promise<string[]> {
    const latest = await this._latestSnapshot();
    await catalogMaintenance(this._storage, 'vacuum', latest.version);
    return (await vacuumCandidates(this._storage, latest, options)).map(({ key }) => key).sort();
  }

async vacuum(options: VacuumOptions = {}): Promise<string[]> {
    throwIfAborted(options.signal);
    await assertSnapshotIdentity(this._storage, this._state);
    const latest = await this._latestSnapshot();
    await catalogMaintenance(this._storage, 'vacuum', latest.version);
    const { metadata, protocol, schema, version } = latest;
    if (metadata.id !== this._state.metadata.id) {throw new DeltaError('COMMIT_CONFLICT', 'Delta table changed identity before vacuum');}
    checkWriter(protocol, metadata, schema, false);
    checkWriteDurability(this._storage, metadata);

    const candidates = await vacuumCandidates(this._storage, latest, options);
    throwIfAborted(options.signal);
    if (!candidates.length) {return [];}
    await assertSnapshotIdentity(this._storage, latest);
    const confirmed = await this._latestSnapshot();
    if (confirmed.version < version || confirmed.metadata.id !== metadata.id) {
      throw new DeltaError('COMMIT_CONFLICT', 'Delta table identity changed while planning vacuum');
    }
    if (confirmed.version === version) {return removeVacuumCandidates(this._storage, candidates, options);}
    checkWriter(confirmed.protocol, confirmed.metadata, confirmed.schema, false);
    checkWriteDurability(this._storage, confirmed.metadata);
    const safe = await vacuumCandidates(this._storage, confirmed, options, candidates);
    return removeVacuumCandidates(this._storage, safe, options);
  }

async metadataCleanupDryRun(): Promise<string[]> {
    const latest = await this._latestSnapshot();
    await catalogMaintenance(this._storage, 'metadataCleanup', latest.version);
    return metadataCleanupCandidates(this._storage, latest);
  }

async metadataCleanup(): Promise<string[]> {
    await assertSnapshotIdentity(this._storage, this._state);
    const latest = await this._latestSnapshot();
    await catalogMaintenance(this._storage, 'metadataCleanup', latest.version);
    const { metadata, protocol, schema, version } = latest;
    checkWriter(protocol, metadata, schema, false);
    const candidates = await metadataCleanupCandidates(this._storage, latest);
    await assertSnapshotIdentity(this._storage, latest);
    const confirmed = await this._latestSnapshot();
    if (confirmed.version < version || confirmed.metadata.id !== metadata.id) {
      throw new DeltaError('COMMIT_CONFLICT', 'Delta table identity changed while planning metadata cleanup');
    }
    if (confirmed.version === version) {return removeMetadataCleanupCandidates(this._storage, candidates);}
    checkWriter(confirmed.protocol, confirmed.metadata, confirmed.schema, false);
    const safe = new Set(await metadataCleanupCandidates(this._storage, confirmed));
    return removeMetadataCleanupCandidates(this._storage, candidates.filter((key) => safe.has(key)));
  }

async *changes(start: number | bigint, end: number | bigint = this.version): AsyncGenerator<ChangeRow, void, unknown> {
    const first = versionNumber(start);
    const last = versionNumber(end);
    if (first > last || last > this.version) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta change feed version range');}
    const index = await listLog(this._storage);
    for await (const { version, actions, table: state, originals } of replayChangeCommits(this._storage, index, first, last)) {
      await assertChangeIdentity(this._storage, this._state, version, state.metadata, actions);
      if (!changeDataEnabled(state.protocol, state.metadata)) {throw new DeltaError('INVALID_OPERATION', `Change data feed was disabled at version ${version}`);}
      const timestamp = await commitTimestamp(this._storage, version, actions, index.modificationTimes.get(version), state);
      const { schema, protocol, metadata } = state;
      const mode = columnMapping(protocol, metadata);
      const hasVariant = containsType(schema, 'variant');
      const project: ProjectChange = (row, kind) => ({
        ...(hasVariant ? schemaBackedReadRow<Row>(row) : row),
        _change_type: kind, _commit_version: version, _commit_timestamp: new Date(timestamp),
      });
      const cdc = actions.flatMap((action) => action.cdc ? [action.cdc] : []);
      if (cdc.length) {
        yield* cdcChanges(this._storage, cdc, schema, metadata, mode, project);
        continue;
      }

      const adds = actions.flatMap((action) => action.add?.dataChange ? [action.add] : []);
      const removes = actions.flatMap((action) => action.remove?.dataChange ? [action.remove] : []);
      const addedByPath = new Map(adds.map((file) => [file.path, file]));
      const replaced = new Set<string>();
      if (removes.length && version > 0n) {
        for (const remove of removes) {
          const file = originals.get(actionKey(remove));
          if (!file) {throw new DeltaError('INVALID_OPERATION', `Missing original Delta file for change feed: ${remove.path}`);}
          const added = addedByPath.get(file.path);
          if (added) {
            replaced.add(added.path);
            yield* vectorChanges(this._storage, file, added, schema, metadata, mode, project);
            continue;
          }
          for await (const row of readDataRows(this._storage, file, schema.fields, metadata.partitionColumns, mode)) {
            yield project(row, 'delete');
          }
        }
      }
      for (const file of adds) {
        if (replaced.has(file.path)) {continue;}
        for await (const row of readDataRows(this._storage, file, schema.fields, metadata.partitionColumns, mode)) {
          yield project(row, 'insert');
        }
      }
    }
  }

async *changesSince(version: number | bigint): AsyncGenerator<ChangeRow, void, unknown> {
    const after = versionNumber(version) + 1n;
    if (after > this.version) {return;}
    yield* this.changes(after, this.version);
  }
}
