import { mapInBatches } from './async-batches.js';
import { DeltaError, requireDefined } from './errors.js';
import { randomUUID } from 'node:crypto';
import { clusteringDomain, clusteringDomainMetadata, hasClusteringStatistics, parseClusteringColumns, resolveClusteringColumns, type ClusteringColumn } from './clustering.js';
import { checkConstraint } from './expressions.js';
import { DeltaCommitConflictError } from './log.js';
import { applyProperties, materializePartitionColumnsFeatureProperty, parseBooleanProperty, parseDataSkippingStatsColumns, type PropertyChanges } from './properties.js';
import { checkWriter, columnMapping, inCommitTimestampsEnabled, json, protocolWithFeatures, versionNumber, type Action, type AddFile, type Metadata, type Protocol } from './protocol.js';
import { requireRow, validateSchema, type DeltaField, type DeltaSchema, type Row } from './schema.js';
import { columnPath, editColumn, planSourceSchema, widenColumnType, type ColumnPath } from './schema-evolution.js';
import type { DeltaStorage } from './storage.js';
import { checkChangeColumns } from './writer.js';
import { durabilityProperty, clockProperties, materializedRowIdProperty, materializedRowCommitVersionProperty, rowTrackingBackfillMaxFilesPerCommit, rowTrackingBackfillConflictRetries, rowTrackingBackfillPlan, rowTrackingBackfillFiles, rowTrackingBackfillBatch, rowTrackingBackfillActions, rowTrackingProperties, rowTrackingFields, clusteringBackfillMaxFilesPerCommit, clusteringBackfillConcurrency, clusteringBackfillConflictRetries, clusterStatisticsForFile, constraintKey } from './table-support.js';
import type { RowTrackingBackfillCandidate, RowTrackingBackfillPlan, PropertyPlan } from './table-support.js';
import { DeltaTableWrite } from './table-write.js';

const dataSkippingStatsColumnsProperty = 'delta.dataSkippingStatsColumns';

function rewriteDataSkippingStatsColumns(
  configuration: Readonly<Record<string, string>>, path: readonly string[], replacement?: string,
): Readonly<Record<string, string>> {
  const current = configuration[dataSkippingStatsColumnsProperty];
  if (current === undefined) {return configuration;}
  const selectors = parseDataSkippingStatsColumns(current);
  const rewritten = selectors.flatMap((selector) => {
    const matches = path.every((name, index) => selector[index]?.toLowerCase() === name.toLowerCase());
    if (!matches) {return [selector];}
    if (replacement === undefined) {return [];}
    return [[...path.slice(0, -1), replacement, ...selector.slice(path.length)]];
  });
  const quoted = (name: string) => /^[\p{L}\p{N}_]+$/u.test(name) ? name : `\`${name.replace(/`/g, '``')}\``;
  const value = rewritten.map((selector) => selector.map(quoted).join('.')).join(',');
  return { ...configuration, [dataSkippingStatsColumnsProperty]: value };
}

function featureRequest(enabled: boolean, features: readonly string[] | undefined, name: string): string[] {
  return enabled && !features?.includes(name) ? [name] : [];
}

function booleanFeatureRequest(
  changes: PropertyChanges, property: string, features: readonly string[] | undefined, name: string,
): string[] {
  return featureRequest(parseBooleanProperty(changes[property] ?? undefined, property) === true, features, name);
}

function propertyReaderFeatures(changes: PropertyChanges, protocol: Protocol): string[] {
  return [
    ...booleanFeatureRequest(changes, 'delta.enableVariantShredding', protocol.readerFeatures, 'variantShredding'),
    ...booleanFeatureRequest(changes, 'delta.enableDeletionVectors', protocol.readerFeatures, 'deletionVectors'),
    ...booleanFeatureRequest(changes, 'delta.enableTypeWidening', protocol.readerFeatures, 'typeWidening'),
    ...featureRequest(changes['delta.checkpointPolicy'] === 'v2', protocol.readerFeatures, 'v2Checkpoint'),
  ];
}

function propertyWriterFeatures(changes: PropertyChanges, protocol: Protocol, enableRowTracking: boolean): string[] {
  const materialize = Object.entries(changes).some(([key, value]) => key.toLowerCase()
    === materializePartitionColumnsFeatureProperty.toLowerCase() && value === 'supported');
  return [
    ...booleanFeatureRequest(changes, 'delta.enableInCommitTimestamps', protocol.writerFeatures, 'inCommitTimestamp'),
    ...featureRequest(materialize, protocol.writerFeatures, 'materializePartitionColumns'),
    ...featureRequest(enableRowTracking, protocol.writerFeatures, 'rowTracking'),
    ...featureRequest(enableRowTracking, protocol.writerFeatures, 'domainMetadata'),
  ];
}

function propertyChangeFeedProtocol(
  protocol: Protocol, changes: PropertyChanges, schema: DeltaSchema,
): { protocol: Protocol; writerFeatures: string[] } {
  const enabled = parseBooleanProperty(changes['delta.enableChangeDataFeed'] ?? undefined, 'delta.enableChangeDataFeed') === true;
  if (!enabled) {return { protocol, writerFeatures: [] };}
  checkChangeColumns(schema);
  if (protocol.minWriterVersion < 4) {return { protocol: { ...protocol, minWriterVersion: 4 }, writerFeatures: [] };}
  return { protocol, writerFeatures: featureRequest(protocol.minWriterVersion === 7, protocol.writerFeatures, 'changeDataFeed') };
}

function propertyFeatures(
  baseProtocol: Protocol, changes: PropertyChanges, schema: DeltaSchema,
): { protocol: Protocol; enableRowTracking: boolean } {
  const enableRowTracking = parseBooleanProperty(changes['delta.enableRowTracking'] ?? undefined, 'delta.enableRowTracking') === true;
  const readers = propertyReaderFeatures(changes, baseProtocol);
  const changeFeed = propertyChangeFeedProtocol(baseProtocol, changes, schema);
  const writers = [...propertyWriterFeatures(changes, baseProtocol, enableRowTracking), ...changeFeed.writerFeatures];
  const protocol = readers.length || writers.length
    ? protocolWithFeatures(changeFeed.protocol, readers, writers) : changeFeed.protocol;
  return { protocol, enableRowTracking };
}

function withMaterializedTrackingColumns(configuration: Record<string, string>): Record<string, string> {
  return {
    ...configuration,
    [materializedRowIdProperty]: configuration[materializedRowIdProperty] ?? `_row-id-col-${randomUUID()}`,
    [materializedRowCommitVersionProperty]: configuration[materializedRowCommitVersionProperty]
      ?? `_row-commit-version-col-${randomUUID()}`,
  };
}

async function clusteringStatisticsActions(
  storage: DeltaStorage, files: readonly AddFile[], schema: DeltaSchema, metadata: Metadata, protocol: Protocol,
  columns: readonly ClusteringColumn[],
): Promise<Action[]> {
  const actions: Action[] = [];
  for await (const updated of mapInBatches(files, clusteringBackfillConcurrency, async (file) => {
      const computed = await clusterStatisticsForFile(storage, file, schema, metadata, protocol, columns);
      const { stats_parsed: _statsParsed, ...add } = file;
      return { add: { ...add, stats: computed.stats, dataChange: false } };
  })) {
    actions.push(...updated);
  }
  return actions;
}
export abstract class DeltaTableSchema<
  Self extends DeltaTableSchema<Self, RowType, WriteRow>, RowType extends object = Row, WriteRow extends object = RowType,
> extends DeltaTableWrite<Self, RowType, WriteRow> {
/** @internal */
protected async _addColumns(fields: readonly DeltaField[]): Promise<Self> {
    if (fields.length === 0) {return this._sameSnapshot();}
    if (fields.some((field) => !field.nullable)) {throw new DeltaError('INVALID_OPERATION', 'New Delta columns must be nullable');}
    const { protocol, metadata, schema } = this._state;
    const additions: DeltaSchema = { type: 'struct', fields };
    validateSchema(additions);
    const names = new Set(schema.fields.map(({ name }) => name.toLowerCase()));
    for (const { name } of fields) {
      if (names.has(name.toLowerCase())) {throw new DeltaError('INVALID_OPERATION', `Duplicate Delta column: ${name}`);}
    }
    const evolution = planSourceSchema(schema, additions, protocol, metadata);
    return this._write('ADD COLUMNS', [], {}, {}, this._schemaChange(evolution.schema, evolution.configuration));
  }

/** @internal */
protected async _renameColumn(column: ColumnPath, name: string): Promise<Self> {
    const path = columnPath(column);
    if (typeof name !== 'string' || name.length === 0) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a new Delta column name');}
    const { schema, protocol, metadata } = this._state;
    if (columnMapping(protocol, metadata) === 'none') {throw new DeltaError('INVALID_OPERATION', 'Renaming a Delta column requires column mapping');}
    const evolved = editColumn(schema, path, (field) => ({ ...field, name }));
    if (name === path.at(-1)) {return this._sameSnapshot();}
    const partitions = path.length === 1 ? metadata.partitionColumns.map((partition) => partition === path[0] ? name : partition)
      : metadata.partitionColumns;
    const configuration = rewriteDataSkippingStatsColumns(metadata.configuration, path, name);
    return this._write('RENAME COLUMN', [], { oldColumnPath: json(path), newColumnName: name }, {},
      this._schemaChange(evolved, configuration, partitions));
  }

/** @internal */
protected async _dropColumn(column: ColumnPath): Promise<Self> {
    const path = columnPath(column);
    const { schema, protocol, metadata } = this._state;
    if (columnMapping(protocol, metadata) === 'none') {throw new DeltaError('INVALID_OPERATION', 'Dropping a Delta column requires column mapping');}
    if (metadata.partitionColumns.includes(requireDefined(path[0]))) {throw new DeltaError('INVALID_OPERATION', 'Dropping a partition column requires a table rewrite');}
    const evolved = editColumn(schema, path, () => undefined);
    const configuration = rewriteDataSkippingStatsColumns(metadata.configuration, path);
    return this._write('DROP COLUMNS', [], { columns: json([path]) }, {}, this._schemaChange(evolved, configuration));
  }

/** @internal */
protected async _widenColumn(column: ColumnPath, type: string): Promise<Self> {
    const path = columnPath(column);
    if (typeof type !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a primitive Delta type');}
    const { schema, protocol, metadata } = this._state;
    if (metadata.partitionColumns.includes(requireDefined(path[0]))) {throw new DeltaError('INVALID_OPERATION', 'Changing a partition column type requires a table rewrite');}
    const enabled = protocol.readerFeatures?.includes('typeWidening') === true
      && parseBooleanProperty(metadata.configuration['delta.enableTypeWidening'], 'delta.enableTypeWidening') === true;
    const evolved = widenColumnType(schema, path, type, enabled);
    if (evolved === schema) {return this._sameSnapshot();}
    return this._write('CHANGE COLUMN', [], { column: json(path), newType: type }, {}, this._schemaChange(evolved));
  }

async addConstraint(name: string, expression: string): Promise<Self> {
    const key = constraintKey(name);
    const { schema, metadata, protocol: previous } = this._state;
    if (Object.keys(metadata.configuration).some((candidate) => candidate.toLowerCase() === key)) {
      throw new DeltaError('INVALID_OPERATION', `Delta constraint already exists: ${name}`);
    }
    let protocol = previous;
    if (previous.minWriterVersion >= 7) {
      if (!previous.writerFeatures?.includes('checkConstraints')) {protocol = protocolWithFeatures(previous, [], ['checkConstraints']);}
    } else if (previous.minWriterVersion < 3) {protocol = { ...previous, minWriterVersion: 3 };}
    const validate = checkConstraint(expression, schema, name);
    const extra = this._schemaChange(schema, { ...metadata.configuration, [key]: expression }, metadata.partitionColumns, protocol);
    checkWriter(extra.protocol, extra.metadata, schema, false);
    for await (const row of this.scan()) {validate(requireRow(row));}
    return this._write('ADD CONSTRAINT', [], { name, expr: expression }, {}, extra);
  }

async dropConstraint(name: string): Promise<Self> {
    const key = constraintKey(name);
    const configuration = { ...this._state.metadata.configuration };
    const property = Object.keys(configuration).find((candidate) => candidate.toLowerCase() === key);
    if (property === undefined) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta constraint: ${name}`);}
    delete configuration[property];
    return this._write('DROP CONSTRAINT', [], { name }, {}, this._schemaChange(this._state.schema, configuration));
  }

/** @internal */
protected async _setColumnDefault(column: ColumnPath, expression: string | null): Promise<Self> {
    const path = columnPath(column);
    if (expression !== null && (typeof expression !== 'string' || !expression.trim())) {
      throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta column default SQL expression');
    }
    let changed = false;
    const evolved = editColumn(this._state.schema, path, (field) => {
      const metadata = { ...field.metadata };
      if (expression === null) {
        if (!Object.hasOwn(metadata, 'CURRENT_DEFAULT')) {return field;}
        delete metadata.CURRENT_DEFAULT;
      } else {
        if (metadata.CURRENT_DEFAULT === expression) {return field;}
        metadata.CURRENT_DEFAULT = expression;
      }
      changed = true;
      return { ...field, metadata };
    });
    if (!changed) {return this._sameSnapshot();}
    const { metadata, protocol } = this._state;
    const next = expression !== null && !protocol.writerFeatures?.includes('allowColumnDefaults')
      ? protocolWithFeatures(protocol, [], ['allowColumnDefaults']) : protocol;
    return this._write('CHANGE COLUMN', [], { column: json(path), default: expression ?? '' }, {},
      this._schemaChange(evolved, metadata.configuration, metadata.partitionColumns, next));
  }

/** @internal */
protected _propertyPlan(changes: PropertyChanges): PropertyPlan {
    const { metadata, protocol: baseProtocol, schema } = this._state;
    if (Object.hasOwn(changes, durabilityProperty)) {throw new DeltaError('INVALID_OPERATION', 'Delta table write durability is fixed at creation');}
    if (inCommitTimestampsEnabled(baseProtocol, metadata) && Object.hasOwn(changes, clockProperties[0])
      && parseBooleanProperty(changes[clockProperties[0]] ?? undefined, clockProperties[0]) !== true) {
      throw new DeltaError('UNSUPPORTED_FEATURE', 'Disabling in-commit timestamps requires removing the table feature');
    }
    const { protocol, enableRowTracking } = propertyFeatures(baseProtocol, changes, schema);
    let configuration = applyProperties(metadata.configuration, protocol, changes);
    if (enableRowTracking) {configuration = withMaterializedTrackingColumns(configuration);}
    const next = { ...metadata, configuration };
    if (rowTrackingProperties(protocol, next).enabled) {rowTrackingFields(protocol, next, schema);}
    const actions: Action[] = protocol === baseProtocol ? [] : [{ protocol }];
    actions.push({ metaData: next });
    const unset = Object.values(changes).every((value) => value === null);
    return {
      operation: unset ? 'UNSET TBLPROPERTIES' : 'SET TBLPROPERTIES',
      parameters: { properties: unset ? json(Object.keys(changes)) : json(changes) },
      protocol, metadata: next, actions,
      shouldBackfillRowTracking: enableRowTracking && !rowTrackingProperties(baseProtocol, metadata).enabled,
    };
  }

/** @internal */
protected _writePropertyPlan(plan: PropertyPlan, backfill?: RowTrackingBackfillPlan): Promise<Self> {
    if (!backfill && plan.protocol === this._state.protocol && json(plan.metadata) === json(this._state.metadata)) {return Promise.resolve(this._sameSnapshot());}
    const filled = backfill ? rowTrackingBackfillActions(
      backfill.files, versionNumber(this.version + 1n),
    ) : [];
    return this._write(plan.operation, [], plan.parameters, {}, {
      metadata: plan.metadata, protocol: plan.protocol, actions: [...plan.actions, ...filled], dataChange: false,
      ...(plan.shouldBackfillRowTracking ? { allowRowTrackingHighWaterMarkAdvance: true } : {}),
    });
  }

/** @internal */
protected async _setPropertiesWithRowTrackingBackfill(changes: PropertyChanges): Promise<Self> {
    let table: Self = this._sameSnapshot();
    let conflicts = 0;
    let batchId = 0;
    let queuedBackfill: RowTrackingBackfillPlan | undefined;
    let queuedVersion: bigint | undefined;
    let queuedFiles: Generator<RowTrackingBackfillCandidate, void, unknown> | undefined;
    const refreshAfterConflict = async (error: unknown): Promise<void> => {
      if (!(error instanceof DeltaCommitConflictError) || conflicts >= rowTrackingBackfillConflictRetries) {throw error;}
      conflicts++;
      const latest = await table._refreshForWrite();
      if (latest._state.metadata.id !== this._state.metadata.id) {
        throw new DeltaError('COMMIT_CONFLICT', 'Delta table identity changed during row-tracking backfill');
      }
      table = latest;
      queuedBackfill = undefined;
      queuedVersion = undefined;
      queuedFiles = undefined;
    };

    while (true) {
      const plan = table._propertyPlan(changes);
      if (!plan.shouldBackfillRowTracking) {return table._writePropertyPlan(plan);}
      const backfill = queuedBackfill && queuedVersion === table.version
        ? queuedBackfill : await rowTrackingBackfillPlan(table._storage, table._state);
      queuedBackfill = backfill;
      queuedVersion = table.version;
      const trackingSupported = table._state.protocol.writerFeatures?.includes('rowTracking') === true;
      if (backfill.pendingCount === 0
        || !trackingSupported && backfill.pendingCount <= rowTrackingBackfillMaxFilesPerCommit) {
        try {
          return await table._writePropertyPlan(plan, backfill);
        } catch (error) {
          await refreshAfterConflict(error);
          continue;
        }
      }

      const currentProtocol = table._state.protocol;
      const missingWriters = ['rowTracking', 'domainMetadata']
        .filter((feature) => !currentProtocol.writerFeatures?.includes(feature));
      if (missingWriters.length) {
        const supportProtocol = protocolWithFeatures(currentProtocol, [], missingWriters);
        try {
          table = await table._write('UPGRADE PROTOCOL', [], {}, {}, {
            protocol: supportProtocol, actions: [{ protocol: supportProtocol }], dataChange: false,
          });
          queuedBackfill = {
            pendingCount: backfill.pendingCount, files: backfill.files,
          };
          queuedVersion = table.version;
          conflicts = 0;
        } catch (error) {
          await refreshAfterConflict(error);
        }
        continue;
      }

      let files: readonly RowTrackingBackfillCandidate[];
      if (backfill.files.length) {
        files = backfill.files.slice(0, rowTrackingBackfillMaxFilesPerCommit);
      } else {
        queuedFiles ??= rowTrackingBackfillFiles(table._state);
        files = rowTrackingBackfillBatch(queuedFiles, rowTrackingBackfillMaxFilesPerCommit);
        if (!files.length) {throw new DeltaError('COMMIT_CONFLICT', 'Delta row-tracking backfill plan changed before all files were processed');}
      }
      const commitVersion = versionNumber(table.version + 1n);
      const filled = rowTrackingBackfillActions(files, commitVersion);
      try {
        table = await table._write('ROW TRACKING BACKFILL', [], { batchId: json(batchId) }, {}, {
          actions: filled, dataChange: false,
          allowRowTrackingHighWaterMarkAdvance: true,
        });
        queuedBackfill = {
          pendingCount: backfill.pendingCount - files.length,
          files: backfill.files.slice(files.length),
        };
        queuedVersion = table.version;
        batchId++;
        conflicts = 0;
      } catch (error) {
        await refreshAfterConflict(error);
      }
    }
  }

async setProperties(changes: PropertyChanges): Promise<Self> {
    if (!Object.keys(changes).length) {return this._sameSnapshot();}
    const requested = { ...changes };
    const plan = this._propertyPlan(requested);
    if (plan.shouldBackfillRowTracking) {return this._setPropertiesWithRowTrackingBackfill(requested);}
    return this._writePropertyPlan(plan);
  }

  /** @internal */
  protected async _commitClusteringBackfill(
    table: Self, originalId: string, start: number, columns: readonly ClusteringColumn[], actions: Action[], conflicts: number,
  ): Promise<{ table: Self; conflicts: number; retry: boolean }> {
    try {
      const next = await table._write('CLUSTERING STATS BACKFILL', [], {
        columns: json(columns.map(({ path }) => path)), batchId: String(Math.floor(start / clusteringBackfillMaxFilesPerCommit)),
      }, {}, { actions, dataChange: false });
      return { table: next, conflicts: 0, retry: false };
    } catch (error) {
      if (!(error instanceof DeltaCommitConflictError) || conflicts >= clusteringBackfillConflictRetries) {throw error;}
      const latest = await table._refreshForWrite();
      if (latest._state.metadata.id !== originalId) {
        throw new DeltaError('COMMIT_CONFLICT', 'Delta table identity changed during clustering backfill');
      }
      return { table: latest, conflicts: conflicts + 1, retry: true };
    }
  }

async setClusteringColumns(paths: readonly ColumnPath[]): Promise<Self> {
    const originalId = this._state.metadata.id;
    let table: Self = this._sameSnapshot();
    let conflicts = 0;
    retry: while (true) {
      const { protocol, metadata, schema, active, domainMetadata } = table._state;
      if (metadata.partitionColumns.length) {throw new DeltaError('INVALID_OPERATION', 'Delta clustering cannot be combined with partition columns');}
      const mapping = columnMapping(protocol, metadata);
      const columns = resolveClusteringColumns(schema, paths, mapping);
      const current = protocol.writerFeatures?.includes('clustering')
        ? parseClusteringColumns(domainMetadata.get(clusteringDomain), schema, mapping) : undefined;
      const signature = (values: readonly ClusteringColumn[]) => JSON.stringify(values.map(({ physicalPath }) => physicalPath));
      if (current && signature(current) === signature(columns)) {return table;}

      const missing = [...active.values()].filter((file) => !hasClusteringStatistics(file, columns));
      if (missing.length) {
        for (let start = 0; start < missing.length; start += clusteringBackfillMaxFilesPerCommit) {
          const batch = missing.slice(start, start + clusteringBackfillMaxFilesPerCommit);
          const actions = await clusteringStatisticsActions(table._storage, batch, schema, metadata, protocol, columns);
          const outcome = await this._commitClusteringBackfill(table, originalId, start, columns, actions, conflicts);
          table = outcome.table;
          conflicts = outcome.conflicts;
          if (outcome.retry) {continue retry;}
        }
        continue retry;
      }

      const missingWriters = ['clustering', 'domainMetadata']
        .filter((feature) => !protocol.writerFeatures?.includes(feature));
      const nextProtocol = missingWriters.length ? protocolWithFeatures(protocol, [], missingWriters) : protocol;
      const actions: Action[] = [
        ...(nextProtocol === protocol ? [] : [{ protocol: nextProtocol }]),
        { domainMetadata: clusteringDomainMetadata(columns) },
      ];
      try {
        return await table._write('CLUSTER BY', [], { columns: json(columns.map(({ path }) => path)) }, {}, {
          protocol: nextProtocol, actions, dataChange: false, clusteringColumns: columns,
        });
      } catch (error) {
        if (!(error instanceof DeltaCommitConflictError) || conflicts >= clusteringBackfillConflictRetries) {throw error;}
        conflicts++;
        table = await table._refreshForWrite();
        if (table._state.metadata.id !== originalId) {throw new DeltaError('COMMIT_CONFLICT', 'Delta table identity changed during clustering activation');}
      }
    }
  }
}
