import { DeltaError, requireDefined } from './errors.js';
import { ClusteringStatisticsCollector, compareRowsByClusteringColumns, mergeClusteringStatistics } from './clustering.js';
import type { ClusteringColumn } from './clustering.js';
import type { WriteExpressions } from './expressions.js';
import { FileStorage } from './fs-storage.js';
import type { FileStorageOptions } from './fs-storage.js';
import type { SnapshotState } from './log.js';
import { dataFileRowCount, readDataBatches } from './parquet.js';
import { parseBooleanProperty } from './properties.js';
import { columnMapping, json, parseJson, physicalName } from './protocol.js';
import type { Action, AddFile, Metadata, Protocol, TransactionId } from './protocol.js';
import { isRecord, maxLong, minLong, own } from './schema.js';
import type { DeltaField, DeltaSchema, DeltaType, Row } from './schema.js';
import type { DeltaStorage } from './storage.js';
import { fileRecordCount, statsForDeletionVector } from './statistics.js';
import { getRowTrackingValues, preserveRowTracking } from './writer.js';
import type { AppendOptions, ChangeType, TableLocation } from './table.js';

export const changeTypes = new Set(['insert', 'delete', 'update_preimage', 'update_postimage']);

export function isChangeType(value: unknown): value is ChangeType {
  return typeof value === 'string' && changeTypes.has(value);
}

export function storageFor(location: TableLocation, options: FileStorageOptions): DeltaStorage {
  return typeof location === 'string' || location instanceof URL ? new FileStorage(location, options) : location;
}

export const durabilityProperty = 'delta-lake-ts.writeDurability';

export const clockProperties: readonly [string, string, string] = [
  'delta.enableInCommitTimestamps', 'delta.inCommitTimestampEnablementVersion', 'delta.inCommitTimestampEnablementTimestamp',
];

export function checkWriteDurability(storage: DeltaStorage, metadata: Metadata): void {
  const mode = metadata.configuration[durabilityProperty];
  if (mode !== undefined && mode !== 'buffered' && mode !== 'synced') {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta table write durability policy');
  }
  const buffered = storage instanceof FileStorage && !storage.syncWrites;
  if (buffered !== (mode === 'buffered')) {
    throw new DeltaError('INVALID_OPERATION', `Delta table requires ${mode === 'buffered' ? 'buffered (syncWrites: false)' : 'synced'} writes`);
  }
}

export function usesInvariants(type: DeltaType): boolean {
  if (typeof type === 'string') {return false;}
  if (type.type === 'array') {return usesInvariants(type.elementType);}
  if (type.type === 'map') {return usesInvariants(type.keyType) || usesInvariants(type.valueType);}
  return type.fields.some((field) => !field.nullable || field.metadata['delta.invariants'] !== undefined || usesInvariants(field.type));
}

export function requireColumns(schema: DeltaSchema, names: readonly string[] | undefined): readonly DeltaField[] {
  if (names === undefined) {return schema.fields;}
  if (new Set(names).size !== names.length) {throw new DeltaError('INVALID_OPERATION', 'Delta column projection contains duplicates');}
  return names.map((name) => {
    const field = schema.fields.find((item) => item.name === name);
    if (!field) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${name}`);}
    return field;
  });
}

export const materializedRowIdProperty = 'delta.rowTracking.materializedRowIdColumnName';

export const materializedRowCommitVersionProperty = 'delta.rowTracking.materializedRowCommitVersionColumnName';

export const rowTrackingBackfillMaxFilesPerCommit = 1000;

export const rowTrackingBackfillConflictRetries = 4;

export const rowTrackingBackfillCountConcurrency = 16;

export interface RowTrackingBackfillCandidate {
  readonly file: AddFile;
  readonly baseRowId?: bigint | undefined;
  readonly defaultRowCommitVersion?: bigint | undefined;
}

export interface RowTrackingBackfillPlan {
  readonly pendingCount: number;
  readonly files: readonly RowTrackingBackfillCandidate[];
}

export interface PropertyPlan {
  readonly operation: string;
  readonly parameters: Record<string, string>;
  readonly protocol: Protocol;
  readonly metadata: Metadata;
  readonly actions: Action[];
  readonly shouldBackfillRowTracking: boolean;
}

export async function rowTrackingBackfillPlan(storage: DeltaStorage, state: SnapshotState): Promise<RowTrackingBackfillPlan> {
  const storedHighWaterMark = rowIdHighWaterMark(state);
  const rowIdRanges: Array<readonly [bigint, bigint]> = [];
  const files: RowTrackingBackfillCandidate[] = [];
  let pendingCount = 0;
  const inspect = async (file: AddFile): Promise<{
    readonly candidate: RowTrackingBackfillCandidate;
    readonly rowCount?: bigint;
  }> => {
    const baseRowId = trackingNonNegativeLong(file.baseRowId, 'baseRowId');
    const defaultRowCommitVersion = trackingNonNegativeLong(file.defaultRowCommitVersion, 'default row commit version');
    if (defaultRowCommitVersion !== undefined && defaultRowCommitVersion > state.version) {
      throw new DeltaError('INVALID_METADATA', `Delta row commit version exceeds the snapshot version for ${file.path}`);
    }
    const rowCount = baseRowId === undefined ? undefined : fileRecordCount(file) ?? await dataFileRowCount(storage, file);
    return { candidate: { file, baseRowId, defaultRowCommitVersion }, ...(rowCount !== undefined ? { rowCount } : {}) };
  };
  const pending: ReturnType<typeof inspect>[] = [];
  const consume = async (): Promise<void> => {
    const inspected = await Promise.all(pending.splice(0));
    for (const { candidate, rowCount } of inspected) {
      if (candidate.baseRowId !== undefined && rowCount !== undefined && rowCount > 0n) {
        const fileHighWaterMark = candidate.baseRowId + rowCount - 1n;
        if (fileHighWaterMark > maxLong) {throw new DeltaError('INVALID_METADATA', 'Delta row IDs are exhausted');}
        if (storedHighWaterMark === undefined || fileHighWaterMark > storedHighWaterMark) {
          throw new DeltaError('INVALID_METADATA', 'Delta row ID high-water mark does not cover existing file row IDs');
        }
        rowIdRanges.push([candidate.baseRowId, fileHighWaterMark]);
      }
      if (candidate.baseRowId === undefined || candidate.defaultRowCommitVersion === undefined) {
        pendingCount++;
        if (pendingCount <= rowTrackingBackfillMaxFilesPerCommit) {
          files.push(candidate);
        }
      }
    }
  };
  for (const file of state.active.values()) {
    pending.push(inspect(file));
    if (pending.length === rowTrackingBackfillCountConcurrency) {await consume();}
  }
  if (pending.length) {await consume();}
  assertDisjointRowIdRanges(rowIdRanges);
  return { pendingCount, files: pendingCount <= rowTrackingBackfillMaxFilesPerCommit ? files : [] };
}

export function* rowTrackingBackfillFiles(state: SnapshotState): Generator<RowTrackingBackfillCandidate, void, unknown> {
  for (const file of state.active.values()) {
    const baseRowId = trackingNonNegativeLong(file.baseRowId, 'baseRowId');
    const defaultRowCommitVersion = trackingNonNegativeLong(file.defaultRowCommitVersion, 'default row commit version');
    if (defaultRowCommitVersion !== undefined && defaultRowCommitVersion > state.version) {
      throw new DeltaError('INVALID_METADATA', `Delta row commit version exceeds the snapshot version for ${file.path}`);
    }
    if (baseRowId !== undefined && defaultRowCommitVersion !== undefined) {continue;}
    yield { file, baseRowId, defaultRowCommitVersion };
  }
}

export function rowTrackingBackfillBatch(
  files: Generator<RowTrackingBackfillCandidate, void, unknown>, limit: number,
): RowTrackingBackfillCandidate[] {
  const batch: RowTrackingBackfillCandidate[] = [];
  while (batch.length < limit) {
    const next = files.next();
    if (next.done) {break;}
    batch.push(next.value);
  }
  return batch;
}

export function rowTrackingBackfillActions(
  files: readonly RowTrackingBackfillCandidate[], commitVersion: bigint,
): Action[] {
  const actions: Action[] = [];
  for (const { file, baseRowId, defaultRowCommitVersion } of files) {
    const { stats_parsed: _, baseRowId: _baseRowId, defaultRowCommitVersion: _defaultRowCommitVersion, ...add } = file;
    actions.push({ add: {
      ...add,
      ...(baseRowId !== undefined ? { baseRowId } : {}),
      defaultRowCommitVersion: defaultRowCommitVersion ?? commitVersion, dataChange: false,
    } });
  }
  return actions;
}

export function rowTrackingProperties(protocol: Protocol, metadata: Metadata): { enabled: boolean; suspended: boolean } {
  const enabled = parseBooleanProperty(metadata.configuration['delta.enableRowTracking'], 'delta.enableRowTracking') ?? false;
  const suspended = parseBooleanProperty(metadata.configuration['delta.rowTrackingSuspended'], 'delta.rowTrackingSuspended') ?? false;
  const supported = protocol.writerFeatures?.includes('rowTracking') === true;
  if (enabled && !supported || suspended && !supported) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'Delta row tracking requires the rowTracking writer feature');
  }
  if (enabled && suspended) {
    throw new DeltaError('INVALID_METADATA', 'Delta row tracking cannot be enabled while row tracking is suspended');
  }
  return { enabled, suspended };
}

export function rowTrackingFields(protocol: Protocol, metadata: Metadata, schema: DeltaSchema): {
  readonly id?: DeltaField;
  readonly commitVersion?: DeltaField;
} {
  if (!protocol.writerFeatures?.includes('rowTracking')) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'Row tracking metadata requires the Delta row-tracking writer feature');
  }
  const { enabled } = rowTrackingProperties(protocol, metadata);
  const idName = metadata.configuration[materializedRowIdProperty];
  const commitVersionName = metadata.configuration[materializedRowCommitVersionProperty];
  if (idName === '' || commitVersionName === '' || (idName === undefined) !== (commitVersionName === undefined)
    || enabled && (!idName || !commitVersionName)
    || idName !== undefined && commitVersionName !== undefined && idName.toLowerCase() === commitVersionName.toLowerCase()) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta materialized row-tracking column names');
  }
  const mapping = columnMapping(protocol, metadata);
  const tableColumnNames = new Set<string>();
  const addField = (field: DeltaField): void => {
    tableColumnNames.add(field.name.toLowerCase());
    if (mapping !== 'none') {tableColumnNames.add(physicalName(field, mapping).toLowerCase());}
    addType(field.type);
  };
  const addType = (type: DeltaType): void => {
    if (typeof type === 'string') {return;}
    if (type.type === 'array') {addType(type.elementType);}
    else if (type.type === 'map') {
      addType(type.keyType);
      addType(type.valueType);
    } else {type.fields.forEach(addField);}
  };
  schema.fields.forEach(addField);
  if (idName && tableColumnNames.has(idName.toLowerCase())
    || commitVersionName && tableColumnNames.has(commitVersionName.toLowerCase())) {
    throw new DeltaError('INVALID_OPERATION', 'Delta materialized row-tracking columns must be distinct from table columns');
  }
  if (schema.fields.some(({ name }) => name.toLowerCase() === '_metadata')) {
    throw new DeltaError('INVALID_METADATA', 'Delta row tracking metadata conflicts with the _metadata table column');
  }
  const field = (name: string): DeltaField => ({ name, type: 'long', nullable: true, metadata: {} });
  return {
    ...(idName ? { id: field(idName) } : {}),
    ...(commitVersionName ? { commitVersion: field(commitVersionName) } : {}),
  };
}

export function materializedTrackingFields(
  tracking: { readonly id?: DeltaField; readonly commitVersion?: DeltaField } | undefined,
): DeltaField[] {
  return [tracking?.id, tracking?.commitVersion].filter((field): field is DeltaField => field !== undefined);
}

export function trackingLong(value: unknown, name: string): bigint | undefined {
  if (value === undefined || value === null) {return;}
  let result: bigint | undefined;
  if (typeof value === 'bigint') {result = value;}
  else if (typeof value === 'number' && Number.isSafeInteger(value)) {result = BigInt(value);}
  if (result !== undefined && result >= minLong && result <= maxLong) {return result;}
  throw new DeltaError('INVALID_METADATA', `Invalid Delta row tracking ${name}`);
}

export function trackingNonNegativeLong(value: unknown, name: string): bigint | undefined {
  const result = trackingLong(value, name);
  if (result !== undefined && result < 0n) {throw new DeltaError('INVALID_METADATA', `Invalid Delta row tracking ${name}`);}
  return result;
}

export function defaultRowId(baseRowId: bigint | undefined, position: number): bigint | undefined {
  if (baseRowId === undefined) {return;}
  const rowId = baseRowId + BigInt(position);
  if (rowId > maxLong) {throw new DeltaError('INVALID_METADATA', 'Delta row ID exceeds the signed 64-bit range');}
  return rowId;
}

export function rowIdHighWaterMark(state: SnapshotState): bigint | undefined {
  const value = state.domainMetadata.get('delta.rowTracking');
  if (!value) {return;}
  const configuration = parseJson(value.configuration);
  if (!isRecord(configuration) || Object.keys(configuration).length !== 1
    || !Object.hasOwn(configuration, 'rowIdHighWaterMark')) {
    throw new DeltaError('INVALID_METADATA', 'Invalid Delta row ID high-water mark');
  }
  const highWaterMark = trackingLong(configuration.rowIdHighWaterMark, 'row ID high-water mark');
  if (highWaterMark === undefined || highWaterMark < -1n || highWaterMark > maxLong) {
    throw new DeltaError('INVALID_METADATA', 'Invalid Delta row ID high-water mark');
  }
  return highWaterMark;
}

export const clusteringBackfillMaxFilesPerCommit = 128;

export const clusteringBackfillConcurrency = 8;

export const clusteringBackfillConflictRetries = 4;

export async function clusterStatisticsForFile(
  storage: DeltaStorage, file: AddFile, schema: DeltaSchema, metadata: Metadata, protocol: Protocol,
  columns: readonly ClusteringColumn[],
): Promise<{ readonly stats: string }> {
  const roots = [...new Set(columns.map(({ path }) => requireDefined(path[0])))];
  const fields = roots.map((name) => requireDefined(schema.fields.find((field) => field.name === name))).filter(Boolean);
  const collector = new ClusteringStatisticsCollector(columns);
  const mapping = columnMapping(protocol, metadata);
  const fileWithoutDeletionVector = { ...file };
  delete fileWithoutDeletionVector.deletionVector;
  for await (const rows of readDataBatches(
    storage, fileWithoutDeletionVector, fields, metadata.partitionColumns, mapping,
  )) {
    for (const row of rows) {collector.addRow(row);}
  }
  const count = await dataFileRowCount(storage, file);
  let prior: unknown = { numRecords: count };
  const priorStats = file.deletionVector ? statsForDeletionVector(file, count) : file.stats;
  if (typeof priorStats === 'string') {
    try { prior = parseJson(priorStats); } catch { /* Rebuild the file statistics from the data. */ }
  }
  return { stats: json(mergeClusteringStatistics(prior, count, columns, collector.finish())) };
}

export async function clusteringFileIsSorted(
  storage: DeltaStorage, file: AddFile, schema: DeltaSchema, metadata: Metadata, protocol: Protocol,
  columns: readonly ClusteringColumn[],
): Promise<boolean> {
  const roots = [...new Set(columns.map(({ path }) => requireDefined(path[0])))];
  const fields = roots.map((name) => requireDefined(schema.fields.find((field) => field.name === name))).filter(Boolean);
  let previous: Row | undefined;
  for await (const rows of readDataBatches(storage, file, fields, metadata.partitionColumns, columnMapping(protocol, metadata))) {
    for (const row of rows) {
      if (previous && compareRowsByClusteringColumns(previous, row, columns) > 0) {return false;}
      previous = row;
    }
  }
  return true;
}

export function assertDisjointRowIdRanges(ranges: Array<readonly [bigint, bigint]>): void {
  ranges.sort(([left], [right]) => {
    if (left < right) {return -1;}
    if (left > right) {return 1;}
    return 0;
  });
  for (let index = 1; index < ranges.length; index++) {
    if (requireDefined(ranges[index])[0] <= requireDefined(ranges[index - 1])[1]) {
      throw new DeltaError('INVALID_METADATA', 'Delta row ID ranges overlap across active files');
    }
  }
}

export const validatedRowTrackingStates = new WeakMap<SnapshotState, boolean>();

export async function validateRowIdHighWaterMark(
  storage: DeltaStorage, state: SnapshotState, requireCompleteTracking: boolean,
): Promise<void> {
  const previouslyValidated = validatedRowTrackingStates.get(state);
  if (previouslyValidated === true || previouslyValidated === false && !requireCompleteTracking) {return;}
  const highWaterMark = rowIdHighWaterMark(state);
  const rowIdRanges: Array<readonly [bigint, bigint]> = [];
  for (const file of state.active.values()) {
    const baseRowId = trackingNonNegativeLong(file.baseRowId, 'baseRowId');
    const defaultRowCommitVersion = trackingNonNegativeLong(file.defaultRowCommitVersion, 'defaultRowCommitVersion');
    if (defaultRowCommitVersion !== undefined && defaultRowCommitVersion > state.version) {
      throw new DeltaError('INVALID_METADATA', `Delta row commit version exceeds the snapshot version for ${file.path}`);
    }
    if (requireCompleteTracking && (baseRowId === undefined || defaultRowCommitVersion === undefined)) {
      throw new DeltaError('INVALID_METADATA', `Enabled Delta row tracking metadata is incomplete for ${file.path}`);
    }
    if (baseRowId === undefined && defaultRowCommitVersion === undefined) {continue;}
    const count = fileRecordCount(file) ?? await dataFileRowCount(storage, file);
    if (count === 0n) {continue;}
    const fileHighWaterMark = baseRowId === undefined ? undefined : baseRowId + count - 1n;
    if (fileHighWaterMark !== undefined && fileHighWaterMark > maxLong) {
      throw new DeltaError('INVALID_OPERATION', 'Delta row IDs are exhausted');
    }
    if (highWaterMark === undefined || fileHighWaterMark !== undefined && fileHighWaterMark > highWaterMark) {
      throw new DeltaError('INVALID_METADATA', 'Delta row ID high-water mark does not cover active file row IDs');
    }
    if (baseRowId !== undefined && fileHighWaterMark !== undefined) {rowIdRanges.push([baseRowId, fileHighWaterMark]);}
  }
  assertDisjointRowIdRanges(rowIdRanges);
  validatedRowTrackingStates.set(state, requireCompleteTracking);
}

export function transactionId(transaction: AppendOptions['transaction']): TransactionId | undefined {
  if (!transaction) {return;}
  if (typeof transaction.appId !== 'string' || transaction.appId.length === 0) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a transaction appId');}
  const { version } = transaction;
  if (typeof version !== 'bigint' && (typeof version !== 'number' || !Number.isSafeInteger(version))) {
    throw new DeltaError('INVALID_ARGUMENT', 'Transaction version must be a safe integer or bigint');
  }
  const long = BigInt(version);
  if (long < minLong || long > maxLong) {throw new DeltaError('INVALID_ARGUMENT', 'Transaction version is outside the signed 64-bit range');}
  return { appId: transaction.appId, version: long, lastUpdated: Date.now() };
}

export function changed(row: Row, type: ChangeType): Row {
  return { ...row, _change_type: type };
}

export function preserveWriteExpressions(row: Row, expressions: WriteExpressions | undefined): Row {
  const values = getRowTrackingValues(row);
  const preserved = expressions ? expressions.preserve(row) : row;
  if (values) {preserveRowTracking(preserved, values);}
  return preserved;
}

export function identityLongMetadata(value: unknown, name: string, column: string): bigint {
  let result: bigint | undefined;
  if (typeof value === 'bigint') {result = value;}
  else if (typeof value === 'number' && Number.isSafeInteger(value)) {result = BigInt(value);}
  if (result === undefined || result < minLong || result > maxLong) {
    throw new DeltaError('INVALID_METADATA', `Invalid Delta identity ${name} on ${column}`);
  }
  return result;
}

export function mergeIdentityHighWaterMarks(previous: DeltaSchema, replacement: DeltaSchema): DeltaSchema {
  const priorFields = new Map(previous.fields.map((field) => [field.name.toLowerCase(), field]));
  let changed = false;
  const fields = replacement.fields.map((field) => {
    const prior = priorFields.get(field.name.toLowerCase());
    if (!prior || !Object.keys(prior.metadata).some((key) => key.startsWith('delta.identity.'))
      || !Object.keys(field.metadata).some((key) => key.startsWith('delta.identity.'))) {return field;}
    for (const key of ['delta.identity.start', 'delta.identity.step']) {
      if (identityLongMetadata(prior.metadata[key], key.slice('delta.identity.'.length), field.name)
        !== identityLongMetadata(field.metadata[key], key.slice('delta.identity.'.length), field.name)) {
        throw new DeltaError('INVALID_OPERATION', `Delta identity definition cannot change on schema replacement: ${field.name}`);
      }
    }
    if (typeof prior.metadata['delta.identity.allowExplicitInsert'] !== 'boolean'
      || prior.metadata['delta.identity.allowExplicitInsert'] !== field.metadata['delta.identity.allowExplicitInsert']) {
      throw new DeltaError('INVALID_OPERATION', `Delta identity definition cannot change on schema replacement: ${field.name}`);
    }
    const priorMark = Object.hasOwn(prior.metadata, 'delta.identity.highWaterMark')
      ? identityLongMetadata(prior.metadata['delta.identity.highWaterMark'], 'highWaterMark', field.name) : undefined;
    if (priorMark === undefined) {return field;}
    const suppliedMark = Object.hasOwn(field.metadata, 'delta.identity.highWaterMark')
      ? identityLongMetadata(field.metadata['delta.identity.highWaterMark'], 'highWaterMark', field.name) : undefined;
    const step = identityLongMetadata(field.metadata['delta.identity.step'], 'step', field.name);
    let mark = priorMark;
    if (suppliedMark !== undefined) {
      if (step > 0n && suppliedMark > mark || step < 0n && suppliedMark < mark) {mark = suppliedMark;}
    }
    if (mark === suppliedMark) {return field;}
    changed = true;
    return { ...field, metadata: { ...field.metadata, 'delta.identity.highWaterMark': mark } };
  });
  return changed ? { ...replacement, fields } : replacement;
}

export function mergeKey(row: Row, keys: readonly string[]): unknown {
  if (keys.length === 1) {return own(row, requireDefined(keys[0])) ?? undefined;}
  const values = keys.map((key) => own(row, key));
  if (values.some((value) => value == null)) {return;}
  return json(values.map((value) => typeof value === 'number' && !Number.isFinite(value) ? { float: String(value) } : value));
}

export function constraintKey(name: string): string {
  if (typeof name !== 'string' || !name.trim() || name.includes('\0')) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta constraint name');}
  return `delta.constraints.${name.toLowerCase()}`;
}
