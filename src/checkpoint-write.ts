import { DeltaError, requireDefined } from './errors.js';
import { randomUUID } from 'node:crypto';
import { publishLastCheckpoint } from './checkpoint.js';
import { transactionExpired, transactionRetentionCutoff } from './log.js';
import type { SnapshotState } from './log.js';
import { retentionMillis } from './retention.js';
import { prepareDataWriter } from './parquet.js';
import { writeCheckpointParquet } from './parquet-sparse-write.js';
import { parquetWriteOptions } from './parquet-write-options.js';
import { checkWriter, columnMapping, json, physicalName, versionName, UnsupportedDeltaFeatureError } from './protocol.js';
import type { AddFile, ColumnMappingMode, Metadata, RemoveFile } from './protocol.js';
import { dateToEpochDays, decimalType, decimalUnscaled, isRecord, normalizeValue, own, parsePartition, serializePartition } from './schema.js';
import type { DeltaField, DeltaSchema, DeltaType, Row } from './schema.js';
import type { DeltaStorage } from './storage.js';

const field = (name: string, type: DeltaType): DeltaField => ({ name, type, nullable: true, metadata: {} });
const struct = (...fields: DeltaField[]): DeltaSchema => ({ type: 'struct', fields });
const strings: DeltaType = { type: 'array', elementType: 'string', containsNull: false };
const stringMap: DeltaType = { type: 'map', keyType: 'string', valueType: 'string', valueContainsNull: true };
const dv = struct(
  field('storageType', 'string'), field('pathOrInlineDv', 'string'), field('offset', 'integer'),
  field('sizeInBytes', 'integer'), field('cardinality', 'long'),
);
const metadataFields = [
  field('protocol', struct(
    field('minReaderVersion', 'integer'), field('minWriterVersion', 'integer'),
    field('readerFeatures', strings), field('writerFeatures', strings),
  )),
  field('metaData', struct(
    field('id', 'string'), field('name', 'string'), field('description', 'string'),
    field('format', struct(field('provider', 'string'), field('options', stringMap))),
    field('schemaString', 'string'), field('partitionColumns', strings),
    field('configuration', stringMap), field('createdTime', 'long'),
  )),
  field('txn', struct(field('appId', 'string'), field('version', 'long'), field('lastUpdated', 'long'))),
  field('domainMetadata', struct(field('domain', 'string'), field('configuration', 'string'), field('removed', 'boolean'))),
];
const addFields = [
  field('path', 'string'), field('partitionValues', stringMap), field('size', 'long'),
  field('modificationTime', 'long'), field('dataChange', 'boolean'),
  field('tags', stringMap), field('deletionVector', dv),
  field('baseRowId', 'long'), field('defaultRowCommitVersion', 'long'), field('clusteringProvider', 'string'),
];
const removeField = field('remove', struct(
  field('path', 'string'), field('deletionTimestamp', 'long'), field('dataChange', 'boolean'),
  field('extendedFileMetadata', 'boolean'), field('partitionValues', stringMap), field('size', 'long'), field('tags', stringMap),
  field('deletionVector', dv), field('baseRowId', 'long'), field('defaultRowCommitVersion', 'long'),
));
const defaultSidecarMaxRows = 10_000;
const encoder = new TextEncoder();

function bindCheckpointValue(type: DeltaType): (value: unknown) => unknown {
  if (typeof type !== 'string' && type.type === 'struct') {
    const fields = type.fields.map(({ name, type }) => ({ name, project: bindCheckpointValue(type) }));
    return (value) => value == null ? null : Object.fromEntries(fields.map(
      ({ name, project }) => [name, project(own(value, name))],
    ));
  }
  if (typeof type !== 'string' && type.type === 'map') {
    return (value) => {
      const normalized = normalizeValue(value, type, true);
      if (normalized === null) {return null;}
      if (!isStringNullableMap(normalized)) {throw new DeltaError('INTERNAL_ERROR', 'Expected a normalized string map for a checkpoint');}
      return normalized && Array.from(normalized, ([key, value]) => ({ key, value }));
    };
  }
  if (type === 'date') {
    return (value) => {
      if (value == null) {return null;}
      const normalized = normalizeValue(value, type, true);
      if (typeof normalized !== 'string') {throw new DeltaError('INTERNAL_ERROR', 'Expected a normalized date string for a checkpoint');}
      return dateToEpochDays(normalized);
    };
  }
  const decimal = typeof type === 'string' ? decimalType(type) : undefined;
  if (decimal) {return (value) => value == null ? null : decimalUnscaled(value, decimal.precision, decimal.scale);}
  return (value) => normalizeValue(value, type, true);
}

function isUnknownMap(value: unknown): value is Map<unknown, unknown> {
  return value instanceof Map;
}

function isStringNullableMap(value: unknown): value is Map<string, string | null> {
  if (!isUnknownMap(value)) {return false;}
  for (const [key, entry] of value) {
    if (typeof key !== 'string' || typeof entry !== 'string' && entry !== null) {return false;}
  }
  return true;
}

function statsFields(fields: readonly DeltaField[], mapping: ColumnMappingMode, nullCounts: boolean): DeltaField[] {
  return fields.flatMap(({ name, type, nullable, metadata }) => {
    const physical = physicalName({ name, type, nullable, metadata }, mapping);
    if (typeof type !== 'string' && type.type === 'struct') {
      const children = statsFields(type.fields, mapping, nullCounts);
      return children.length ? [field(physical, struct(...children))] : [];
    }
    if (type === 'void') {return [];}
    if (nullCounts) {return [field(physical, 'long')];}
    return typeof type === 'string' && type !== 'boolean' && type !== 'binary' && type !== 'variant' ? [field(physical, type)] : [];
  });
}

class StatsNumber {
  constructor(readonly value: number, readonly source: string) {}
}

function jsonStats(text: string): unknown {
  try {
    return JSON.parse(text, (_key, value: unknown, context?: { source?: string }) =>
      typeof value === 'number' && context?.source ? new StatsNumber(value, context.source) : value);
  } catch {
    return undefined;
  }
}

function decimalStatsText(value: string, scale: number): string | undefined {
  const parts = /^(-?)(\d+)(?:\.(\d+))?(?:e([+-]?\d+))?$/i.exec(value);
  if (!parts) {return;}
  const [, sign, integer, fraction = '', exponent = '0'] = parts;
  const digits = (requireDefined(integer) + fraction).replace(/^0+/, '') || '0';
  const shift = Number(exponent) + scale - fraction.length;
  if (digits === '0') {return '0';}
  if (Math.abs(shift) > digits.length + 38) {return;}
  let unscaled: string;
  if (shift >= 0) {
    unscaled = digits + '0'.repeat(shift);
  } else {
    const excess = -shift;
    if (excess > digits.length || !/^0*$/.test(digits.slice(-excess))) {return;}
    unscaled = digits.slice(0, -excess);
  }
  const padded = unscaled.padStart(scale + 1, '0');
  return scale ? sign + padded.slice(0, -scale) + '.' + padded.slice(-scale) : sign + padded;
}

function statValue(value: unknown, type: DeltaType): unknown {
  if (value == null) {return null;}
  if (typeof type !== 'string' && type.type === 'struct') {
    if (!isRecord(value)) {return null;}
    return Object.fromEntries(type.fields.map(({ name, type }) => [name, statValue(own(value, name), type)]));
  }
  try {
    if (value instanceof StatsNumber) {
      const decimal = typeof type === 'string' ? decimalType(type) : undefined;
      if (decimal) {value = decimalStatsText(value.source, decimal.scale);}
      else if (type === 'long' && /^-?\d+$/.test(value.source)) {value = BigInt(value.source);}
      else {value = value.value;}
    } else if ((type === 'float' || type === 'double') && typeof value === 'string') {
      if (value !== 'NaN' && value !== 'Infinity' && value !== '-Infinity') {return null;}
      value = Number(value);
    }
    return normalizeValue(value, type, true);
  } catch {
    return null;
  }
}

function jsonStatValue(value: unknown, type: DeltaType): unknown {
  if (value == null) {return;}
  if (typeof type !== 'string') {
    if (type.type !== 'struct' || !isRecord(value)) {return;}
    return Object.fromEntries(type.fields.map(({ name, type }) => [name, jsonStatValue(own(value, name), type)]));
  }
  if (type === 'timestamp' || type === 'timestamp_ntz') {
    return serializePartition(value, field('', type));
  }
  if (decimalType(type) && typeof value === 'string') {
    const { rawJSON } = JSON;
    return rawJSON(value);
  }
  if (typeof value === 'number' && !Number.isFinite(value)) {return String(value);}
  return value;
}

function checkpointFileFields(state: SnapshotState) {
  const { schema, metadata, protocol } = state;
  const configuration = metadata.configuration;
  const structured = configuration['delta.checkpoint.writeStatsAsStruct']?.toLowerCase() === 'true';
  const omitStats = configuration['delta.checkpoint.writeStatsAsJson']?.toLowerCase() === 'false';
  const fields = [...addFields];
  if (!omitStats) {fields.push(field('stats', 'string'));}
  const partitionFields = schema.fields.filter(({ name }) => metadata.partitionColumns.includes(name));
  const mapping = columnMapping(protocol, metadata);
  let statsType: DeltaSchema | undefined;
  function getStatsType(): DeltaSchema {
    if (statsType) {return statsType;}
    const nonPartitions = schema.fields.filter(({ name }) => !metadata.partitionColumns.includes(name));
    const bounds = statsFields(nonPartitions, mapping, false);
    const nulls = statsFields(nonPartitions, mapping, true);
    return statsType = struct(
      field('numRecords', 'long'), field('tightBounds', 'boolean'),
      ...(bounds.length ? [field('minValues', struct(...bounds)), field('maxValues', struct(...bounds))] : []),
      ...(nulls.length ? [field('nullCount', struct(...nulls))] : []),
    );
  }
  if (structured) {
    if (partitionFields.length) {
      fields.push(field('partitionValues_parsed', struct(...partitionFields.map((partition) =>
        field(physicalName(partition, mapping), partition.type)))));
    }
    fields.push(field('stats_parsed', getStatsType()));
  }
  function checkpointAdd(add: AddFile): AddFile | Row {
    if (!structured && !omitStats && !Object.hasOwn(add, 'stats_parsed') && !Object.hasOwn(add, 'partitionValues_parsed')) {
      return add;
    }
    const { stats, stats_parsed, ...rest } = add;
    const value: Row = { ...rest };
    if (!omitStats) {
      if (typeof stats === 'string') {value.stats = stats;}
      else if (stats_parsed) {value.stats = json(jsonStatValue(stats_parsed, getStatsType()));}
    }
    if (structured) {
      const decoded = typeof stats === 'string' ? jsonStats(stats) : undefined;
      value.stats_parsed = statValue(isRecord(decoded) ? decoded : stats_parsed, getStatsType());
      if (partitionFields.length) {
        value.partitionValues_parsed = Object.fromEntries(partitionFields.map((partition) => {
          const name = physicalName(partition, mapping);
          return [name, parsePartition(add.partitionValues[name] ?? null, partition)];
        }));
      }
    } else {
      delete value.partitionValues_parsed;
    }
    return value;
  }
  return { fields: [field('add', struct(...fields)), removeField], structured, checkpointAdd };
}

function retentionTombstones(state: SnapshotState): RemoveFile[] {
  const retention = state.metadata.configuration['delta.deletedFileRetentionDuration'] ?? 'interval 7 days';
  const cutoff = BigInt(Date.now()) - BigInt(retentionMillis(retention));
  return [...state.removed.values()].filter(({ deletionTimestamp }) => deletionTimestamp == null
    || (typeof deletionTimestamp === 'bigint' || Number.isSafeInteger(deletionTimestamp)) && BigInt(deletionTimestamp) > cutoff);
}

function parquetCheckpoint(
  fields: readonly DeltaField[], source: Readonly<Record<string, readonly unknown[]>>, config: Metadata['configuration'],
): Uint8Array {
  const count = fields.reduce((total, { name }) => total + requireDefined(source[name]).length, 0);
  let offset = 0;
  const columns = fields.map(({ name, type }) => {
    const project = bindCheckpointValue(type);
    const data = new Array<unknown>(count).fill(null);
    for (const action of requireDefined(source[name])) {data[offset++] = project(action);}
    return { name, data };
  });
  const { schema } = prepareDataWriter(fields, 'none');
  return writeCheckpointParquet(schema, columns, parquetWriteOptions(config));
}

export interface CheckpointOptions {
  readonly format?: 'classic' | 'v2';
  readonly sidecarMaxRows?: number;
}

interface Sidecar {
  readonly path: string;
  readonly sizeInBytes: number;
  readonly modificationTime: number;
}

export async function writeCheckpoint(storage: DeltaStorage, state: SnapshotState, options: CheckpointOptions): Promise<string> {
  const create = storage.create?.bind(storage);
  if (!create) {throw new DeltaError('INVALID_OPERATION', 'Delta storage is read-only');}
  const { metadata, protocol, schema, version } = state;
  checkWriter(protocol, metadata, schema, false);
  const config = metadata.configuration;
  const v2 = options.format === 'v2' || options.format === undefined && config['delta.checkpointPolicy'] === 'v2';
  if (v2 && !protocol.readerFeatures?.includes('v2Checkpoint')) {
    throw new UnsupportedDeltaFeatureError('The table does not enable V2 checkpoints');
  }
  const sidecarMaxRows = options.sidecarMaxRows ?? defaultSidecarMaxRows;
  if (!Number.isSafeInteger(sidecarMaxRows) || sidecarMaxRows < 1) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid checkpoint sidecar row limit');}
  if (!v2 && options.sidecarMaxRows !== undefined) {throw new DeltaError('INVALID_OPERATION', 'Checkpoint sidecars require V2');}

  const cutoff = transactionRetentionCutoff(metadata);
  const txn = [...state.transactions.values()].filter((value) => !transactionExpired(value, cutoff));
  const domainMetadata = [...state.domainMetadata.values()];
  const { fields: fileFields, structured, checkpointAdd } = checkpointFileFields(state);
  const add = [...state.active.values()].map(checkpointAdd);
  const remove = retentionTombstones(state).map((value) => ({ ...value, stats: undefined }));
  const fileCount = add.length + remove.length;
  const prefix = `_delta_log/${versionName(version)}.checkpoint`;
  if (!v2) {
    const filename = `${prefix}.parquet`;
    const bytes = parquetCheckpoint([...metadataFields, ...fileFields], {
      protocol: [protocol], metaData: [metadata], txn, domainMetadata, add, remove,
    }, config);
    if (await create(filename, bytes)) {
      await publishLastCheckpoint(storage, {
        version, size: 2 + txn.length + domainMetadata.length + fileCount, sizeInBytes: bytes.length, numOfAddFiles: add.length,
      });
    }
    return filename;
  }

  const sidecars: Sidecar[] = [];
  if (structured || options.sidecarMaxRows !== undefined || fileCount > sidecarMaxRows) {
    for (let start = 0; start < fileCount; start += sidecarMaxRows) {
      const end = start + sidecarMaxRows;
      const bytes = parquetCheckpoint(fileFields, {
        add: add.slice(start, end),
        remove: remove.slice(Math.max(0, start - add.length), Math.max(0, end - add.length)),
      }, config);
      const path = randomUUID() + '.parquet';
      if (!await create('_delta_log/_sidecars/' + path, bytes)) {throw new DeltaError('INVALID_METADATA', 'Delta checkpoint sidecar already exists');}
      sidecars.push({ path, sizeInBytes: bytes.length, modificationTime: Date.now() });
    }
  }
  const fileActions = sidecars.length ? sidecars.map((sidecar) => ({ sidecar })) : [
    ...add.map((value) => ({ add: value })), ...remove.map((value) => ({ remove: value })),
  ];
  const rows = [{ checkpointMetadata: { version } }, { protocol }, { metaData: metadata },
    ...txn.map((value) => ({ txn: value })), ...domainMetadata.map((value) => ({ domainMetadata: value })), ...fileActions];
  const filename = `${prefix}.${randomUUID()}.json`;
  const bytes = encoder.encode(rows.map(json).join('\n') + '\n');
  if (!await create(filename, bytes)) {throw new DeltaError('FILE_ALREADY_EXISTS', 'Delta checkpoint path already exists');}
  await publishLastCheckpoint(storage, {
    version, size: rows.length + (sidecars.length ? fileCount : 0), numOfAddFiles: add.length,
    sizeInBytes: bytes.length + sidecars.reduce((length, sidecar) => length + sidecar.sizeInBytes, 0),
    v2Checkpoint: { path: filename.slice('_delta_log/'.length), sizeInBytes: bytes.length, modificationTime: Date.now() },
  });
  return filename;
}

export async function checkpointIfDue(storage: DeltaStorage, state: SnapshotState): Promise<void> {
  const interval = Number(state.metadata.configuration['delta.checkpointInterval'] ?? 10);
  if (!Number.isSafeInteger(interval) || interval < 1 || state.version === 0n || state.version % BigInt(interval) !== 0n) {return;}
  try {
    await writeCheckpoint(storage, state, {});
  } catch {
    // The commit is already published. The next interval or an explicit checkpoint can retry.
  }
}
