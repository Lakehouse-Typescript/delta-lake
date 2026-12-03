import { bindWriteExpressions } from './expressions.js';
import { DeltaError, UnsupportedDeltaFeatureError, requireDefined } from './errors.js';
export { UnsupportedDeltaFeatureError } from './errors.js';
import type { WriteExpressions } from './expressions.js';
import { containsType, decimalType, isRecord, maxLong, validateSchema, type DeltaField, type DeltaSchema, type DeltaType } from './schema.js';

export interface Protocol {
  readonly minReaderVersion: number;
  readonly minWriterVersion: number;
  readonly readerFeatures?: readonly string[];
  readonly writerFeatures?: readonly string[];
}

export interface Metadata {
  readonly id: string;
  readonly name?: string;
  readonly description?: string;
  readonly format: { readonly provider: string; readonly options: Readonly<Record<string, string>> };
  readonly schemaString: string;
  readonly partitionColumns: readonly string[];
  readonly configuration: Readonly<Record<string, string>>;
  readonly createdTime?: number | bigint;
}

export interface DeletionVector {
  readonly storageType: string;
  readonly pathOrInlineDv: string;
  readonly offset?: number | null;
  readonly sizeInBytes: number;
  readonly cardinality: number | bigint;
}

export interface AddFile {
  readonly path: string;
  readonly partitionValues: Readonly<Record<string, string | null>>;
  readonly size: number | bigint;
  readonly modificationTime: number | bigint;
  readonly dataChange: boolean;
  readonly stats?: string;
  readonly stats_parsed?: Readonly<Record<string, unknown>> | null;
  readonly clusteringProvider?: string;
  readonly deletionVector?: DeletionVector | null;
  readonly tags?: Readonly<Record<string, string>>;
  readonly baseRowId?: number | bigint;
  readonly defaultRowCommitVersion?: number | bigint;
}

export interface RemoveFile {
  readonly path: string;
  readonly deletionTimestamp?: number | bigint;
  readonly dataChange: boolean;
  readonly extendedFileMetadata?: boolean;
  readonly partitionValues?: AddFile['partitionValues'];
  readonly size?: number | bigint;
  readonly stats?: string;
  readonly deletionVector?: DeletionVector | null;
  readonly tags?: Readonly<Record<string, string>>;
  readonly baseRowId?: number | bigint;
  readonly defaultRowCommitVersion?: number | bigint;
}

export interface ChangeFile {
  readonly path: string;
  readonly partitionValues: AddFile['partitionValues'];
  readonly size: number | bigint;
  readonly dataChange: boolean;
}

export interface TransactionId {
  readonly appId: string;
  readonly version: number | bigint;
  readonly lastUpdated?: number | bigint;
}

export interface CommitInfo {
  readonly timestamp?: number | bigint;
  readonly inCommitTimestamp?: number | bigint;
  readonly operation?: string;
  readonly tags?: Readonly<Record<string, string>>;
  readonly [key: string]: unknown;
}

export interface DomainMetadata {
  readonly domain: string;
  readonly configuration: string;
  readonly removed?: boolean;
}

export interface Action {
  readonly [name: string]: unknown;
  readonly protocol?: Protocol;
  readonly metaData?: Metadata;
  readonly add?: AddFile;
  readonly remove?: RemoveFile;
  readonly cdc?: ChangeFile;
  readonly txn?: TransactionId;
  readonly domainMetadata?: DomainMetadata;
  readonly commitInfo?: CommitInfo;
  readonly sidecar?: { readonly path: string; readonly sizeInBytes?: number | bigint; readonly modificationTime?: number | bigint };
  readonly checkpointMetadata?: { readonly version: number | bigint };
}

export function parseJson(text: string): unknown {
  // Unsafe integral JSON numbers contain at least sixteen decimal digits.
  if (!/\d{16}/.test(text)) {return JSON.parse(text);}
  return JSON.parse(text, (_key, value: unknown, context?: { source?: string }) => {
    if (typeof value === 'number' && !Number.isSafeInteger(value) && context?.source && /^-?\d+$/.test(context.source)) {
      return BigInt(context.source);
    }
    return value;
  });
}

export function json(value: unknown): string {
  const { rawJSON } = JSON;
  return JSON.stringify(value, (_key, value: unknown) => typeof value === 'bigint' ? rawJSON(value.toString()) : value);
}

export function versionNumber(value: number | bigint): bigint {
  if (typeof value !== 'bigint' && (typeof value !== 'number' || !Number.isSafeInteger(value))) {
    throw new DeltaError('VERSION_ERROR', 'Delta version must be a safe integer or bigint');
  }
  const version = BigInt(value);
  if (version < 0n || version > maxLong) {throw new DeltaError('VERSION_ERROR', 'Delta version is outside its valid range');}
  return version;
}

export function versionName(version: bigint): string {
  return versionNumber(version).toString().padStart(20, '0');
}

export function actionKey(file: { readonly path: string; readonly deletionVector?: DeletionVector | null }): string {
  const dv = file.deletionVector;
  return dv ? json([file.path, [dv.storageType, dv.pathOrInlineDv, dv.offset ?? null]]) : JSON.stringify([file.path, null]);
}

const readerFeatures = new Set([
  'columnMapping', 'deletionVectors', 'timestampNtz', 'v2Checkpoint', 'typeWidening', 'typeWidening-preview',
  'vacuumProtocolCheck', 'variantType', 'variantShredding',
]);
const writableFeatures = new Set([
  'appendOnly', 'invariants', 'checkConstraints', 'changeDataFeed', 'generatedColumns',
  'columnMapping', 'identityColumns', 'deletionVectors', 'timestampNtz', 'v2Checkpoint', 'typeWidening', 'typeWidening-preview', 'materializePartitionColumns',
  'inCommitTimestamp', 'vacuumProtocolCheck', 'allowColumnDefaults', 'domainMetadata', 'rowTracking', 'clustering', 'variantType', 'variantShredding',
]);

const legacyWriterFeatures: readonly (readonly string[])[] = [
  [], [], ['appendOnly', 'invariants'], ['checkConstraints'], ['changeDataFeed', 'generatedColumns'],
  ['columnMapping'], ['identityColumns'],
];

function booleanProperty(metadata: Metadata, name: string): boolean {
  return metadata.configuration[name]?.toLowerCase() === 'true';
}

export function protocolWithFeatures(
  protocol: Protocol, readers: readonly string[] = [], writers: readonly string[] = [],
): Protocol {
  checkReader(protocol);
  if (protocol.minWriterVersion > 7) {
    throw new UnsupportedDeltaFeatureError(`Unsupported Delta writer version ${protocol.minWriterVersion}`);
  }
  const addsVariantShredding = readers.includes('variantShredding') || writers.includes('variantShredding');
  const requestedReaders = addsVariantShredding ? [...readers, 'variantType', 'variantShredding'] : readers;
  const requestedWriters = addsVariantShredding ? [...writers, 'variantType', 'variantShredding'] : writers;
  const existingReaders = protocol.minReaderVersion === 2 ? ['columnMapping'] : protocol.readerFeatures ?? [];
  const nextReaderVersion = requestedReaders.length ? 3 : protocol.minReaderVersion;
  const previousWriters = protocol.minWriterVersion === 7
    ? protocol.writerFeatures ?? [] : legacyWriterFeatures.slice(0, protocol.minWriterVersion + 1).flat();
  const nextReaders = [...new Set([...existingReaders, ...requestedReaders])];
  return {
    minReaderVersion: nextReaderVersion,
    minWriterVersion: 7,
    ...(nextReaderVersion === 3 ? { readerFeatures: nextReaders } : {}),
    writerFeatures: [...new Set([...previousWriters, ...nextReaders, ...requestedWriters])],
  };
}

function stringList(value: unknown): value is string[] {
  return Array.isArray(value) && Array.from<unknown>(value).every((feature) => typeof feature === 'string');
}

function checkReaderFeatures(protocol: Protocol): void {
  if (protocol.minReaderVersion === 3) {
    for (const feature of requireDefined(protocol.readerFeatures)) {
      if (!readerFeatures.has(feature)) {throw new UnsupportedDeltaFeatureError(`Unsupported Delta reader feature: ${feature}`);}
      if (!requireDefined(protocol.writerFeatures).includes(feature)) {throw new DeltaError('INVALID_METADATA', `Delta reader feature is missing from writer features: ${feature}`);}
    }
  }
  checkFeaturePair(protocol, 'variantType');
  checkFeaturePair(protocol, 'variantShredding');
  if (protocol.readerFeatures?.includes('variantShredding') || protocol.writerFeatures?.includes('variantShredding')) {
    checkFeaturePair(protocol, 'variantType', 'Delta variantShredding requires the variantType reader and writer features');
  }
}

function checkFeaturePair(protocol: Protocol, feature: string, message = `Delta ${feature} requires both reader and writer features`): void {
  if (!(protocol.readerFeatures?.includes(feature) || protocol.writerFeatures?.includes(feature))) {return;}
  if (!protocol.readerFeatures?.includes(feature) || !protocol.writerFeatures?.includes(feature)) {
    throw new DeltaError('UNSUPPORTED_FEATURE', message);
  }
}

export function checkReader(protocol: Protocol): void {
  if (![1, 2, 3].includes(protocol.minReaderVersion)) {
    throw new UnsupportedDeltaFeatureError(`Unsupported Delta reader version ${protocol.minReaderVersion}`);
  }
  if (!Number.isInteger(protocol.minWriterVersion) || protocol.minWriterVersion < 1) {
    throw new DeltaError('INVALID_METADATA', 'Invalid Delta writer protocol version');
  }
  if (protocol.minReaderVersion === 3
    && (protocol.minWriterVersion !== 7 || !stringList(protocol.readerFeatures) || !stringList(protocol.writerFeatures))) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'Invalid Delta protocol: reader version 3 requires reader and writer feature lists');
  }
  const hasWriterFeatures = protocol.writerFeatures !== undefined && protocol.writerFeatures !== null;
  const hasReaderFeatures = protocol.readerFeatures !== undefined && protocol.readerFeatures !== null;
  if (protocol.minWriterVersion === 7 && !stringList(protocol.writerFeatures)
    || protocol.minWriterVersion < 7 && hasWriterFeatures) {
    throw new DeltaError('INVALID_METADATA', 'Invalid Delta protocol: writer features require writer version 7');
  }
  if (protocol.minReaderVersion < 3 && hasReaderFeatures) {
    throw new DeltaError('INVALID_METADATA', 'Invalid Delta protocol: reader features require reader version 3');
  }
  checkReaderFeatures(protocol);
}

export type ColumnMappingMode = 'none' | 'name' | 'id';

export function columnMapping(protocol: Protocol, metadata: Metadata): ColumnMappingMode {
  if (protocol.minReaderVersion !== 2 && !protocol.readerFeatures?.includes('columnMapping')) {return 'none';}
  const mode = metadata.configuration['delta.columnMapping.mode'] ?? 'none';
  if (mode === 'none' || mode === 'name' || mode === 'id') {return mode;}
  throw new UnsupportedDeltaFeatureError(`Unsupported column mapping mode: ${mode}`);
}

export function physicalName(field: DeltaField, mode: ColumnMappingMode): string {
  if (mode === 'none') {return field.name;}
  const value = field.metadata['delta.columnMapping.physicalName'];
  if (typeof value !== 'string' || value === '') {throw new DeltaError('INVALID_METADATA', `Missing physical column name for ${field.name}`);}
  return value;
}

export const maximumColumnId = 2_147_483_647;

export function fieldId(field: DeltaField): number {
  const value = field.metadata['delta.columnMapping.id'];
  if (typeof value !== 'number' || !Number.isInteger(value) || value <= 0 || value > maximumColumnId) {
    throw new DeltaError('INVALID_METADATA', `Invalid Delta column ID for ${field.name}`);
  }
  return value;
}

export function columnMappingMaxId(metadata: Metadata, schema: DeltaSchema): number {
  let maximum = Number(metadata.configuration['delta.columnMapping.maxColumnId'] ?? '0');
  if (!Number.isInteger(maximum) || maximum < 0 || maximum > maximumColumnId) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta maximum column ID');
  }
  const visit = (type: DeltaType): void => {
    if (typeof type === 'string') {return;}
    if (type.type === 'array') {visit(type.elementType);}
    else if (type.type === 'map') {
      visit(type.keyType);
      visit(type.valueType);
    } else {
      for (const field of type.fields) {
        maximum = Math.max(maximum, fieldId(field));
        visit(field.type);
      }
    }
  };
  visit(schema);
  return maximum;
}

export function readSchema(protocol: Protocol, metadata: Metadata): DeltaSchema {
  if (metadata.format.provider !== 'parquet') {
    throw new UnsupportedDeltaFeatureError(`Unsupported Delta file provider: ${metadata.format.provider}`);
  }
  const schema = parseJson(metadata.schemaString);
  validateSchema(schema);
  const partitionFields = metadata.partitionColumns.map((name) => schema.fields.find((field) => field.name === name));
  if (new Set(metadata.partitionColumns).size !== metadata.partitionColumns.length
    || partitionFields.some((field) => typeof field?.type !== 'string' || field.type === 'void' || field.type === 'variant')) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta partition columns');
  }
  if (containsType(schema, 'variant')
    && (!protocol.readerFeatures?.includes('variantType') || !protocol.writerFeatures?.includes('variantType'))) {
    throw new UnsupportedDeltaFeatureError('Delta Variant columns require the variantType reader and writer features');
  }
  const variantShredding = metadata.configuration['delta.enableVariantShredding']?.toLowerCase();
  if (variantShredding !== undefined && variantShredding !== 'true' && variantShredding !== 'false') {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta boolean property: delta.enableVariantShredding');
  }
  if (variantShredding === 'true'
    && (!protocol.readerFeatures?.includes('variantShredding') || !protocol.writerFeatures?.includes('variantShredding'))) {
    throw new UnsupportedDeltaFeatureError('Delta Variant shredding requires the variantShredding reader and writer features');
  }
  if (containsType(schema, 'timestamp_ntz') && !protocol.readerFeatures?.includes('timestampNtz')) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'Timestamp without time zone requires the timestampNtz Delta reader feature');
  }
  if (protocol.readerFeatures?.some((feature) => feature === 'typeWidening' || feature === 'typeWidening-preview')) {
    checkTypeChanges(schema, !protocol.readerFeatures.includes('typeWidening'));
  }
  return schema;
}

const wideningIntegers = ['byte', 'short', 'integer', 'long'];

export function canWiden(from: string, to: string, preview: boolean): boolean {
  const rank = wideningIntegers.indexOf(from);
  if (rank !== -1 && wideningIntegers.indexOf(to) > rank) {return true;}
  if (to === 'double' && (from === 'float' || rank >= 0 && rank < 3)) {return true;}
  if (from === 'date' && to === 'timestamp_ntz') {return true;}
  const target = decimalType(to);
  if (!target) {return false;}
  const source = decimalType(from);
  // Preview tables can contain the narrower byte and short decimal conversions.
  const integerPrecision = (preview ? [3, 5, 10, 20] : [10, 10, 10, 20])[rank];
  const sourcePrecision = source?.precision ?? integerPrecision;
  const sourceScale = source?.scale ?? 0;
  return sourcePrecision !== undefined && target.scale >= sourceScale
    && target.precision - target.scale >= sourcePrecision - sourceScale;
}

function checkTypeChanges(type: DeltaType, preview: boolean): void {
  if (typeof type === 'string') {return;}
  if (type.type === 'array') {
    checkTypeChanges(type.elementType, preview);
  } else if (type.type === 'map') {
    checkTypeChanges(type.keyType, preview);
    checkTypeChanges(type.valueType, preview);
  } else {
    for (const field of type.fields) {
      const changes = field.metadata['delta.typeChanges'];
      if (changes !== undefined) {
        if (!Array.isArray(changes) || changes.some((change: unknown) => !isRecord(change)
          || typeof change.fromType !== 'string' || typeof change.toType !== 'string'
          || !canWiden(change.fromType, change.toType, preview))) {
          throw new UnsupportedDeltaFeatureError(`Unsupported Delta type change on column ${field.name}`);
        }
      }
      checkTypeChanges(field.type, preview);
    }
  }
}

export function changeDataEnabled(protocol: Protocol, metadata: Metadata): boolean {
  return (protocol.minWriterVersion === 4 || protocol.minWriterVersion === 5 || protocol.minWriterVersion === 6
    || protocol.writerFeatures?.includes('changeDataFeed') === true)
    && booleanProperty(metadata, 'delta.enableChangeDataFeed');
}

export function inCommitTimestampsEnabled(protocol: Protocol, metadata: Metadata): boolean {
  return protocol.writerFeatures?.includes('inCommitTimestamp') === true
    && booleanProperty(metadata, 'delta.enableInCommitTimestamps');
}

export function deletionVectorsEnabled(protocol: Protocol, metadata: Metadata): boolean {
  return protocol.readerFeatures?.includes('deletionVectors') === true
    && protocol.writerFeatures?.includes('deletionVectors') === true
    && booleanProperty(metadata, 'delta.enableDeletionVectors');
}

export function checkWriter(protocol: Protocol, metadata: Metadata, schema: DeltaSchema, removesFiles: boolean): WriteExpressions | undefined {
  checkReader(protocol);
  if (protocol.minWriterVersion > 7) {throw new UnsupportedDeltaFeatureError(`Unsupported Delta writer version ${protocol.minWriterVersion}`);}
  if (protocol.minWriterVersion === 7 && !stringList(protocol.writerFeatures)) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'Writer version 7 requires a Delta writer feature list');
  }
  checkWriterFeatures(protocol, metadata, schema);
  if (removesFiles && booleanProperty(metadata, 'delta.appendOnly')) {throw new DeltaError('INVALID_METADATA', 'Delta table is append-only');}
  if (schema.fields.length === 0) {throw new DeltaError('INVALID_METADATA', 'Cannot write rows to an empty Delta schema');}
  try {
    return bindWriteExpressions(protocol, metadata, schema);
  } catch (error) {
    throw new UnsupportedDeltaFeatureError(error instanceof Error ? error.message : String(error));
  }
}

function checkWriterFeatures(protocol: Protocol, metadata: Metadata, schema: DeltaSchema): void {
  const features = protocol.writerFeatures ?? [];
  for (const feature of features) {
    if (!writableFeatures.has(feature)) {throw new UnsupportedDeltaFeatureError(`Unsupported Delta writer feature: ${feature}`);}
  }
  checkSchemaFeatures(protocol, metadata, schema);
  checkDomainFeatures(protocol, metadata);
}

function checkSchemaFeatures(protocol: Protocol, metadata: Metadata, schema: DeltaSchema): void {
  if (containsType(schema, 'variant')
    && (!protocol.readerFeatures?.includes('variantType') || !protocol.writerFeatures?.includes('variantType'))) {
    throw new UnsupportedDeltaFeatureError('Delta Variant columns require the variantType reader and writer features');
  }
  if (booleanProperty(metadata, 'delta.enableVariantShredding')
    && (!protocol.readerFeatures?.includes('variantShredding') || !protocol.writerFeatures?.includes('variantShredding'))) {
    throw new UnsupportedDeltaFeatureError('Delta Variant shredding requires the variantShredding reader and writer features');
  }
}

function checkDomainFeatures(protocol: Protocol, metadata: Metadata): void {
  const features = protocol.writerFeatures ?? [];
  if ((features.includes('rowTracking') || features.includes('clustering')) && !features.includes('domainMetadata')) {
    const feature = features.includes('rowTracking') ? 'row tracking' : 'clustering';
    throw new DeltaError('UNSUPPORTED_FEATURE', `Delta ${feature} requires the domainMetadata writer feature`);
  }
  if (features.includes('clustering') && metadata.partitionColumns.length) {
    throw new DeltaError('INVALID_METADATA', 'Delta clustering cannot be combined with partition columns');
  }
}

export function asRecord(value: unknown): Record<string, unknown> {
  if (value instanceof Map) {
    const entries: [string, unknown][] = [];
    value.forEach((entry: unknown, key: unknown) => {
      if (typeof key !== 'string') {throw new DeltaError('INVALID_METADATA', 'Invalid Delta map key in checkpoint');}
      entries.push([key, entry]);
    });
    return Object.fromEntries(entries);
  }
  if (Array.isArray(value)) {
    return Object.fromEntries(Array.from<unknown>(value).map((entry: unknown) => {
      if (!isRecord(entry) || typeof entry.key !== 'string') {throw new DeltaError('INVALID_METADATA', 'Invalid Delta map entry in checkpoint');}
      return [entry.key, entry.value];
    }));
  }
  if (!isRecord(value)) {throw new DeltaError('INVALID_METADATA', 'Invalid Delta action object');}
  return value;
}
