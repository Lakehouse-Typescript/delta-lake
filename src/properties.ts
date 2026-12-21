import { DeltaError, requireDefined } from './errors.js';
import { retentionMillis } from './retention.js';
import {
  parquetCodecProperty, parquetPageRowLimitProperty, parquetPageSizeProperty,
  parquetPageVersion, parquetPageVersionProperty, parquetRowGroupSizeProperty,
  parquetWriteCodec,
} from './parquet-write-options.js';
import type { Protocol } from './protocol.js';

export type PropertyChanges = Readonly<Record<string, string | null>>;

export const materializePartitionColumnsFeatureProperty = 'delta.feature.materializePartitionColumns';

const durationProperties: readonly string[] = [
  'delta.deletedFileRetentionDuration', 'delta.logRetentionDuration', 'delta.setTransactionRetentionDuration',
];
const booleanProperties = new Set([
  'delta.enableChangeDataFeed', 'delta.enableDeletionVectors', 'delta.enableInCommitTimestamps',
  'delta.enableTypeWidening', 'delta.enableRowTracking', 'delta.enableVariantShredding', 'delta.writePartitionColumnsToParquet',
  'delta.checkpoint.writeStatsAsJson', 'delta.checkpoint.writeStatsAsStruct',
]);

export function parseBooleanProperty(value: string | undefined, name: string): boolean | undefined {
  if (value === undefined) {return;}
  if (value.toLowerCase() === 'true') {return true;}
  if (value.toLowerCase() === 'false') {return false;}
  throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta boolean property ${name}; it must be true or false`);
}

export function parseDataSkippingStatsColumns(value: string): string[][] {
  if (typeof value !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta data-skipping statistics columns');}
  if (!value.trim()) {return [];}
  const columns: string[][] = [];
  let segments: string[] = [];
  let token = '';
  let quoted = false;
  let quoteStarted = false;
  let quoteClosed = false;
  const finishSegment = () => {
    if (quoted) {throw new DeltaError('INVALID_ARGUMENT', 'Unterminated backtick in delta.dataSkippingStatsColumns');}
    const name = quoteStarted ? token : token.trim();
    if (!name || !quoteStarted && !/^[\p{L}\p{N}_]+$/u.test(name)) {
      throw new DeltaError('INVALID_ARGUMENT', 'Invalid column identifier in delta.dataSkippingStatsColumns');
    }
    segments.push(name);
    token = '';
    quoteStarted = false;
    quoteClosed = false;
  };
  const finishColumn = () => {
    finishSegment();
    columns.push(segments);
    segments = [];
  };
  for (let index = 0; index < value.length; index++) {
    const character = requireDefined(value[index]);
    if (quoted) {
      if (character === '`') {
        if (value[index + 1] === '`') {token += '`'; index++;}
        else {quoted = false; quoteClosed = true;}
      } else {token += character;}
      continue;
    }
    if (character === '`') {
      if (token.trim() || quoteStarted || quoteClosed) {
        throw new DeltaError('INVALID_ARGUMENT', 'Invalid backtick placement in delta.dataSkippingStatsColumns');
      }
      token = '';
      quoteStarted = true;
      quoted = true;
    } else if (character === '.' || character === ',') {
      if (character === '.') {finishSegment();}
      else {finishColumn();}
    } else if (/\s/.test(character)) {
      if (!quoteClosed) {token += character;}
    } else {
      if (quoteClosed) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid column identifier in delta.dataSkippingStatsColumns');}
      token += character;
    }
  }
  if (quoted) {throw new DeltaError('INVALID_ARGUMENT', 'Unterminated backtick in delta.dataSkippingStatsColumns');}
  finishColumn();
  return columns;
}

function normalizedPropertyValue(property: string, value: string | null): string | null {
  if (value === null || property !== 'delta.appendOnly') {return value;}
  return value.toLowerCase();
}

function validateAppendOnly(value: string | null, protocol: Protocol): void {
  if (value !== null && value !== 'true' && value !== 'false') {throw new DeltaError('INVALID_ARGUMENT', 'delta.appendOnly must be true or false');}
  if (value === 'true' && (protocol.minWriterVersion < 2
    || protocol.minWriterVersion === 7 && !protocol.writerFeatures?.includes('appendOnly'))) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'Table protocol does not support append-only writes');
  }
}

function validateIntegerProperty(value: string | null, pattern: RegExp, minimum: number, message: string): void {
  if (value !== null && (!pattern.test(value) || !Number.isSafeInteger(Number(value)) || Number(value) < minimum)) {
    throw new DeltaError('INVALID_METADATA', message);
  }
}

function validateCheckpointPolicy(value: string | null, protocol: Protocol): void {
  if (value !== null && value !== 'classic' && value !== 'v2') {
    throw new DeltaError('INVALID_METADATA', 'delta.checkpointPolicy must be classic or v2');
  }
  if (value === 'v2' && !protocol.readerFeatures?.includes('v2Checkpoint')) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'The table protocol does not support V2 checkpoints');
  }
}

function validatePropertyChange(
  property: string, key: string, value: string | null, normalized: string | null, protocol: Protocol,
): void {
  if (property === materializePartitionColumnsFeatureProperty) {
    if (normalized !== null && normalized !== 'supported') {
      throw new DeltaError('INVALID_ARGUMENT', `${materializePartitionColumnsFeatureProperty} must be supported`);
    }
  } else if (property === 'delta.appendOnly') {validateAppendOnly(normalized, protocol);}
  else if (durationProperties.includes(key)) {
    if (value !== null) {retentionMillis(value);}
  } else if (key === 'delta.checkpointInterval') {
    validateIntegerProperty(value, /^\d+$/, 1, 'delta.checkpointInterval must be a positive integer');
  } else if (key === 'delta.dataSkippingNumIndexedCols') {
    validateIntegerProperty(value, /^-?\d+$/, -1, 'delta.dataSkippingNumIndexedCols must be an integer greater than or equal to -1');
  } else if (key === 'delta.dataSkippingStatsColumns') {
    if (value !== null) {parseDataSkippingStatsColumns(value);}
  } else if (key === 'delta.enableRowTracking') {
    if (value !== null) {parseBooleanProperty(value, key);}
  } else if (booleanProperties.has(key)) {
    if (normalized !== null && normalized !== 'true' && normalized !== 'false') {throw new DeltaError('INVALID_ARGUMENT', `${key} must be true or false`);}
  } else if (key === 'delta.checkpointPolicy') {validateCheckpointPolicy(value, protocol);}
  else if (key === parquetCodecProperty) {
    if (value !== null) {parquetWriteCodec(value);}
  } else if (key === parquetPageVersionProperty) {
    if (value !== null) {parquetPageVersion(value);}
  } else if ([parquetRowGroupSizeProperty, parquetPageSizeProperty, parquetPageRowLimitProperty].includes(key)) {
    validateIntegerProperty(value, /^\d+$/u, 1, `${key} must be a positive integer`);
  } else if (property.toLowerCase().startsWith('delta.')) {
    throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported Delta property change: ${property}`);
  }
}

export function applyProperties(
  current: Readonly<Record<string, string>>, protocol: Protocol, changes: PropertyChanges,
): Readonly<Record<string, string>> {
  const properties = new Map(Object.entries(current));
  for (const [key, value] of Object.entries(changes)) {
    if (!key.length) {throw new DeltaError('INVALID_ARGUMENT', 'Delta property name must not be empty');}
    if (value !== null && typeof value !== 'string') {
      throw new DeltaError('INVALID_ARGUMENT', 'Delta property values must be strings or null');
    }
    const property = key.toLowerCase() === materializePartitionColumnsFeatureProperty.toLowerCase()
      ? materializePartitionColumnsFeatureProperty : key;
    const normalized = normalizedPropertyValue(property, value);
    validatePropertyChange(property, key, value, normalized, protocol);
    if (value === null) {properties.delete(property);}
    else {properties.set(property, requireDefined(normalized));}
  }
  return Object.fromEntries(properties);
}
