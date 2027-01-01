import { DeltaError, requireDefined } from './errors.js';
import { asRecord, isStringList, parseJson, versionName } from './protocol.js';
import type { Action, AddFile, DomainMetadata, Metadata, Protocol, RemoveFile, TransactionId } from './protocol.js';
import { isNumberOrBigint, isRecord } from './schema.js';
import { readStorage } from './storage.js';
import type { DeltaStorage } from './storage.js';

const utf8 = new TextDecoder('utf-8', { fatal: true });

function stringMap(value: unknown, nullable: true): Record<string, string | null>;
function stringMap(value: unknown, nullable: false): Record<string, string>;
function stringMap(value: unknown, nullable: boolean): Record<string, string | null> | Record<string, string> {
  const wrapper = isRecord(value) ? Object.values(value) : [];
  const source: unknown = wrapper.length === 1 && Array.isArray(wrapper[0]) ? wrapper[0] : value;
  const record = asRecord(source);
  const entries: [string, string | null][] = [];
  for (const [key, entry] of Object.entries(record)) {
    if (typeof entry === 'string') {
      entries.push([key, entry]);
    } else if (nullable && entry === null) {entries.push([key, null]);}
    else {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta string map');}
  }
  return Object.fromEntries(entries);
}

export function action(row: unknown): Action {
  if (!isRecord(row)) {throw new DeltaError('INVALID_METADATA', 'Invalid Delta log row');}
  const entries = Object.entries(row).filter(([, part]) => part != null);
  if (entries.length !== 1) {throw new DeltaError('INVALID_METADATA', 'Multiple actions in one Delta log row');}
  return normalizeAction(Object.fromEntries(entries));
}

function optionalNumberOrBigint(value: unknown): boolean {
  return value == null || isNumberOrBigint(value);
}

function nullableNumberOrBigint(value: unknown): boolean {
  return value === null || optionalNumberOrBigint(value);
}

function optionalString(value: unknown): boolean {
  return value == null || typeof value === 'string';
}

function optionalBoolean(value: unknown): boolean {
  return value == null || typeof value === 'boolean';
}

function isDeletionVector(value: unknown): boolean {
  return value === undefined || value === null || isRecord(value)
    && typeof value.storageType === 'string' && typeof value.pathOrInlineDv === 'string'
    && isNumberOrBigint(value.sizeInBytes) && isNumberOrBigint(value.cardinality)
    && (value.offset === undefined || value.offset === null || typeof value.offset === 'number');
}

function validStringMap(value: unknown): boolean {
  try {
    stringMap(value, false);
    return true;
  } catch {return false;}
}

function optionalStringList(value: unknown): boolean {
  return value == null || isStringList(value);
}

function isProtocol(value: unknown): value is Protocol {
  return isRecord(value) && typeof value.minReaderVersion === 'number' && typeof value.minWriterVersion === 'number'
    && optionalStringList(value.readerFeatures) && optionalStringList(value.writerFeatures);
}

function isMetadata(value: unknown): value is Metadata {
  return isRecord(value) && typeof value.id === 'string' && typeof value.schemaString === 'string'
    && isRecord(value.format) && typeof value.format.provider === 'string' && isStringList(value.partitionColumns)
    && optionalString(value.name) && optionalString(value.description) && optionalNumberOrBigint(value.createdTime);
}

function isAddFile(value: unknown): value is AddFile {
  return isRecord(value) && typeof value.path === 'string' && typeof value.dataChange === 'boolean'
    && isNumberOrBigint(value.size) && isNumberOrBigint(value.modificationTime)
    && optionalString(value.stats) && optionalString(value.clusteringProvider)
    && (value.stats_parsed === undefined || value.stats_parsed === null || isRecord(value.stats_parsed))
    && nullableNumberOrBigint(value.baseRowId) && nullableNumberOrBigint(value.defaultRowCommitVersion)
    && isDeletionVector(value.deletionVector) && validStringMap(value.tags ?? {});
}

function isRemoveFile(value: unknown): value is RemoveFile {
  return isRecord(value) && typeof value.path === 'string' && typeof value.dataChange === 'boolean'
    && nullableNumberOrBigint(value.deletionTimestamp) && nullableNumberOrBigint(value.size)
    && optionalBoolean(value.extendedFileMetadata) && optionalString(value.stats)
    && nullableNumberOrBigint(value.baseRowId) && nullableNumberOrBigint(value.defaultRowCommitVersion)
    && isDeletionVector(value.deletionVector) && validStringMap(value.tags ?? {});
}

function isTransaction(value: unknown): value is TransactionId {
  return isRecord(value) && typeof value.appId === 'string' && isNumberOrBigint(value.version)
    && optionalNumberOrBigint(value.lastUpdated);
}

function isDomainMetadata(value: unknown): value is DomainMetadata {
  return isRecord(value) && typeof value.domain === 'string' && value.domain.length > 0 && typeof value.configuration === 'string'
    && (value.removed == null || typeof value.removed === 'boolean');
}

function validActionValue(name: string, value: unknown): boolean {
  if (name === 'protocol') {return isProtocol(value);}
  if (name === 'metaData') {return isMetadata(value);}
  if (name === 'add') {return isAddFile(value);}
  if (name === 'remove') {return isRemoveFile(value);}
  if (name === 'txn') {return isTransaction(value);}
  if (name === 'domainMetadata') {return isDomainMetadata(value);}
  if (name === 'commitInfo') {return isRecord(value);}
  if (name === 'cdc') {return isRecord(value) && typeof value.path === 'string' && typeof value.dataChange === 'boolean' && isNumberOrBigint(value.size);}
  if (name === 'sidecar') {
    return isRecord(value) && typeof value.path === 'string'
      && optionalNumberOrBigint(value.sizeInBytes) && optionalNumberOrBigint(value.modificationTime);
  }
  if (name === 'checkpointMetadata') {return isRecord(value) && isNumberOrBigint(value.version);}
  return isRecord(value);
}

function isAction(value: unknown): value is Action {
  if (!isRecord(value)) {return false;}
  const keys = Object.keys(value);
  if (keys.length !== 1) {return false;}
  const name = requireDefined(keys[0]);
  return validActionValue(name, value[name]);
}

function normalizeMetadata(metadata: Metadata): Metadata {
  const { name, description, createdTime, ...rest } = metadata;
  return {
    ...rest,
    ...(name == null ? {} : { name }),
    ...(description == null ? {} : { description }),
    ...(createdTime == null ? {} : { createdTime }),
    configuration: stringMap(metadata.configuration ?? {}, false),
    format: { provider: metadata.format.provider, options: stringMap(metadata.format.options ?? {}, false) },
  };
}

function normalizeProtocol(protocol: Protocol): Protocol {
  const { readerFeatures, writerFeatures, ...rest } = protocol;
  return {
    ...rest,
    ...(readerFeatures == null ? {} : { readerFeatures }),
    ...(writerFeatures == null ? {} : { writerFeatures }),
  };
}

function normalizeAdd(file: AddFile): AddFile {
  const { baseRowId, defaultRowCommitVersion, clusteringProvider, deletionVector, stats, stats_parsed, tags, ...rest } = file;
  return {
    ...rest, partitionValues: stringMap(file.partitionValues ?? {}, true),
    ...(stats == null ? {} : { stats }),
    ...(baseRowId == null ? {} : { baseRowId }),
    ...(defaultRowCommitVersion == null ? {} : { defaultRowCommitVersion }),
    ...(clusteringProvider == null ? {} : { clusteringProvider }),
    ...(deletionVector == null ? {} : { deletionVector }),
    ...(stats_parsed == null ? {} : { stats_parsed }),
    ...(tags == null ? {} : { tags: stringMap(tags, false) }),
  };
}

function normalizeRemove(file: RemoveFile): RemoveFile {
  const { deletionTimestamp, size, partitionValues, baseRowId, defaultRowCommitVersion, deletionVector, tags,
    extendedFileMetadata, stats, ...rest } = file;
  return {
    ...rest,
    ...(extendedFileMetadata == null ? {} : { extendedFileMetadata }),
    ...(stats == null ? {} : { stats }),
    ...(deletionTimestamp == null ? {} : { deletionTimestamp }),
    ...(size == null ? {} : { size }),
    ...(partitionValues == null ? {} : { partitionValues: stringMap(partitionValues, true) }),
    ...(baseRowId == null ? {} : { baseRowId }),
    ...(defaultRowCommitVersion == null ? {} : { defaultRowCommitVersion }),
    ...(deletionVector == null ? {} : { deletionVector }),
    ...(tags == null ? {} : { tags: stringMap(tags, false) }),
  };
}

function normalizeCommitInfo(input: Action): Action {
  const readVersion = input.commitInfo?.readVersion;
  if (input.commitInfo && typeof readVersion === 'number' && Number.isSafeInteger(readVersion)) {
    return { commitInfo: { ...input.commitInfo, readVersion: BigInt(readVersion) } };
  }
  return input;
}

function normalizeAction(input: unknown): Action {
  if (!isAction(input)) {
    if (isRecord(input)) {
      const name = Object.keys(input)[0];
      const value = name === undefined ? undefined : input[name];
      if (name === 'txn' && isRecord(value) && typeof value.appId !== 'string') {
        throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta transaction identifier');
      }
      if (name === 'add' && isRecord(value) && value.baseRowId != null && !isNumberOrBigint(value.baseRowId)) {
        throw new DeltaError('INVALID_METADATA', 'Invalid Delta row tracking baseRowId');
      }
      let label = name;
      if (name === 'metaData') {label = 'metadata';}
      else if (name === 'domainMetadata') {label = 'domain metadata';}
      if (label) {throw new DeltaError('INVALID_METADATA', `Invalid Delta ${label} action`);}
    }
    throw new DeltaError('INVALID_METADATA', 'Invalid Delta action');
  }
  if (input.protocol) {return { protocol: normalizeProtocol(input.protocol) };}
  if (input.metaData) {return { metaData: normalizeMetadata(input.metaData) };}
  if (input.add) {return { add: normalizeAdd(input.add) };}
  if (input.remove) {return { remove: normalizeRemove(input.remove) };}
  if (input.cdc) {return { cdc: { ...input.cdc, partitionValues: stringMap(input.cdc.partitionValues ?? {}, true) } };}
  if (input.domainMetadata) {
    const { removed, ...domain } = input.domainMetadata;
    return { domainMetadata: { ...domain, ...(removed == null ? {} : { removed }) } };
  }
  if (input.txn?.lastUpdated == null && input.txn) {
    const { lastUpdated: _lastUpdated, ...transaction } = input.txn;
    return { txn: transaction };
  }
  return normalizeCommitInfo(input);
}

export function decodeActions(bytes: Uint8Array, filename: string): Action[] {
  const actions: Action[] = [];
  let text: string;
  try {
    text = utf8.decode(bytes);
  } catch (error) {
    throw new DeltaError('INVALID_METADATA', `Invalid UTF-8 in ${filename}`, { cause: error });
  }
  let start = 0;
  for (let lineNumber = 1; start < text.length; lineNumber++) {
    const newline = text.indexOf('\n', start);
    const end = newline === -1 ? text.length : newline;
    const line = text.slice(start, end);
    start = end + 1;
    if (/^[ \t\r]*$/.test(line)) {continue;}
    try {
      const value = parseJson(line);
      actions.push(normalizeAction(value));
    } catch (error) {
      const detail = error instanceof Error ? `: ${error.message}` : '';
      throw new DeltaError('INVALID_METADATA', `Invalid Delta action in ${filename} at line ${lineNumber}${detail}`, { cause: error });
    }
  }
  return actions;
}


export async function readCommit(storage: DeltaStorage, version: bigint): Promise<Action[]> {
  const filename = `_delta_log/${versionName(version)}.json`;
  const actions = decodeActions(await readStorage(storage, filename), filename);
  if (actions.length === 0) {
    throw new DeltaError('INVALID_METADATA', `Empty Delta commit at version ${version} in ${filename}`);
  }
  return actions;
}
