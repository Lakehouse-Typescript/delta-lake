import { DeltaError } from './errors.js';
import type { ByteRange, StorageEntry, StorageFile } from './storage.js';

interface ErrorMetadata {
  readonly code?: unknown;
  readonly name?: unknown;
  readonly statusCode?: unknown;
  readonly $metadata?: { readonly httpStatusCode?: unknown };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function errorMetadata(value: unknown): ErrorMetadata | undefined {
  if (!isRecord(value)) {return;}
  const cloud = value.$metadata;
  return {
    code: value.code,
    name: value.name,
    statusCode: value.statusCode,
    ...(isRecord(cloud) ? { $metadata: { httpStatusCode: cloud.httpStatusCode } } : {}),
  };
}

export function objectKey(prefix: string, key: string): string {
  const parts = key.split('/');
  if (!key || key.startsWith('/') || parts.some((part) => !part || part === '.' || part === '..' || /[\\\0]/.test(part))) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid cloud storage key: ${key}`);
  }
  return prefix ? `${prefix}/${key}` : key;
}

export function normalizePrefix(prefix = ''): string {
  const normalized = prefix.replace(/^\/+|\/+$/g, '');
  if (normalized && normalized.split('/').some((part) => !part || part === '.' || part === '..' || /[\\\0]/.test(part))) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid cloud storage prefix: ${prefix}`);
  }
  return normalized;
}

export function directEntries(
  objects: readonly StorageFile[], directoryPrefix: string, modifiedAtFor: (file: StorageFile) => number,
): StorageEntry[] {
  const entries: StorageEntry[] = [];
  for (const file of objects) {
    if (!file.key.startsWith(directoryPrefix)) {continue;}
    const name = file.key.slice(directoryPrefix.length);
    if (!name || name.includes('/')) {continue;}
    const modifiedAt = modifiedAtFor(file);
    entries.push({ name, modifiedAt });
  }
  return entries;
}

export function listFromEntries(entries: readonly StorageEntry[], firstName: string): StorageEntry[] {
  return entries.filter(({ name }) => name >= firstName);
}

export function errorStatus(error: unknown): number | undefined {
  const value = errorMetadata(error);
  if (!value) {return;}
  const status = value.$metadata?.httpStatusCode ?? value.statusCode ?? value.code;
  if (typeof status === 'number') {return status;}
  if (typeof status === 'string' && /^\d{3}$/.test(status)) {return Number(status);}
}

export function isPreconditionFailure(error: unknown): boolean {
  if (errorStatus(error) === 412) {return true;}
  const metadata = errorMetadata(error);
  if (!metadata) {return false;}
  const { name, code } = metadata;
  return name === 'PreconditionFailed' || name === 'PreconditionFailedException'
    || code === 'PreconditionFailed' || code === 'conditionNotMet' || code === 'BlobAlreadyExists';
}

export function isConditionalRequestConflict(error: unknown): boolean {
  if (errorStatus(error) !== 409) {return false;}
  const metadata = errorMetadata(error);
  return metadata?.name === 'ConditionalRequestConflict' || metadata?.code === 'ConditionalRequestConflict';
}

export function assertExternalFilesAllowed(allowed: boolean): void {
  if (!allowed) {
    throw new DeltaError('INVALID_ARGUMENT', 'External Delta data paths are disabled; set allowExternalFiles to true');
  }
}

export function redactedUrl(url: URL): string {
  const safe = new URL(url);
  safe.username = '';
  safe.password = '';
  safe.search = '';
  safe.hash = '';
  return `${safe.origin}${safe.pathname}`;
}

export function isMissingObject(error: unknown): boolean {
  if (errorStatus(error) === 404) {return true;}
  const metadata = errorMetadata(error);
  if (!metadata) {return false;}
  const { name, code } = metadata;
  return name === 'NotFound' || name === 'NoSuchKey' || name === 'NoSuchObject'
    || code === 'ENOENT' || code === 'NotFound' || code === 'NoSuchKey' || code === 'NoSuchObject';
}

export function missingObjectError(error: unknown, key: string): DeltaError & { readonly code: string } {
  const code = 'ENOENT';
  return Object.assign(new DeltaError('IO_FAILURE', `Cloud storage object was not found: ${key}`, { cause: error }), { code });
}

export function modifiedAt(value: unknown): number | undefined {
  if (value instanceof Date) {
    const time = value.getTime();
    return Number.isFinite(time) ? time : undefined;
  }
  if (typeof value === 'number') {return Number.isFinite(value) ? value : undefined;}
  if (typeof value === 'string') {
    const time = Date.parse(value);
    return Number.isFinite(time) ? time : undefined;
  }
}

export function contentLength(value: string | null): number {
  return value === null ? Number.NaN : Number(value);
}

export function rangeHeader(range?: ByteRange): string | undefined {
  if (!range) {return;}
  if (!Number.isSafeInteger(range.start) || !Number.isSafeInteger(range.end) || range.start < 0 || range.end < range.start) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid byte range');
  }
  if (range.start === range.end) {return;}
  return `bytes=${range.start}-${range.end - 1}`;
}

export async function readExternalHttp(
  uri: string, range?: ByteRange, signal?: AbortSignal,
): Promise<Uint8Array> {
  const url = new URL(uri);
  if (!['http:', 'https:'].includes(url.protocol)) {throw new DeltaError('INVALID_ARGUMENT', 'Unsupported external URI scheme');}
  if (range && range.start === range.end) {return new Uint8Array();}
  const header = rangeHeader(range);
  const response = await fetch(url, { ...(header ? { headers: { Range: header } } : {}), ...(signal ? { signal } : {}) });
  if (!response.ok && response.status !== 416) {
    const error = new DeltaError('IO_FAILURE', `External HTTP read failed (${response.status}): ${redactedUrl(url)}`);
    if (response.status === 404) {Object.assign(error, { code: 'ENOENT' });}
    throw error;
  }
  const bytes = new Uint8Array(await response.arrayBuffer());
  if (!range) {return bytes;}
  if (response.status === 206) {
    if (bytes.length !== range.end - range.start) {throw new DeltaError('IO_FAILURE', `External HTTP server returned an incomplete range: ${redactedUrl(url)}`);}
    return bytes;
  }
  if (response.status === 416) {return new Uint8Array();}
  if (bytes.length >= range.end) {return bytes.subarray(range.start, range.end);}
  throw new DeltaError('IO_FAILURE', `External HTTP server returned an incomplete range: ${redactedUrl(url)}`);
}
