import { discardBody, fetchWithSafeRedirects } from './http-redirect.js';
import { DeltaError, getDeltaErrorCode } from './errors.js';
import type { ByteRange, StorageEntry } from './storage.js';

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

export function isSafeRelativeKey(key: string): boolean {
  return Boolean(key) && !key.startsWith('/')
    && !key.split('/').some((part) => !part || part === '.' || part === '..' || /[\\\0]/.test(part));
}

export function objectKey(prefix: string, key: string): string {
  if (!isSafeRelativeKey(key)) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid cloud storage key: ${key}`);
  }
  return prefix ? `${prefix}/${key}` : key;
}

export function directoryKeyPrefix(prefix: string, directory: string): string {
  if (!directory) {return prefix ? `${prefix}/` : '';}
  return `${objectKey(prefix, directory)}/`;
}

export function normalizePrefix(prefix = ''): string {
  const normalized = prefix.replace(/^\/+|\/+$/g, '');
  if (normalized && !isSafeRelativeKey(normalized)) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid cloud storage prefix: ${prefix}`);
  }
  return normalized;
}

export function relativeObjectKey(prefix: string, key: string): string {
  return key.slice(prefix ? prefix.length + 1 : 0);
}

export function directEntry<T>(
  file: T, directoryPrefix: string, keyFor: (file: T) => string | undefined,
  modifiedAtFor: (file: T) => number | undefined,
): StorageEntry | undefined {
  const key = keyFor(file);
  if (!key || !key.startsWith(directoryPrefix)) {return;}
  const name = key.slice(directoryPrefix.length);
  if (!name || name.includes('/')) {return;}
  const time = modifiedAtFor(file);
  return { name, ...(time === undefined ? {} : { modifiedAt: time }) };
}

export function directEntries<T>(
  objects: readonly T[], directoryPrefix: string, keyFor: (file: T) => string | undefined,
  modifiedAtFor: (file: T) => number | undefined,
): StorageEntry[] {
  const entries: StorageEntry[] = [];
  for (const file of objects) {
    const entry = directEntry(file, directoryPrefix, keyFor, modifiedAtFor);
    if (entry) {entries.push(entry);}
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

export async function createCloudObjectIfAbsent(write: () => Promise<unknown>): Promise<boolean> {
  try {
    await write();
    return true;
  } catch (error) {
    if (isPreconditionFailure(error)) {return false;}
    throw error;
  }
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

function nativeErrorCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null) {return;}
  try {
    const code: unknown = Object.getOwnPropertyDescriptor(error, 'code')?.value;
    return typeof code === 'string' ? code : undefined;
  } catch {
    return;
  }
}

export function storageReadError(error: unknown, key: string): unknown {
  const deltaCode = getDeltaErrorCode(error);
  if (deltaCode && deltaCode !== 'IO_FAILURE') {return error;}
  if (error instanceof Error && error.name === 'AbortError') {return error;}
  const code = nativeErrorCode(error);
  if (code === 'ABORT_ERR') {return error;}
  if (isMissingObject(error)) {return missingObjectError(error, key);}
  if (deltaCode === 'IO_FAILURE') {return error;}
  const normalized = new DeltaError(
    'IO_FAILURE', 'Delta storage read failed', { cause: error },
  );
  return code === undefined ? normalized : Object.assign(normalized, { code });
}

export function missingObjectError(
  error: unknown,
  key: string,
): DeltaError<'FILE_NOT_FOUND'> & { readonly code: string } {
  const code = 'ENOENT';
  return Object.assign(
    new DeltaError(
      'FILE_NOT_FOUND', `Delta storage object was not found: ${key}`,
      { cause: error },
    ),
    { code },
  );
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

export async function cloudObjectStat(
  provider: string,
  key: string,
  getProperties: () => Promise<{ readonly size: unknown; readonly modifiedAt: unknown }>,
): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
  try {
    const { size, modifiedAt: timestamp } = await getProperties();
    if (typeof size !== 'number' || !Number.isSafeInteger(size) || size < 0) {
      throw new DeltaError('IO_FAILURE', `${provider} returned an invalid object size: ${key}`);
    }
    const time = modifiedAt(timestamp);
    return { size, ...(time === undefined ? {} : { modifiedAt: time }) };
  } catch (error) {
    if (isMissingObject(error)) {throw missingObjectError(error, key);}
    throw error;
  }
}

export function contentLength(value: string | null): number {
  return value === null ? Number.NaN : Number(value);
}

export function externalHttpUrl(uri: string, errorMessage = 'Unsupported external URI scheme'): URL {
  const url = new URL(uri);
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new DeltaError('INVALID_ARGUMENT', errorMessage);
  }
  return url;
}

export async function statExternalHttp(uri: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
  const url = externalHttpUrl(uri);
  const response = await fetchWithSafeRedirects(fetch, url, { method: 'HEAD' }, { crossOrigin: 'strip-headers' });
  await discardBody(response);
  if (!response.ok) {
    const error = new DeltaError('IO_FAILURE', `External HTTP stat failed (${response.status}): ${redactedUrl(url)}`);
    Object.assign(error, { statusCode: response.status });
    if (response.status === 404) {Object.assign(error, { code: 'ENOENT' });}
    throw error;
  }
  const size = contentLength(response.headers.get('content-length'));
  if (!Number.isSafeInteger(size) || size < 0) {
    throw new DeltaError('IO_FAILURE', `External HTTP response omitted content length: ${redactedUrl(url)}`);
  }
  const time = modifiedAt(response.headers.get('last-modified') ?? undefined);
  return { size, ...(time === undefined ? {} : { modifiedAt: time }) };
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
  const url = externalHttpUrl(uri);
  if (range && range.start === range.end) {return new Uint8Array();}
  const header = rangeHeader(range);
  const response = await fetchWithSafeRedirects(fetch, url,
    { ...(header ? { headers: { Range: header } } : {}), ...(signal ? { signal } : {}) },
    { crossOrigin: 'strip-headers', preserveHeaders: ['Range'] });
  if (!response.ok) {
    await discardBody(response);
    if (range && response.status === 416) {return new Uint8Array();}
    const error = new DeltaError('IO_FAILURE', `External HTTP read failed (${response.status}): ${redactedUrl(url)}`);
    Object.assign(error, { statusCode: response.status });
    if (response.status === 404) {Object.assign(error, { code: 'ENOENT' });}
    throw error;
  }
  const bytes = new Uint8Array(await response.arrayBuffer());
  if (!range) {return bytes;}
  if (response.status === 206) {
    if (bytes.length !== range.end - range.start) {throw new DeltaError('IO_FAILURE', `External HTTP server returned an incomplete range: ${redactedUrl(url)}`);}
    return bytes;
  }
  if (bytes.length >= range.end) {return bytes.subarray(range.start, range.end);}
  throw new DeltaError('IO_FAILURE', `External HTTP server returned an incomplete range: ${redactedUrl(url)}`);
}

export async function readExternalFile(
  allowed: boolean, uri: string, range?: ByteRange, signal?: AbortSignal,
): Promise<Uint8Array> {
  assertExternalFilesAllowed(allowed);
  try {
    return await readExternalHttp(uri, range, signal);
  } catch (error) {
    if (signal?.aborted) {signal.throwIfAborted();}
    throw storageReadError(error, uri);
  }
}

export async function statExternalFile(
  allowed: boolean, uri: string,
): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
  assertExternalFilesAllowed(allowed);
  return statExternalHttp(uri);
}
