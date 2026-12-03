import { DeltaError } from './errors.js';
import { assertExternalFilesAllowed, contentLength, redactedUrl } from './cloud-storage-utils.js';
import { fetchWithSafeRedirects } from './http-redirect.js';
import type { ByteRange, DeltaStorage, StorageEntry } from './storage.js';

export type HttpStorageLister = (directory: string) => Promise<readonly StorageEntry[]>;
type HeaderValues = ConstructorParameters<typeof Headers>[0];
export type HttpHeaders = HeaderValues | (() => HeaderValues | Promise<HeaderValues>);

export interface HttpStorageOptions {
  readonly baseUrl: string | URL;
  readonly list: HttpStorageLister;
  readonly headers?: HttpHeaders;
  readonly fetch?: typeof fetch;
  readonly allowExternalFiles?: boolean;
  /** Redirects always use the safe manual redirect flow. Retained for source compatibility. */
  readonly followOpaqueRedirects?: boolean;
}

function safeKey(key: string): string {
  if (!key || key.startsWith('/') || key.split('/').some((part) => !part || part === '.' || part === '..' || /[\\\0]/.test(part))) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid HTTP storage key: ${key}`);
  }
  return key;
}

function joinedUrl(root: URL, key: string): URL {
  const url = new URL(root);
  const prefix = url.pathname.replace(/\/+$/, '');
  const path = safeKey(key).split('/').map(encodeURIComponent).join('/');
  url.pathname = `${prefix}/${path}`;
  return url;
}

function rangeHeader(range?: ByteRange): string | undefined {
  if (!range) {return;}
  if (!Number.isSafeInteger(range.start) || !Number.isSafeInteger(range.end) || range.start < 0 || range.end < range.start) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid byte range');
  }
  if (range.end === range.start) {return 'bytes=0--1';}
  return `bytes=${range.start}-${range.end - 1}`;
}

function storageError(response: Response, url: URL): DeltaError {
  const error = new DeltaError('IO_FAILURE', `HTTP storage request failed (${response.status} ${response.statusText}): ${redactedUrl(url)}`);
  if (response.status === 404) {Object.assign(error, { code: 'ENOENT' });}
  return error;
}

async function requestHeaders(configured: HttpHeaders | undefined): Promise<Headers> {
  return new Headers(typeof configured === 'function' ? await configured() : configured);
}

export class HttpStorage implements DeltaStorage {
  readonly #baseUrl: URL;
  readonly #list: HttpStorageLister;
  readonly #headers: HttpHeaders | undefined;
  readonly #fetch: typeof fetch;
  readonly #allowExternalFiles: boolean;

  constructor({ baseUrl, list, headers, fetch: fetcher = fetch, allowExternalFiles = false }: HttpStorageOptions) {
    this.#baseUrl = new URL(baseUrl);
    if (!['http:', 'https:'].includes(this.#baseUrl.protocol)) {throw new DeltaError('INVALID_ARGUMENT', 'HTTP storage requires an HTTP or HTTPS base URL');}
    if (!this.#baseUrl.pathname.endsWith('/')) {this.#baseUrl.pathname += '/';}
    this.#list = list;
    this.#headers = headers;
    this.#fetch = fetcher;
    this.#allowExternalFiles = allowExternalFiles;
  }

  async list(directory: string): Promise<readonly StorageEntry[]> {
    return this.#list(directory);
  }

  async listFrom(directory: string, firstName: string): Promise<readonly StorageEntry[]> {
    return (await this.list(directory)).filter(({ name }) => name >= firstName);
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    return this.#readUrl(joinedUrl(this.#baseUrl, key), range, signal);
  }

  async readExternal(uri: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    assertExternalFilesAllowed(this.#allowExternalFiles);
    const url = new URL(uri);
    if (!['http:', 'https:'].includes(url.protocol)) {throw new DeltaError('INVALID_ARGUMENT', 'Unsupported HTTP external URI scheme');}
    return this.#readUrl(url, range, signal, false);
  }

  async stat(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    return this.#statUrl(joinedUrl(this.#baseUrl, key));
  }

  async statExternal(uri: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    assertExternalFilesAllowed(this.#allowExternalFiles);
    const url = new URL(uri);
    if (!['http:', 'https:'].includes(url.protocol)) {throw new DeltaError('INVALID_ARGUMENT', 'Unsupported HTTP external URI scheme');}
    return this.#statUrl(url, false);
  }

  async #readUrl(url: URL, range: ByteRange | undefined, signal: AbortSignal | undefined, useConfiguredHeaders = true): Promise<Uint8Array> {
    if (range && range.end === range.start) {return new Uint8Array();}
    const headers = await requestHeaders(useConfiguredHeaders ? this.#headers : undefined);
    const header = rangeHeader(range);
    if (header) {headers.set('Range', header);}
    const response = await fetchWithSafeRedirects(this.#fetch, url,
      { headers, ...(signal === undefined ? {} : { signal }) },
      { crossOrigin: 'strip-headers', preserveHeaders: ['Range'] });
    if (!response.ok && !(range && response.status === 416)) {throw storageError(response, url);}
    const bytes = new Uint8Array(await response.arrayBuffer());
    if (!range) {return bytes;}
    if (response.status === 206) {
      if (bytes.length !== range.end - range.start) {throw new DeltaError('IO_FAILURE', `HTTP server returned an incomplete byte range for ${redactedUrl(url)}`);}
      return bytes;
    }
    if (response.status === 416) {return new Uint8Array();}
    if (bytes.length >= range.end) {return bytes.subarray(range.start, range.end);}
    throw new DeltaError('IO_FAILURE', `HTTP server returned an incomplete byte range for ${redactedUrl(url)}`);
  }

  async #statUrl(url: URL, useConfiguredHeaders = true): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    const headers = await requestHeaders(useConfiguredHeaders ? this.#headers : undefined);
    const response = await fetchWithSafeRedirects(this.#fetch, url, { method: 'HEAD', headers },
      { crossOrigin: 'strip-headers' });
    if (!response.ok) {throw storageError(response, url);}
    const size = contentLength(response.headers.get('content-length'));
    if (!Number.isSafeInteger(size) || size < 0) {throw new DeltaError('IO_FAILURE', `HTTP storage response omitted a valid content length: ${redactedUrl(url)}`);}
    const modifiedAt = Date.parse(response.headers.get('last-modified') ?? '');
    return { size, ...(Number.isFinite(modifiedAt) ? { modifiedAt } : {}) };
  }
}
