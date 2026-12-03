import { DeltaError } from './errors.js';
import { assertExternalFilesAllowed, contentLength, missingObjectError, modifiedAt, normalizePrefix, objectKey, readExternalHttp, redactedUrl } from './cloud-storage-utils.js';
import type { ByteRange, DeltaStorage, StorageEntry, StorageFile } from './storage.js';

export interface R2BindingObjectMetadata {
  readonly key: string;
  readonly size: number;
  readonly uploaded: Date;
}

export interface R2BindingObject extends R2BindingObjectMetadata {
  arrayBuffer(): Promise<ArrayBuffer>;
}

export interface R2BucketBinding {
  head(key: string): Promise<R2BindingObjectMetadata | null>;
  get(key: string, options?: { readonly range?: { readonly offset: number; readonly length: number } }): Promise<R2BindingObject | null>;
  put(key: string, value: Uint8Array, options?: { readonly onlyIf?: { readonly etagDoesNotMatch: string } }): Promise<R2BindingObjectMetadata | null>;
  delete(key: string): Promise<void>;
  list(options?: { readonly prefix?: string; readonly delimiter?: string; readonly cursor?: string }): Promise<{
    readonly objects: readonly R2BindingObjectMetadata[];
    readonly truncated: boolean;
    readonly cursor?: string;
  }>;
}

export interface R2BindingStorageOptions {
  readonly binding: R2BucketBinding;
  readonly prefix?: string;
  readonly allowExternalFiles?: boolean;
}

function throwIfAborted(signal?: AbortSignal): void {
  if (!signal?.aborted) {return;}
  if (signal.reason !== undefined) {throw signal.reason;}
  throw new DOMException('The operation was aborted', 'AbortError');
}

export class R2BindingStorage implements DeltaStorage {
  readonly #binding: R2BucketBinding;
  readonly #prefix: string;
  readonly #allowExternalFiles: boolean;

  constructor({ binding, prefix, allowExternalFiles = false }: R2BindingStorageOptions) {
    this.#binding = binding;
    this.#prefix = normalizePrefix(prefix);
    this.#allowExternalFiles = allowExternalFiles;
  }

  #key(key: string): string {
    return objectKey(this.#prefix, key);
  }

  #directoryPrefix(directory: string): string {
    if (!directory) {return this.#prefix ? `${this.#prefix}/` : '';}
    return `${this.#key(directory)}/`;
  }

  async list(directory: string): Promise<readonly StorageEntry[]> {
    const prefix = this.#directoryPrefix(directory);
    const entries: StorageEntry[] = [];
    let cursor: string | undefined;
    do {
      const page = await this.#binding.list({ prefix, delimiter: '/', ...(cursor ? { cursor } : {}) });
      for (const object of page.objects) {
        if (!object.key.startsWith(prefix)) {continue;}
        const name = object.key.slice(prefix.length);
        if (!name || name.includes('/')) {continue;}
        const time = modifiedAt(object.uploaded);
        entries.push({ name, ...(time === undefined ? {} : { modifiedAt: time }) });
      }
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
    return entries;
  }

  async listFrom(directory: string, firstName: string): Promise<readonly StorageEntry[]> {
    return (await this.list(directory)).filter(({ name }) => name >= firstName);
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    if (range && range.start === range.end) {return new Uint8Array();}
    throwIfAborted(signal);
    const object = await this.#binding.get(this.#key(key), range
      ? { range: { offset: range.start, length: range.end - range.start } } : undefined);
    if (!object) {throw missingObjectError(undefined, key);}
    throwIfAborted(signal);
    const bytes = new Uint8Array(await object.arrayBuffer());
    if (range && bytes.byteLength !== range.end - range.start) {
      throw new DeltaError('IO_FAILURE', `R2 returned an incomplete byte range for ${key}`);
    }
    return bytes;
  }

  async stat(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    const object = await this.#binding.head(this.#key(key));
    if (!object) {throw missingObjectError(undefined, key);}
    if (!Number.isSafeInteger(object.size) || object.size < 0) {
      throw new DeltaError('IO_FAILURE', `R2 returned an invalid object size: ${key}`);
    }
    const time = modifiedAt(object.uploaded);
    return { size: object.size, ...(time === undefined ? {} : { modifiedAt: time }) };
  }

  async create(key: string, contents: Uint8Array): Promise<boolean> {
    const response = await this.#binding.put(this.#key(key), contents, { onlyIf: { etagDoesNotMatch: '*' } });
    return response !== null;
  }

  async replace(key: string, contents: Uint8Array): Promise<void> {
    await this.#binding.put(this.#key(key), contents);
  }

  async remove(key: string): Promise<void> {
    await this.#binding.delete(this.#key(key));
  }

  async *walk(directory: string): AsyncGenerator<StorageFile, void, unknown> {
    const prefix = this.#directoryPrefix(directory);
    let cursor: string | undefined;
    do {
      const page = await this.#binding.list({ prefix, ...(cursor ? { cursor } : {}) });
      for (const object of page.objects) {
        if (!object.key.startsWith(prefix) || object.key === prefix) {continue;}
        const key = object.key.slice(this.#prefix ? this.#prefix.length + 1 : 0);
        const time = modifiedAt(object.uploaded);
        if (time === undefined) {throw new DeltaError('IO_FAILURE', `R2 omitted modification time for ${key}`);}
        yield { key, modifiedAt: time };
      }
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
  }

  readExternal(uri: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    assertExternalFilesAllowed(this.#allowExternalFiles);
    return readExternalHttp(uri, range, signal);
  }

  async statExternal(uri: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    assertExternalFilesAllowed(this.#allowExternalFiles);
    const url = new URL(uri);
    const response = await fetch(url, { method: 'HEAD' });
    if (!response.ok) {
      const error = new DeltaError('IO_FAILURE', `External HTTP stat failed (${response.status}): ${redactedUrl(url)}`);
      if (response.status === 404) {Object.assign(error, { code: 'ENOENT' });}
      throw error;
    }
    const size = contentLength(response.headers.get('content-length'));
    if (!Number.isSafeInteger(size) || size < 0) {throw new DeltaError('IO_FAILURE', `External HTTP response omitted content length: ${redactedUrl(url)}`);}
    const time = modifiedAt(response.headers.get('last-modified') ?? undefined);
    return { size, ...(time === undefined ? {} : { modifiedAt: time }) };
  }
}
