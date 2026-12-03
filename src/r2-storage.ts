import type { S3Client } from '@aws-sdk/client-s3';
import { DeltaError } from './errors.js';
import { assertExternalFilesAllowed, contentLength, errorStatus, isMissingObject, missingObjectError, modifiedAt, normalizePrefix, objectKey, readExternalHttp, redactedUrl } from './cloud-storage-utils.js';
import { S3Storage } from './s3-storage.js';
import type { ByteRange, DeltaStorage, StorageEntry, StorageFile } from './storage.js';

interface R2ObjectMetadata {
  readonly key: string;
  readonly size: number;
  readonly uploaded: Date;
}

interface R2ObjectBody extends R2ObjectMetadata {
  arrayBuffer(): Promise<ArrayBuffer>;
}

export interface R2BucketBinding {
  head(key: string): Promise<R2ObjectMetadata | null>;
  get(key: string, options?: { readonly range?: { readonly offset: number; readonly length: number } }): Promise<R2ObjectBody | null>;
  put(key: string, value: Uint8Array, options?: { readonly onlyIf?: { readonly etagDoesNotMatch: string } }): Promise<R2ObjectMetadata | null>;
  delete(key: string): Promise<void>;
  list(options?: { readonly prefix?: string; readonly delimiter?: string; readonly cursor?: string }): Promise<{
    readonly objects: readonly R2ObjectMetadata[];
    readonly truncated: boolean;
    readonly cursor?: string;
  }>;
}

export type R2StorageOptions = {
  readonly binding: R2BucketBinding;
  readonly prefix?: string;
  readonly allowExternalFiles?: boolean;
} | {
  readonly bucket: string;
  readonly prefix?: string;
  readonly accountId?: string;
  readonly client?: S3Client;
  readonly accessKeyId?: string;
  readonly secretAccessKey?: string;
  readonly sessionToken?: string;
  readonly allowExternalFiles?: boolean;
};

export class R2Storage implements DeltaStorage {
  readonly #binding: R2BucketBinding | undefined;
  readonly #s3: S3Storage | undefined;
  readonly #prefix: string;
  readonly #allowExternalFiles: boolean;

  constructor(options: R2StorageOptions) {
    this.#prefix = normalizePrefix(options.prefix);
    this.#allowExternalFiles = options.allowExternalFiles ?? false;
    if ('binding' in options) {
      this.#binding = options.binding;
    } else {
      if (!options.client && !options.accountId) {
        throw new DeltaError('INVALID_ARGUMENT', 'R2 S3-compatible storage requires an account ID or configured S3 client');
      }
      const credentials = options.accessKeyId && options.secretAccessKey
        ? { accessKeyId: options.accessKeyId, secretAccessKey: options.secretAccessKey,
          ...(options.sessionToken === undefined ? {} : { sessionToken: options.sessionToken }) }
        : undefined;
      this.#s3 = new S3Storage({
        bucket: options.bucket, ...(options.prefix === undefined ? {} : { prefix: options.prefix }), region: 'auto', forcePathStyle: true,
        ...(options.client === undefined ? {} : { client: options.client }),
        allowExternalFiles: this.#allowExternalFiles,
        ...(options.accountId === undefined ? {} : { endpoint: `https://${options.accountId}.r2.cloudflarestorage.com` }),
        ...(credentials === undefined ? {} : { credentials }),
      });
    }
  }

  #key(key: string): string {
    return objectKey(this.#prefix, key);
  }

  #directoryPrefix(directory: string): string {
    if (!directory) {return this.#prefix ? `${this.#prefix}/` : '';}
    return `${this.#key(directory)}/`;
  }

  async list(directory: string): Promise<readonly StorageEntry[]> {
    if (this.#s3) {return this.#s3.list(directory);}
    const prefix = this.#directoryPrefix(directory);
    const entries: StorageEntry[] = [];
    let cursor: string | undefined;
    do {
      const page = await this.#binding?.list({ prefix, delimiter: '/', ...(cursor ? { cursor } : {}) });
      for (const object of page?.objects ?? []) {
        if (!object.key.startsWith(prefix)) {continue;}
        const name = object.key.slice(prefix.length);
        if (!name || name.includes('/')) {continue;}
        const time = modifiedAt(object.uploaded);
        entries.push({ name, ...(time === undefined ? {} : { modifiedAt: time }) });
      }
      cursor = page?.truncated ? page.cursor : undefined;
    } while (cursor);
    return entries;
  }

  async listFrom(directory: string, firstName: string): Promise<readonly StorageEntry[]> {
    return (await this.list(directory)).filter(({ name }) => name >= firstName);
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    if (this.#s3) {return this.#s3.read(key, range, signal);}
    if (range && range.start === range.end) {return new Uint8Array();}
    if (signal?.aborted) {if (signal.reason !== undefined) {throw signal.reason;} throw new DOMException('The operation was aborted', 'AbortError');}
    const response = await this.#binding?.get(this.#key(key), range
      ? { range: { offset: range.start, length: range.end - range.start } } : undefined);
    if (!response) {throw missingObjectError(undefined, key);}
    if (signal?.aborted) {if (signal.reason !== undefined) {throw signal.reason;} throw new DOMException('The operation was aborted', 'AbortError');}
    const bytes = new Uint8Array(await response.arrayBuffer());
    if (range && bytes.length !== range.end - range.start) {throw new DeltaError('IO_FAILURE', `R2 returned an incomplete byte range for ${key}`);}
    return bytes;
  }

  async stat(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    if (this.#s3) {return this.#s3.stat(key);}
    try {
      const object = await this.#binding?.head(this.#key(key));
      if (!object) {throw missingObjectError(undefined, key);}
      if (!Number.isSafeInteger(object.size) || object.size < 0) {throw new DeltaError('IO_FAILURE', `R2 returned an invalid object size: ${key}`);}
      const time = modifiedAt(object.uploaded);
      return { size: object.size, ...(time === undefined ? {} : { modifiedAt: time }) };
    } catch (error) {
      if (isMissingObject(error) || errorStatus(error) === 404) {throw missingObjectError(error, key);}
      throw error;
    }
  }

  async create(key: string, contents: Uint8Array): Promise<boolean> {
    if (this.#s3) {return this.#s3.create(key, contents);}
    return (await this.#binding?.put(this.#key(key), contents, { onlyIf: { etagDoesNotMatch: '*' } })) !== null;
  }

  async replace(key: string, contents: Uint8Array): Promise<void> {
    if (this.#s3) {return this.#s3.replace(key, contents);}
    await this.#binding?.put(this.#key(key), contents);
  }

  async remove(key: string): Promise<void> {
    if (this.#s3) {return this.#s3.remove(key);}
    await this.#binding?.delete(this.#key(key));
  }

  async *walk(directory: string): AsyncGenerator<StorageFile, void, unknown> {
    if (this.#s3) {yield* this.#s3.walk(directory); return;}
    const prefix = this.#directoryPrefix(directory);
    let cursor: string | undefined;
    do {
      const page = await this.#binding?.list({ prefix, ...(cursor ? { cursor } : {}) });
      for (const object of page?.objects ?? []) {
        if (!object.key.startsWith(prefix) || object.key === prefix) {continue;}
        const key = object.key.slice(this.#prefix ? this.#prefix.length + 1 : 0);
        const time = modifiedAt(object.uploaded);
        if (time === undefined) {throw new DeltaError('IO_FAILURE', `R2 omitted modification time for ${key}`);}
        yield { key, modifiedAt: time };
      }
      cursor = page?.truncated ? page.cursor : undefined;
    } while (cursor);
  }

  readExternal(uri: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    assertExternalFilesAllowed(this.#allowExternalFiles);
    return this.#s3 ? this.#s3.readExternal(uri, range, signal) : readExternalHttp(uri, range, signal);
  }

  statExternal(uri: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    assertExternalFilesAllowed(this.#allowExternalFiles);
    if (this.#s3) {return this.#s3.statExternal(uri);}
    return statExternalHttp(uri);
  }
}

async function statExternalHttp(uri: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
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
