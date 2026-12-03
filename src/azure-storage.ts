import { BlobServiceClient, ContainerClient } from '@azure/storage-blob';
import type { AnonymousCredential, BlobItem, StorageSharedKeyCredential } from '@azure/storage-blob';
import type { TokenCredential } from '@azure/core-auth';
import { DeltaError } from './errors.js';
import {
  assertExternalFilesAllowed, contentLength, errorStatus, isMissingObject, isPreconditionFailure, missingObjectError, modifiedAt,
  normalizePrefix, objectKey, readExternalHttp, redactedUrl,
} from './cloud-storage-utils.js';
import type { ByteRange, DeltaStorage, StorageEntry, StorageFile } from './storage.js';
import { isRecord } from './schema.js';

type AzureCredential = AnonymousCredential | StorageSharedKeyCredential | TokenCredential;

export type AzureBlobStorageOptions = {
  readonly containerClient: ContainerClient;
  readonly prefix?: string;
  readonly allowExternalFiles?: boolean;
} | {
  readonly containerUrl: string | URL;
  readonly credential?: AzureCredential;
  readonly prefix?: string;
  readonly allowExternalFiles?: boolean;
} | {
  readonly connectionString: string;
  readonly container: string;
  readonly prefix?: string;
  readonly allowExternalFiles?: boolean;
};

function isNotFound(error: unknown): boolean {
  return isMissingObject(error) || errorStatus(error) === 404;
}

function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === 'AbortError';
}

function abort(signal?: AbortSignal): void {
  if (!signal?.aborted) {return;}
  if (signal.reason !== undefined) {throw signal.reason;}
  throw new DOMException('The operation was aborted', 'AbortError');
}

function objectTime(item: BlobItem): number | undefined {
  return modifiedAt(item.properties.lastModified);
}

function isDirectoryBlob(item: BlobItem): boolean {
  if (item.name.endsWith('/')) {return true;}
  const topLevelType = isRecord(item) ? item.resourceType : undefined;
  const propertiesType = isRecord(item.properties) ? item.properties.resourceType : undefined;
  let resourceType: string | undefined;
  if (typeof topLevelType === 'string') {resourceType = topLevelType;}
  else if (typeof propertiesType === 'string') {resourceType = propertiesType;}
  return item.metadata?.hdi_isfolder?.toLowerCase() === 'true' || resourceType?.toLowerCase() === 'directory';
}

export class AzureBlobStorage implements DeltaStorage {
  readonly container: ContainerClient;
  readonly #prefix: string;
  readonly #allowExternalFiles: boolean;

  constructor(options: AzureBlobStorageOptions) {
    this.#prefix = normalizePrefix(options.prefix);
    this.#allowExternalFiles = options.allowExternalFiles ?? false;
    if ('containerClient' in options) {
      this.container = options.containerClient;
    } else if ('connectionString' in options) {
      this.container = BlobServiceClient.fromConnectionString(options.connectionString)
        .getContainerClient(options.container);
    } else {
      this.container = new ContainerClient(options.containerUrl.toString(), options.credential);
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
    const prefix = this.#directoryPrefix(directory);
    return this.#list(prefix);
  }

  async #list(prefix: string, startFrom?: string): Promise<readonly StorageEntry[]> {
    const entries: StorageEntry[] = [];
    for await (const item of this.container.listBlobsFlat({
      prefix, includeMetadata: true, ...(startFrom === undefined ? {} : { startFrom }),
    })) {
      if (!item.name.startsWith(prefix) || isDirectoryBlob(item)) {continue;}
      const name = item.name.slice(prefix.length);
      if (!name || name.includes('/')) {continue;}
      const time = objectTime(item);
      entries.push({ name, ...(time === undefined ? {} : { modifiedAt: time }) });
    }
    return entries;
  }

  async listFrom(directory: string, firstName: string): Promise<readonly StorageEntry[]> {
    const prefix = this.#directoryPrefix(directory);
    return this.#list(prefix, `${prefix}${firstName}`);
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    if (range && range.start === range.end) {return new Uint8Array();}
    abort(signal);
    try {
      const count = range ? range.end - range.start : undefined;
      const bytes = await this.container.getBlockBlobClient(this.#key(key))
        .downloadToBuffer(range?.start, count, signal ? { abortSignal: signal } : undefined);
      abort(signal);
      if (range && bytes.byteLength !== count) {
        throw new DeltaError('IO_FAILURE', `Azure Blob Storage returned an incomplete byte range for ${key}`);
      }
      return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    } catch (error) {
      if (isAbortError(error)) {throw error;}
      if (isNotFound(error)) {throw missingObjectError(error, key);}
      throw error;
    }
  }

  async stat(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    try {
      const properties = await this.container.getBlobClient(this.#key(key)).getProperties();
      const size = properties.contentLength;
      if (typeof size !== 'number' || !Number.isSafeInteger(size) || size < 0) {
        throw new DeltaError('IO_FAILURE', `Azure Blob Storage returned an invalid object size: ${key}`);
      }
      const time = modifiedAt(properties.lastModified);
      return { size, ...(time === undefined ? {} : { modifiedAt: time }) };
    } catch (error) {
      if (isNotFound(error)) {throw missingObjectError(error, key);}
      throw error;
    }
  }

  async create(key: string, contents: Uint8Array): Promise<boolean> {
    try {
      await this.container.getBlockBlobClient(this.#key(key)).uploadData(contents, {
        conditions: { ifNoneMatch: '*' },
      });
      return true;
    } catch (error) {
      if (isPreconditionFailure(error)) {return false;}
      throw error;
    }
  }

  async replace(key: string, contents: Uint8Array): Promise<void> {
    await this.container.getBlockBlobClient(this.#key(key)).uploadData(contents);
  }

  async remove(key: string): Promise<void> {
    await this.container.getBlobClient(this.#key(key)).deleteIfExists();
  }

  async *walk(directory: string): AsyncGenerator<StorageFile, void, unknown> {
    const prefix = this.#directoryPrefix(directory);
    for await (const item of this.container.listBlobsFlat({ prefix, includeMetadata: true })) {
      if (!item.name.startsWith(prefix) || item.name === prefix || isDirectoryBlob(item)) {continue;}
      const key = item.name.slice(this.#prefix ? this.#prefix.length + 1 : 0);
      const time = objectTime(item);
      if (time === undefined) {throw new DeltaError('IO_FAILURE', `Azure Blob Storage omitted modification time for ${key}`);}
      yield { key, modifiedAt: time };
    }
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
    if (!Number.isSafeInteger(size) || size < 0) {
      throw new DeltaError('IO_FAILURE', `External HTTP response omitted content length: ${redactedUrl(url)}`);
    }
    const time = modifiedAt(response.headers.get('last-modified') ?? undefined);
    return { size, ...(time === undefined ? {} : { modifiedAt: time }) };
  }
}
