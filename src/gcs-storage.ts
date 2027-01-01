import { Storage } from '@google-cloud/storage';
import type { Readable } from 'node:stream';
import { DeltaError } from './errors.js';
import {
  cloudObjectStat, createCloudObjectIfAbsent, directEntries, directoryKeyPrefix,
  modifiedAt, normalizePrefix, objectKey, readExternalFile, relativeObjectKey, statExternalFile, storageReadError,
} from './cloud-storage-utils.js';
import { throwIfAborted } from './progress.js';
import type { ByteRange, DeltaStorage, StorageEntry, StorageFile } from './storage.js';

export interface GcsFileMetadata {
  readonly size?: number | string;
  readonly updated?: string | number | Date;
}

export interface GcsFile {
  readonly name: string;
  readonly metadata: GcsFileMetadata;
  getMetadata(): Promise<readonly [GcsFileMetadata, ...unknown[]]>;
  createReadStream(options: { start?: number; end?: number }): Readable;
  save(data: Buffer, options: { resumable: false; preconditionOpts?: { ifGenerationMatch: 0 } }): Promise<unknown>;
  delete(options: { ignoreNotFound: true }): Promise<unknown>;
}

export interface GcsListOptions {
  prefix: string;
  delimiter?: string;
  startOffset?: string;
  autoPaginate?: boolean;
  maxResults?: number;
  pageToken?: string;
}

export type GcsFilePage = readonly [
  files: readonly Pick<GcsFile, 'name' | 'metadata' | 'getMetadata'>[],
  next?: { pageToken?: string } | null,
  ...rest: unknown[],
];

export interface GcsBucket {
  file(name: string): GcsFile;
  getFiles(options: GcsListOptions): Promise<GcsFilePage>;
}

/** The subset of the Google Cloud Storage client used by the Delta adapter. */
export interface GcsClient {
  bucket(name: string): GcsBucket;
}

export interface GcsStorageOptions {
  readonly bucket: string;
  readonly prefix?: string;
  readonly client?: GcsClient;
  readonly allowExternalFiles?: boolean;
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason !== undefined ? signal.reason : new DOMException('The operation was aborted', 'AbortError');
}

function abortError(signal: AbortSignal): Error {
  const reason = abortReason(signal);
  return reason instanceof Error ? reason : new DOMException('The operation was aborted', 'AbortError');
}

export class GcsStorage implements DeltaStorage {
  readonly verifyLogIdentity = true;
  readonly bucket: string;
  readonly client: GcsClient;
  readonly #prefix: string;
  readonly #allowExternalFiles: boolean;

  constructor(options: GcsStorageOptions) {
    if (!options.bucket) {throw new DeltaError('INVALID_ARGUMENT', 'Google Cloud Storage requires a bucket name');}
    this.bucket = options.bucket;
    this.#prefix = normalizePrefix(options.prefix);
    this.#allowExternalFiles = options.allowExternalFiles ?? false;
    this.client = options.client ?? new Storage();
  }

  #key(key: string): string {
    return objectKey(this.#prefix, key);
  }

  #directoryPrefix(directory: string): string {
    return directoryKeyPrefix(this.#prefix, directory);
  }

  async list(directory: string): Promise<readonly StorageEntry[]> {
    return this.#list(directory);
  }

  async #list(directory: string, startOffset?: string): Promise<readonly StorageEntry[]> {
    const prefix = this.#directoryPrefix(directory);
    const [files] = await this.client.bucket(this.bucket).getFiles({
      prefix, delimiter: '/', ...(startOffset === undefined ? {} : { startOffset }),
    });
    return directEntries(files, prefix, (file) => file.name, (file) => modifiedAt(file.metadata.updated));
  }

  async listFrom(directory: string, firstName: string): Promise<readonly StorageEntry[]> {
    const prefix = this.#directoryPrefix(directory);
    return this.#list(directory, `${prefix}${firstName}`);
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    if (range && range.start === range.end) {return new Uint8Array();}
    throwIfAborted(signal);
    const file = this.client.bucket(this.bucket).file(this.#key(key));
    const stream = file.createReadStream(range ? { start: range.start, end: range.end - 1 } : {});
    const cancel = (): void => {if (signal) {stream.destroy(abortError(signal));}};
    signal?.addEventListener('abort', cancel, { once: true });
    try {
      const chunks: Uint8Array[] = [];
      let length = 0;
      await new Promise<void>((resolve, reject) => {
        stream.once('error', reject);
        stream.once('end', resolve);
        stream.on('data', (chunk: unknown) => {
          if (!(chunk instanceof Uint8Array)) {
            stream.destroy(new DeltaError('IO_FAILURE', `GCS returned a non-binary response for ${key}`));
            return;
          }
          const bytes = new Uint8Array(chunk);
          chunks.push(bytes);
          length += bytes.byteLength;
        });
        if (signal?.aborted) {cancel();}
      });
      throwIfAborted(signal);
      const result = new Uint8Array(length);
      let offset = 0;
      for (const chunk of chunks) {result.set(chunk, offset); offset += chunk.byteLength;}
      if (range && result.byteLength !== range.end - range.start) {throw new DeltaError('IO_FAILURE', `GCS returned an incomplete byte range for ${key}`);}
      return result;
    } catch (error) {
      if (signal?.aborted) {throw abortReason(signal);}
      throw storageReadError(error, key);
    } finally {
      signal?.removeEventListener('abort', cancel);
    }
  }

  async stat(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    return cloudObjectStat('GCS', key, async () => {
      const [metadata] = await this.client.bucket(this.bucket).file(this.#key(key)).getMetadata();
      return { size: Number(metadata.size), modifiedAt: metadata.updated };
    });
  }

  async create(key: string, contents: Uint8Array): Promise<boolean> {
    return createCloudObjectIfAbsent(() => this.client.bucket(this.bucket).file(this.#key(key)).save(Buffer.from(contents), {
      resumable: false, preconditionOpts: { ifGenerationMatch: 0 },
    }));
  }

  async replace(key: string, contents: Uint8Array): Promise<void> {
    await this.client.bucket(this.bucket).file(this.#key(key)).save(Buffer.from(contents), { resumable: false });
  }

  async remove(key: string): Promise<void> {
    await this.client.bucket(this.bucket).file(this.#key(key)).delete({ ignoreNotFound: true });
  }

  async *walk(directory: string, include?: (key: string, directory: boolean) => boolean): AsyncGenerator<StorageFile, void, unknown> {
    const prefix = this.#directoryPrefix(directory);
    const bucket = this.client.bucket(this.bucket);
    let query: GcsListOptions | undefined = { prefix, autoPaginate: false, maxResults: 1_000 };
    while (query) {
      const [files, next]: GcsFilePage = await bucket.getFiles(query);
      for (const file of files) {
        if (!file.name.startsWith(prefix) || file.name === prefix) {continue;}
        const key = relativeObjectKey(this.#prefix, file.name);
        if (include && !include(key, false)) {continue;}
        let time = modifiedAt(file.metadata.updated);
        if (time === undefined) {time = modifiedAt((await file.getMetadata())[0].updated);}
        if (time === undefined) {throw new DeltaError('IO_FAILURE', `GCS omitted modification time for ${key}`);}
        yield { key, modifiedAt: time };
      }
      query = next?.pageToken ? { ...query, ...next, autoPaginate: false } : undefined;
    }
  }

  readExternal(uri: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    return readExternalFile(this.#allowExternalFiles, uri, range, signal);
  }

  async statExternal(uri: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    return statExternalFile(this.#allowExternalFiles, uri);
  }
}
