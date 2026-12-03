import { Storage } from '@google-cloud/storage';
import { DeltaError } from './errors.js';
import { assertExternalFilesAllowed, contentLength, errorStatus, isMissingObject, isPreconditionFailure, missingObjectError, modifiedAt, normalizePrefix, objectKey, readExternalHttp, redactedUrl } from './cloud-storage-utils.js';
import type { ByteRange, DeltaStorage, StorageEntry, StorageFile } from './storage.js';

export interface GcsStorageOptions {
  readonly bucket: string;
  readonly prefix?: string;
  readonly client?: Storage;
  readonly allowExternalFiles?: boolean;
}

function isNotFound(error: unknown): boolean {
  return isMissingObject(error) || errorStatus(error) === 404;
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason !== undefined ? signal.reason : new DOMException('The operation was aborted', 'AbortError');
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {throw abortReason(signal);}
}

function abortError(signal: AbortSignal): Error {
  const reason = abortReason(signal);
  return reason instanceof Error ? reason : new DOMException('The operation was aborted', 'AbortError');
}

export class GcsStorage implements DeltaStorage {
  readonly bucket: string;
  readonly client: Storage;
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
    if (!directory) {return this.#prefix ? `${this.#prefix}/` : '';}
    return `${this.#key(directory)}/`;
  }

  async list(directory: string): Promise<readonly StorageEntry[]> {
    return this.#list(directory);
  }

  async #list(directory: string, startOffset?: string): Promise<readonly StorageEntry[]> {
    const prefix = this.#directoryPrefix(directory);
    const [files] = await this.client.bucket(this.bucket).getFiles({
      prefix, ...(startOffset === undefined ? {} : { startOffset }),
    });
    return files.flatMap((file) => {
      if (!file.name.startsWith(prefix)) {return [];}
      const name = file.name.slice(prefix.length);
      if (!name || name.includes('/')) {return [];}
      const time = modifiedAt(file.metadata.updated);
      return [{ name, ...(time === undefined ? {} : { modifiedAt: time }) }];
    });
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
      if (isNotFound(error)) {throw missingObjectError(error, key);}
      throw error;
    } finally {
      signal?.removeEventListener('abort', cancel);
    }
  }

  async stat(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    try {
      const [metadata] = await this.client.bucket(this.bucket).file(this.#key(key)).getMetadata();
      const size = Number(metadata.size);
      if (!Number.isSafeInteger(size) || size < 0) {throw new DeltaError('IO_FAILURE', `GCS returned an invalid object size: ${key}`);}
      const time = modifiedAt(metadata.updated);
      return { size, ...(time === undefined ? {} : { modifiedAt: time }) };
    } catch (error) {
      if (isNotFound(error)) {throw missingObjectError(error, key);}
      throw error;
    }
  }

  async create(key: string, contents: Uint8Array): Promise<boolean> {
    try {
      await this.client.bucket(this.bucket).file(this.#key(key)).save(Buffer.from(contents), {
        resumable: false, preconditionOpts: { ifGenerationMatch: 0 },
      });
      return true;
    } catch (error) {
      if (isPreconditionFailure(error)) {return false;}
      throw error;
    }
  }

  async replace(key: string, contents: Uint8Array): Promise<void> {
    await this.client.bucket(this.bucket).file(this.#key(key)).save(Buffer.from(contents), { resumable: false });
  }

  async remove(key: string): Promise<void> {
    await this.client.bucket(this.bucket).file(this.#key(key)).delete({ ignoreNotFound: true });
  }

  async *walk(directory: string): AsyncGenerator<StorageFile, void, unknown> {
    const prefix = this.#directoryPrefix(directory);
    const [files] = await this.client.bucket(this.bucket).getFiles({ prefix });
    for (const file of files) {
      if (!file.name.startsWith(prefix) || file.name === prefix) {continue;}
      const key = file.name.slice(this.#prefix ? this.#prefix.length + 1 : 0);
      let time = modifiedAt(file.metadata.updated);
      if (time === undefined) {time = modifiedAt((await file.getMetadata())[0].updated);}
      if (time === undefined) {throw new DeltaError('IO_FAILURE', `GCS omitted modification time for ${key}`);}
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
    if (!Number.isSafeInteger(size) || size < 0) {throw new DeltaError('IO_FAILURE', `External HTTP response omitted content length: ${redactedUrl(url)}`);}
    const time = modifiedAt(response.headers.get('last-modified') ?? undefined);
    return { size, ...(time === undefined ? {} : { modifiedAt: time }) };
  }
}
