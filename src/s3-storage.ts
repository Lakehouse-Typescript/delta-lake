import { randomUUID } from 'node:crypto';
import {
  DeleteObjectCommand, GetObjectCommand, HeadObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client,
} from '@aws-sdk/client-s3';
import type { S3ClientConfig } from '@aws-sdk/client-s3';
import { DeltaError } from './errors.js';
import { assertExternalFilesAllowed, contentLength, errorStatus, isConditionalRequestConflict, isMissingObject, isPreconditionFailure, missingObjectError, modifiedAt, normalizePrefix, objectKey, readExternalHttp, rangeHeader, redactedUrl } from './cloud-storage-utils.js';
import type { ByteRange, DeltaStorage, StorageEntry, StorageFile } from './storage.js';

export interface S3StorageOptions {
  readonly bucket: string;
  readonly prefix?: string;
  readonly client?: S3Client;
  readonly region?: string;
  readonly endpoint?: string | URL;
  readonly forcePathStyle?: boolean;
  readonly credentials?: S3ClientConfig['credentials'];
  readonly allowExternalFiles?: boolean;
}

function statusOf(error: unknown): number | undefined {
  return errorStatus(error);
}

function notFound(error: unknown): boolean {
  return isMissingObject(error) || statusOf(error) === 404;
}

export class S3Storage implements DeltaStorage {
  readonly bucket: string;
  readonly client: S3Client;
  readonly #prefix: string;
  readonly #allowExternalFiles: boolean;
  #conditionalWriteCheck: Promise<void> | undefined;

  constructor(options: S3StorageOptions) {
    if (!options.bucket) {throw new DeltaError('INVALID_ARGUMENT', 'S3 storage requires a bucket name');}
    this.bucket = options.bucket;
    this.#prefix = normalizePrefix(options.prefix);
    this.#allowExternalFiles = options.allowExternalFiles ?? false;
    const config: S3ClientConfig = {
      ...(options.region === undefined ? {} : { region: options.region }),
      ...(options.endpoint === undefined ? {} : { endpoint: options.endpoint.toString() }),
      ...(options.forcePathStyle === undefined ? {} : { forcePathStyle: options.forcePathStyle }),
      ...(options.credentials === undefined ? {} : { credentials: options.credentials }),
    };
    this.client = options.client ?? new S3Client(config);
  }

  #key(key: string): string {
    return objectKey(this.#prefix, key);
  }

  async #ensureConditionalWrites(): Promise<void> {
    let check = this.#conditionalWriteCheck;
    if (!check) {
      check = this.#probeConditionalWrites();
      this.#conditionalWriteCheck = check;
    }
    try {await check;} catch (error) {
      if (this.#conditionalWriteCheck === check) {this.#conditionalWriteCheck = undefined;}
      throw error;
    }
  }

  async #probeConditionalWrites(): Promise<void> {
    const key = this.#key(`_delta_log/.delta-lake-ts-condition-check-${randomUUID()}`);
    const contents = Uint8Array.of(0x64, 0x65, 0x6c, 0x74, 0x61);
    let created = false;
    try {
      await this.client.send(new PutObjectCommand({
        Bucket: this.bucket, Key: key, Body: contents, IfNoneMatch: '*',
      }));
      created = true;
      let rejected = false;
      try {
        await this.client.send(new PutObjectCommand({
          Bucket: this.bucket, Key: key, Body: contents, IfNoneMatch: '*',
        }));
      } catch (error) {
        if (!isPreconditionFailure(error)) {throw error;}
        rejected = true;
      }
      if (!rejected) {
        throw new DeltaError('UNSUPPORTED_FEATURE', 'S3 endpoint does not enforce If-None-Match conditional writes');
      }
    } finally {
      if (created) {
        await this.client.send(new DeleteObjectCommand({ Bucket: this.bucket, Key: key }));
      }
    }
  }

  #directoryPrefix(directory: string): string {
    if (!directory) {return this.#prefix ? `${this.#prefix}/` : '';}
    return `${this.#key(directory)}/`;
  }

  async list(directory: string): Promise<readonly StorageEntry[]> {
    return this.#list(directory);
  }

  async #list(directory: string, startAfter?: string): Promise<readonly StorageEntry[]> {
    const prefix = this.#directoryPrefix(directory);
    const entries: StorageEntry[] = [];
    let continuationToken: string | undefined;
    do {
      const request: { Bucket: string; Prefix: string; Delimiter: string; ContinuationToken?: string; StartAfter?: string } = {
        Bucket: this.bucket, Prefix: prefix, Delimiter: '/',
      };
      if (continuationToken) {request.ContinuationToken = continuationToken;}
      else if (startAfter !== undefined) {request.StartAfter = startAfter;}
      const response = await this.client.send(new ListObjectsV2Command(request));
      for (const item of response.Contents ?? []) {
        if (!item.Key || !item.Key.startsWith(prefix)) {continue;}
        const name = item.Key.slice(prefix.length);
        if (!name || name.includes('/')) {continue;}
        const time = modifiedAt(item.LastModified);
        entries.push({ name, ...(time === undefined ? {} : { modifiedAt: time }) });
      }
      continuationToken = response.IsTruncated ? response.NextContinuationToken : undefined;
    } while (continuationToken);
    return entries;
  }

  async listFrom(directory: string, firstName: string): Promise<readonly StorageEntry[]> {
    const key = `${this.#directoryPrefix(directory)}${firstName}`;
    const [exact, after] = await Promise.all([
      this.client.send(new HeadObjectCommand({ Bucket: this.bucket, Key: key })).then((response) => {
        const time = modifiedAt(response.LastModified);
        return [{ name: firstName, ...(time === undefined ? {} : { modifiedAt: time }) }];
      }).catch((error: unknown) => {
        if (notFound(error)) {return [];}
        throw error;
      }),
      this.#list(directory, key),
    ]);
    return [...exact, ...after];
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    if (range && range.start === range.end) {return new Uint8Array();}
    const header = rangeHeader(range);
    const response = await this.client.send(new GetObjectCommand({
      Bucket: this.bucket, Key: this.#key(key), ...(header ? { Range: header } : {}),
    }), signal === undefined ? {} : { abortSignal: signal }).catch((error: unknown) => {
      if (notFound(error)) {throw missingObjectError(error, key);}
      throw error;
    });
    if (!response.Body) {
      if (range && range.end > range.start) {throw new DeltaError('IO_FAILURE', `S3 returned an incomplete byte range for ${key}`);}
      return new Uint8Array();
    }
    const bytes = new Uint8Array(await response.Body.transformToByteArray());
    if (range && bytes.byteLength !== range.end - range.start) {
      throw new DeltaError('IO_FAILURE', `S3 returned an incomplete byte range for ${key}`);
    }
    return bytes;
  }

  async stat(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    try {
      const response = await this.client.send(new HeadObjectCommand({ Bucket: this.bucket, Key: this.#key(key) }));
      const size = response.ContentLength;
      if (size === undefined || !Number.isSafeInteger(size) || size < 0) {
        throw new DeltaError('IO_FAILURE', `S3 returned an invalid object size: ${key}`);
      }
      const time = modifiedAt(response.LastModified);
      return { size, ...(time === undefined ? {} : { modifiedAt: time }) };
    } catch (error) {
      if (notFound(error)) {throw missingObjectError(error, key);}
      throw error;
    }
  }

  async create(key: string, contents: Uint8Array): Promise<boolean> {
    await this.#ensureConditionalWrites();
    let conflict: unknown;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        await this.client.send(new PutObjectCommand({
          Bucket: this.bucket, Key: this.#key(key), Body: contents, ContentType: 'application/octet-stream', IfNoneMatch: '*',
        }));
        return true;
      } catch (error) {
        if (isPreconditionFailure(error)) {return false;}
        if (!isConditionalRequestConflict(error)) {throw error;}
        conflict = error;
        if (attempt < 2) {await new Promise((resolve) => setTimeout(resolve, 10 * (attempt + 1)));}
      }
    }
    try {
      await this.stat(key);
      return false;
    } catch (error) {
      if (notFound(error)) {throw conflict;}
      throw error;
    }
  }

  async replace(key: string, contents: Uint8Array): Promise<void> {
    await this.client.send(new PutObjectCommand({
      Bucket: this.bucket, Key: this.#key(key), Body: contents, ContentType: 'application/octet-stream',
    }));
  }

  async remove(key: string): Promise<void> {
    await this.client.send(new DeleteObjectCommand({ Bucket: this.bucket, Key: this.#key(key) }));
  }

  async *walk(directory: string): AsyncGenerator<StorageFile, void, unknown> {
    const prefix = this.#directoryPrefix(directory);
    let continuationToken: string | undefined;
    do {
      const response = await this.client.send(new ListObjectsV2Command({
        Bucket: this.bucket, Prefix: prefix, ...(continuationToken ? { ContinuationToken: continuationToken } : {}),
      }));
      for (const item of response.Contents ?? []) {
        if (!item.Key || item.Key === prefix || !item.Key.startsWith(prefix)) {continue;}
        const key = item.Key.slice(this.#prefix ? this.#prefix.length + 1 : 0);
        const time = modifiedAt(item.LastModified);
        if (time === undefined) {throw new DeltaError('IO_FAILURE', `S3 omitted modification time for ${key}`);}
        yield { key, modifiedAt: time };
      }
      continuationToken = response.IsTruncated ? response.NextContinuationToken : undefined;
    } while (continuationToken);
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
