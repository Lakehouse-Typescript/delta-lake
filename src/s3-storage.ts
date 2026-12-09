import {
  DeleteObjectCommand, DeleteObjectsCommand, GetObjectCommand, HeadObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client,
} from '@aws-sdk/client-s3';
import type { S3ClientConfig } from '@aws-sdk/client-s3';
import { DeltaError } from './errors.js';
import {
  cloudObjectStat, createCloudObjectIfAbsent, directEntries, directoryKeyPrefix, isConditionalRequestConflict, isMissingObject,
  isPreconditionFailure, modifiedAt, normalizePrefix, objectKey, rangeHeader,
  readExternalFile, relativeObjectKey, statExternalFile, storageReadError,
} from './cloud-storage-utils.js';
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

function nextListToken(response: { IsTruncated?: boolean | undefined; NextContinuationToken?: string | undefined }, previous?: string): string | undefined {
  if (!response.IsTruncated) {return;}
  const token = response.NextContinuationToken;
  if (!token || token === previous) {throw new DeltaError('IO_FAILURE', 'S3 returned a truncated listing without a new continuation token');}
  return token;
}

export class S3Storage implements DeltaStorage {
  readonly verifyLogIdentity = true;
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
    // A fixed marker lets append-only roles verify the endpoint without cleanup.
    const key = this.#key('.delta-lake-ts-internal/.delta-lake-ts-condition-check-v1');
    const input = { Bucket: this.bucket, Key: key, Body: Uint8Array.of(0x64, 0x65, 0x6c, 0x74, 0x61), IfNoneMatch: '*' };
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        await this.client.send(new PutObjectCommand(input));
      } catch (error) {
        if (isPreconditionFailure(error) || isConditionalRequestConflict(error)) {return;}
        throw error;
      }
    }
    throw new DeltaError('UNSUPPORTED_FEATURE', 'S3 endpoint does not enforce If-None-Match conditional writes');
  }

  #directoryPrefix(directory: string): string {
    return directoryKeyPrefix(this.#prefix, directory);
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
      entries.push(...directEntries(response.Contents ?? [], prefix, (item) => item.Key, (item) => modifiedAt(item.LastModified)));
      continuationToken = nextListToken(response, continuationToken);
    } while (continuationToken);
    return entries;
  }

  async listFrom(directory: string, firstName: string): Promise<readonly StorageEntry[]> {
    const key = `${this.#directoryPrefix(directory)}${firstName}`;
    if (directory === '_delta_log' && /^\d{20}$/.test(firstName)) {return this.#list(directory, key);}
    const [exact, after] = await Promise.all([
      this.client.send(new HeadObjectCommand({ Bucket: this.bucket, Key: key })).then((response) => {
        const time = modifiedAt(response.LastModified);
        return [{ name: firstName, ...(time === undefined ? {} : { modifiedAt: time }) }];
      }).catch((error: unknown) => {
        if (isMissingObject(error)) {return [];}
        throw error;
      }),
      this.#list(directory, key),
    ]);
    return [...exact, ...after];
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    if (range && range.start === range.end) {return new Uint8Array();}
    try {
      const header = rangeHeader(range);
      const response = await this.client.send(new GetObjectCommand({
        Bucket: this.bucket, Key: this.#key(key), ...(header ? { Range: header } : {}),
      }), signal === undefined ? {} : { abortSignal: signal });
      if (!response.Body) {
        if (range && range.end > range.start) {throw new DeltaError('IO_FAILURE', `S3 returned an incomplete byte range for ${key}`);}
        return new Uint8Array();
      }
      const bytes = new Uint8Array(await response.Body.transformToByteArray());
      if (range && bytes.byteLength !== range.end - range.start) {
        throw new DeltaError('IO_FAILURE', `S3 returned an incomplete byte range for ${key}`);
      }
      return bytes;
    } catch (error) {
      if (signal?.aborted) {signal.throwIfAborted();}
      throw storageReadError(error, key);
    }
  }

  async stat(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    return cloudObjectStat('S3', key, async () => {
      const response = await this.client.send(new HeadObjectCommand({ Bucket: this.bucket, Key: this.#key(key) }));
      return { size: response.ContentLength, modifiedAt: response.LastModified };
    });
  }

  async create(key: string, contents: Uint8Array): Promise<boolean> {
    await this.#ensureConditionalWrites();
    let conflict: unknown;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        return await createCloudObjectIfAbsent(() => this.client.send(new PutObjectCommand({
          Bucket: this.bucket, Key: this.#key(key), Body: contents, ContentType: 'application/octet-stream', IfNoneMatch: '*',
        })));
      } catch (error) {
        if (!isConditionalRequestConflict(error)) {throw error;}
        conflict = error;
        if (attempt < 2) {await new Promise((resolve) => setTimeout(resolve, 10 * (attempt + 1)));}
      }
    }
    try {
      await this.stat(key);
      return false;
    } catch (error) {
      if (isMissingObject(error)) {throw conflict;}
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

  async removeBatch(keys: readonly string[]): Promise<void> {
    if (!keys.length) {return;}
    const response = await this.client.send(new DeleteObjectsCommand({
      Bucket: this.bucket,
      Delete: { Objects: keys.map((key) => ({ Key: this.#key(key) })), Quiet: true },
    }));
    const failure = response.Errors?.[0];
    if (failure) {
      throw new DeltaError('IO_FAILURE', `S3 vacuum deletion failed for ${failure.Key}: ${failure.Code} ${failure.Message}`);
    }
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
        const key = relativeObjectKey(this.#prefix, item.Key);
        const time = modifiedAt(item.LastModified);
        if (time === undefined) {throw new DeltaError('IO_FAILURE', `S3 omitted modification time for ${key}`);}
        yield { key, modifiedAt: time };
      }
      continuationToken = nextListToken(response, continuationToken);
    } while (continuationToken);
  }

  readExternal(uri: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    return readExternalFile(this.#allowExternalFiles, uri, range, signal);
  }

  async statExternal(uri: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    return statExternalFile(this.#allowExternalFiles, uri);
  }
}
