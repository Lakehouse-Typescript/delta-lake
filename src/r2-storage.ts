import type { S3Client } from '@aws-sdk/client-s3';
import { DeltaError } from './errors.js';
import { assertExternalFilesAllowed } from './cloud-storage-utils.js';
import { S3Storage } from './s3-storage.js';
import type { ByteRange, DeltaStorage, StorageEntry, StorageFile } from './storage.js';

export interface R2StorageOptions {
  readonly bucket: string;
  readonly prefix?: string;
  readonly accountId?: string;
  readonly client?: S3Client;
  readonly accessKeyId?: string;
  readonly secretAccessKey?: string;
  readonly sessionToken?: string;
  readonly allowExternalFiles?: boolean;
}

export class R2Storage implements DeltaStorage {
  readonly verifyLogIdentity = true;
  readonly #s3: S3Storage;
  readonly #allowExternalFiles: boolean;

  constructor(options: R2StorageOptions) {
    this.#allowExternalFiles = options.allowExternalFiles ?? false;
    if (!options.client && !options.accountId) {
      throw new DeltaError('INVALID_ARGUMENT', 'R2 S3-compatible storage requires an account ID or configured S3 client');
    }
    const hasKeys = Boolean(options.accessKeyId && options.secretAccessKey);
    const hasCredentialOptions = [options.accessKeyId, options.secretAccessKey, options.sessionToken]
      .some((value) => value !== undefined);
    if (hasCredentialOptions && !hasKeys) {
      throw new DeltaError('INVALID_ARGUMENT', 'R2 credentials require both an access key ID and a secret access key');
    }
    const credentials = options.accessKeyId && options.secretAccessKey
      ? { accessKeyId: options.accessKeyId, secretAccessKey: options.secretAccessKey,
        ...(options.sessionToken === undefined ? {} : { sessionToken: options.sessionToken }) }
      : undefined;
    this.#s3 = new S3Storage({
      bucket: options.bucket,
      ...(options.prefix === undefined ? {} : { prefix: options.prefix }),
      region: 'auto',
      forcePathStyle: true,
      ...(options.client === undefined ? {} : { client: options.client }),
      allowExternalFiles: options.allowExternalFiles ?? false,
      ...(options.accountId === undefined ? {} : { endpoint: `https://${options.accountId}.r2.cloudflarestorage.com` }),
      ...(credentials === undefined ? {} : { credentials }),
    });
  }

  list(directory: string): Promise<readonly StorageEntry[]> {
    return this.#s3.list(directory);
  }

  listFrom(directory: string, firstName: string): Promise<readonly StorageEntry[]> {
    return this.#s3.listFrom(directory, firstName);
  }

  read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    return this.#s3.read(key, range, signal);
  }

  stat(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    return this.#s3.stat(key);
  }

  create(key: string, contents: Uint8Array): Promise<boolean> {
    return this.#s3.create(key, contents);
  }

  replace(key: string, contents: Uint8Array): Promise<void> {
    return this.#s3.replace(key, contents);
  }

  remove(key: string): Promise<void> {
    return this.#s3.remove(key);
  }

  removeBatch(keys: readonly string[]): Promise<void> {
    return this.#s3.removeBatch(keys);
  }

  async *walk(directory: string): AsyncGenerator<StorageFile, void, unknown> {
    yield* this.#s3.walk(directory);
  }

  readExternal(uri: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    assertExternalFilesAllowed(this.#allowExternalFiles);
    return this.#s3.readExternal(uri, range, signal);
  }

  statExternal(uri: string): Promise<{ readonly size: number; readonly modifiedAt?: number }> {
    assertExternalFilesAllowed(this.#allowExternalFiles);
    return this.#s3.statExternal(uri);
  }
}
