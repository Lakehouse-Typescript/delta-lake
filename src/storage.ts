import { DeltaError } from './errors.js';
import { storageReadError } from './cloud-storage-utils.js';
export interface StorageEntry {
  readonly name: string;
  readonly modifiedAt?: number;
}

export interface ByteRange {
  readonly start: number;
  readonly end: number;
}

export interface StorageFile {
  readonly key: string;
  readonly modifiedAt: number;
}

/** Keys are decoded, slash-separated paths relative to the table root. */
export interface DeltaStorage {
  /** Lower the 512 KiB whole-file cache threshold for projected Parquet reads, in bytes. */
  readonly maxWholeFileReadBytes?: number;
  list(directory: string): Promise<readonly StorageEntry[]>;
  /** Lists files with their modification times when the storage can provide them efficiently. */
  listWithModificationTimes?(directory: string): Promise<readonly StorageEntry[]>;
  /** Returns entries whose names are at or after the inclusive lexical lower bound. */
  listFrom?(directory: string, firstName: string): Promise<readonly StorageEntry[]>;
  /** Identifies the current directory generation, stable through ordinary writes. */
  directoryIdentity?(directory: string): Promise<string | undefined>;
  /** Verifies the transaction-log generation before reusing a cached snapshot. */
  readonly verifyLogIdentity?: boolean;
  read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array>;
  /** Publishes a complete file atomically. Returns false if the key already exists. */
  create?(key: string, contents: Uint8Array): Promise<boolean>;
  /** Atomically replaces a metadata hint. Delta log commits always use create. */
  replace?(key: string, contents: Uint8Array): Promise<void>;
  remove?(key: string): Promise<void>;
  /** Removes a batch of revalidated keys, or throws on a removal failure. */
  removeBatch?(keys: readonly string[]): Promise<void>;
  stat?(key: string): Promise<{ readonly size: number; readonly modifiedAt?: number }>;
  /** Walks table-relative keys. Adapters may use the filter to skip files and subdirectories. */
  walk?(directory: string, include?: (key: string, directory: boolean) => boolean, prefetch?: boolean): AsyncIterable<StorageFile, void, unknown>;
  readExternal?(uri: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array>;
  statExternal?(uri: string): Promise<{ readonly size: number; readonly modifiedAt?: number }>;
}

export function dataLocation(path: string): { key: string; external: boolean } {
  if (/^[a-z][a-z\d+.-]*:/i.test(path)) {
    return { key: path, external: true };
  }
  if (/[?#]/.test(path) || !path) {throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta data path: ${path}`);}
  let parts: string[];
  try {
    parts = path.replace(/^\//, '').split('/').map(decodeURIComponent);
  } catch (cause) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta data path: ${path}`, { cause });
  }
  if (parts.some((part) => !part || part === '.' || part === '..' || /[/\\\0]/.test(part))) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta data path: ${path}`);
  }
  return path.startsWith('/')
    ? { key: `/${parts.join('/')}`, external: true }
    : { key: parts.join('/'), external: false };
}

export async function readData(storage: DeltaStorage, path: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
  const { key, external } = dataLocation(path);
  if (!external) {return readStorage(storage, key, range, signal);}
  if (!storage.readExternal) {throw new DeltaError('INVALID_ARGUMENT', 'External Delta data path is disabled');}
  try {
    return await storage.readExternal(key, range, signal);
  } catch (error) {
    if (signal?.aborted) {signal.throwIfAborted();}
    throw storageReadError(error, key);
  }
}

/** Reads an object and converts untyped adapter failures to Delta storage errors. */
export async function readStorage(
  storage: DeltaStorage,
  key: string,
  range?: ByteRange,
  signal?: AbortSignal,
): Promise<Uint8Array> {
  try {
    return await storage.read(key, range, signal);
  } catch (error) {
    if (signal?.aborted) {signal.throwIfAborted();}
    throw storageReadError(error, key);
  }
}
