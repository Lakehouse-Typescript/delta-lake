/// <reference types="node" preserve="true" />

import { DeltaError, hasErrorCode, requireDefined } from './errors.js';
import { storageReadError } from './cloud-storage-utils.js';
import { randomUUID } from 'node:crypto';
import { constants, createReadStream } from 'node:fs';
import { link, lstat, mkdir, open, readdir, readFile, realpath, rename, stat, unlink } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { dirname, isAbsolute, join, parse, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { throwIfAborted } from './progress.js';
import type { ByteRange, DeltaStorage, StorageEntry, StorageFile } from './storage.js';

export interface FileStorageOptions {
  readonly allowExternalFiles?: boolean;
  readonly syncWrites?: boolean;
}

export const stageFile = Symbol('stageFile');
export const stageFiles = Symbol('stageFiles');
export const syncPublishedDirectories = Symbol('syncPublishedDirectories');
type FileEntry = readonly [key: string, contents: Uint8Array];
export interface StagedFile {
  readonly key: string;
  publish(): Promise<boolean>;
  discard(): Promise<void>;
}

async function syncDirectory(path: string): Promise<void> {
  const handle = await open(path, 'r');
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

async function canonicalPath(path: string): Promise<string> {
  const absolute = resolve(path);
  const root = parse(absolute).root;
  const segments = absolute.slice(root.length).split(sep).filter(Boolean);
  let current = root;
  for (let index = 0; index < segments.length; index++) {
    const segment = requireDefined(segments[index]);
    const candidate = resolve(current, segment);
    let info: Awaited<ReturnType<typeof lstat>>;
    try {
      info = await lstat(candidate);
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT') && !hasErrorCode(error, 'ENOTDIR')) {throw error;}
      return resolve(current, ...segments.slice(index));
    }
    current = info.isSymbolicLink() ? await realpath(candidate) : candidate;
  }
  return current;
}

async function normalizeNotDirectory(error: unknown, path: string): Promise<unknown> {
  if (!hasErrorCode(error, 'ENOENT') && !hasErrorCode(error, 'EEXIST')) {return error;}
  const root = parse(resolve(path)).root;
  for (let current = resolve(path); ; current = dirname(current)) {
    try {
      const info = await stat(current);
      if (!info.isDirectory()) {
        return Object.assign(
          new DeltaError('IO_FAILURE', `Path component is not a directory: ${current}`, { cause: error }),
          { code: 'ENOTDIR' },
        );
      }
    } catch (cause) {
      if (!hasErrorCode(cause, 'ENOENT') && !hasErrorCode(cause, 'ENOTDIR')) {return error;}
    }
    if (current === root) {return error;}
  }
}

function withinDirectory(directory: string, path: string): boolean {
  return path === directory || path.startsWith(directory.endsWith(sep) ? directory : directory + sep);
}

async function readPath(path: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
  throwIfAborted(signal);
  if (!range) {return readFile(path, signal ? { signal } : undefined);}
  const { start, end } = range;
  if (end <= start) {return new Uint8Array();}
  const length = end - start;
  if (Number.isSafeInteger(start) && start >= 0 && Number.isSafeInteger(end) && length <= 8 * 1024 * 1024) {
    const file = await open(path, 'r');
    try {
      const result = Buffer.allocUnsafeSlow(length);
      let filled = 0;
      while (filled < length) {
        throwIfAborted(signal);
        const { bytesRead } = await file.read(result, filled, length - filled, start + filled);
        if (!bytesRead) {throwIfAborted(signal); return new Uint8Array(result.subarray(0, filled));}
        filled += bytesRead;
      }
      throwIfAborted(signal);
      return result;
    } finally {
      await file.close();
    }
  }
  const chunks: Buffer[] = [];
  const stream = createReadStream(path, { start, end: end - 1, ...(signal === undefined ? {} : { signal }) });
  await new Promise<void>((resolveStream, rejectStream) => {
    stream.on('data', (chunk) => {chunks.push(Buffer.from(chunk));});
    stream.once('end', resolveStream);
    stream.once('error', rejectStream);
  });
  return Buffer.concat(chunks);
}

async function readHandle(file: FileHandle, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
  throwIfAborted(signal);
  if (!range) {
    return new Uint8Array(await file.readFile(signal === undefined ? undefined : { signal }));
  }
  const { start, end } = range;
  if (end <= start) {return new Uint8Array();}
  const length = end - start;
  if (!Number.isSafeInteger(start) || start < 0 || !Number.isSafeInteger(end) || !Number.isSafeInteger(length)) {
    throw new RangeError('Invalid file range');
  }
  const chunks: Buffer[] = [];
  let offset = start;
  let remaining = length;
  while (remaining > 0) {
    throwIfAborted(signal);
    const size = Math.min(remaining, 8 * 1024 * 1024);
    const chunk = Buffer.allocUnsafeSlow(size);
    const { bytesRead } = await file.read(chunk, 0, size, offset);
    if (!bytesRead) {break;}
    chunks.push(chunk.subarray(0, bytesRead));
    offset += bytesRead;
    remaining -= bytesRead;
  }
  throwIfAborted(signal);
  return Buffer.concat(chunks, length - remaining);
}

interface FileIdentity {
  readonly dev: bigint;
  readonly ino: bigint;
  readonly birthtimeNs: bigint;
}

function sameFileIdentity(left: FileIdentity, right: FileIdentity): boolean {
  return left.dev === right.dev && left.ino === right.ino && left.birthtimeNs === right.birthtimeNs;
}

export class FileStorage implements DeltaStorage {
  readonly root: string;
  readonly #allowExternalFiles: boolean;
  readonly #syncWrites: boolean;

  constructor(location: string | URL, options: FileStorageOptions = {}) {
    if (location === '') {throw new DeltaError('INVALID_ARGUMENT', 'Delta table path must not be empty');}
    if (typeof location === 'string' && /^[a-z][a-z\d+.-]*:\/\//i.test(location)
      && !/^[a-z]:[\\/]/i.test(location)) {
      const scheme = /^([a-z][a-z\d+.-]*):/i.exec(location)?.[1]?.toLowerCase();
      if (scheme !== 'file') {throw new DeltaError('INVALID_ARGUMENT', 'FileStorage accepts filesystem paths and file URLs');}
      location = new URL(location);
    }
    this.root = resolve(typeof location === 'string' ? location : fileURLToPath(location));
    this.#allowExternalFiles = options.allowExternalFiles ?? false;
    this.#syncWrites = options.syncWrites !== false;
  }

  get syncWrites(): boolean { return this.#syncWrites; }

  #path(key: string): string {
    if (isAbsolute(key) || key.split('/').includes('..') || /[\\\0]/.test(key)) {
      throw new DeltaError('INVALID_ARGUMENT', `Invalid storage key: ${key}`);
    }
    const path = resolve(this.root, key);
    return path;
  }

  async #containedPath(key: string): Promise<string> {
    const path = this.#path(key);
    const [root, target] = await Promise.all([canonicalPath(this.root), canonicalPath(path)]);
    if (!withinDirectory(root, target)) {
      throw new DeltaError('INVALID_ARGUMENT', `Storage key escapes the table directory: ${key}`);
    }
    return path;
  }

  async #openContainedFile(key: string): Promise<FileHandle> {
    const path = await this.#containedPath(key);
    const root = await canonicalPath(this.root);
    const target = await canonicalPath(path);
    if (!withinDirectory(root, target)) {
      throw new DeltaError('INVALID_ARGUMENT', `Storage key escapes the table directory: ${key}`);
    }

    let expected: Awaited<ReturnType<typeof stat>>;
    try {
      expected = await stat(target, { bigint: true });
    } catch (error) {
      throw await normalizeNotDirectory(error, target);
    }
    const verifiedTarget = await canonicalPath(target);
    if (!withinDirectory(root, verifiedTarget)) {
      throw new DeltaError('INVALID_ARGUMENT', `Storage key escapes the table directory: ${key}`);
    }
    const verified = await stat(verifiedTarget, { bigint: true });
    if (!sameFileIdentity(expected, verified)) {
      throw new DeltaError('INVALID_ARGUMENT', `Storage key changed while opening: ${key}`);
    }

    const noFollow = constants.O_NOFOLLOW ?? 0;
    const file = await open(verifiedTarget, constants.O_RDONLY | noFollow);
    try {
      const opened = await file.stat({ bigint: true });
      if (!sameFileIdentity(verified, opened)) {
        throw new DeltaError('INVALID_ARGUMENT', `Storage key changed while opening: ${key}`);
      }
      return file;
    } catch (error) {
      await file.close().catch(() => {});
      throw error;
    }
  }

  #externalPath(uri: string): string {
    if (!this.#allowExternalFiles) {throw new DeltaError('INVALID_ARGUMENT', 'External Delta data path is disabled');}
    if (isAbsolute(uri)) {return uri;}
    return fileURLToPath(uri);
  }

  async list(directory: string): Promise<readonly StorageEntry[]> {
    return this.listFrom(directory, '');
  }

  async listFrom(directory: string, firstName: string): Promise<readonly StorageEntry[]> {
    const path = await this.#containedPath(directory);
    try {
      const entries = await readdir(path, { withFileTypes: true });
      const result: StorageEntry[] = [];
      for (const entry of entries) {
        if (entry.name >= firstName && entry.isFile()) {result.push({ name: entry.name });}
      }
      return result;
    } catch (error) {
      if (hasErrorCode(error, 'ENOENT')) {return [];}
      throw error;
    }
  }

  async listWithModificationTimes(directory: string): Promise<readonly StorageEntry[]> {
    const path = await this.#containedPath(directory);
    try {
      const files = (await readdir(path, { withFileTypes: true })).filter((entry) => entry.isFile());
      const entries: StorageEntry[] = [];
      for (let start = 0; start < files.length; start += 32) {
        const batch = await Promise.all(files.slice(start, start + 32).map(async ({ name }) => {
          try {
            const info = await lstat(join(path, name));
            return info.isFile() ? { name, modifiedAt: info.mtimeMs } : undefined;
          } catch (error) {
            if (hasErrorCode(error, 'ENOENT')) {return undefined;}
            throw error;
          }
        }));
        for (const entry of batch) {if (entry !== undefined) {entries.push(entry);}}
      }
      return entries;
    } catch (error) {
      if (hasErrorCode(error, 'ENOENT')) {return [];}
      throw error;
    }
  }

  async directoryIdentity(directory: string): Promise<string | undefined> {
    try {
      const path = await this.#containedPath(directory);
      const info = await stat(path, { bigint: true });
      if (!info.isDirectory()) {throw Object.assign(new DeltaError('INVALID_ARGUMENT', `Not a directory: ${path}`), { code: 'ENOTDIR' });}
      const { dev, ino, birthtimeNs } = info;
      return `${dev}/${ino}/${birthtimeNs}`;
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) {throw error;}
    }
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    try {
      const file = await this.#openContainedFile(key);
      try {
        return await readHandle(file, range, signal);
      } finally {
        await file.close();
      }
    } catch (error) {
      if (signal?.aborted) {signal.throwIfAborted();}
      throw storageReadError(error, key);
    }
  }

  async readExternal(uri: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    try {
      return await readPath(this.#externalPath(uri), range, signal);
    } catch (error) {
      if (signal?.aborted) {signal.throwIfAborted();}
      throw storageReadError(error, uri);
    }
  }

  async stat(key: string) {
    try {
      const info = await stat(await this.#containedPath(key));
      return { size: info.size, modifiedAt: info.mtimeMs };
    } catch (error) {
      throw storageReadError(error, key);
    }
  }

  async *walk(directory: string, include?: (key: string, directory: boolean) => boolean, prefetch = false): AsyncGenerator<StorageFile, void, unknown> {
    try {
      const entries = await readdir(await this.#containedPath(directory), { withFileTypes: true });
      const pending: string[] = [];
      const gather = async () => {
        const files = await Promise.all(pending.splice(0).map(async (key) => {
          try {
            const { modifiedAt } = await this.stat(key);
            return { key, modifiedAt };
          } catch (error) {
            if (!hasErrorCode(error, 'ENOENT')) {throw error;}
          }
        }));
        return files.filter((file): file is StorageFile => file !== undefined);
      };
      for (const entry of entries) {
        const key = directory ? `${directory}/${entry.name}` : entry.name;
        if (include && !include(key, entry.isDirectory())) {continue;}
        if (entry.isDirectory()) {
          if (pending.length) {yield* await gather();}
          yield* this.walk(key, include, prefetch);
        } else if (entry.isFile()) {
          pending.push(key);
          if (!prefetch || pending.length === 8) {yield* await gather();}
        }
      }
      if (pending.length) {yield* await gather();}
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) {throw error;}
    }
  }

  statExternal(uri: string) {
    return stat(this.#externalPath(uri));
  }

  async create(key: string, contents: Uint8Array): Promise<boolean> {
    const published = await (await this[stageFile](key, contents)).publish();
    if (published) {await this[syncPublishedDirectories]([key]);}
    return published;
  }

  async replace(key: string, contents: Uint8Array): Promise<void> {
    await (await this.#stageFile(key, contents, true)).publish();
    await this[syncPublishedDirectories]([key]);
  }

  get #syncDirectories(): boolean {
    return this.#syncWrites && process.platform !== 'win32';
  }

  async [syncPublishedDirectories](keys: readonly string[]): Promise<void> {
    if (!this.#syncDirectories) {return;}
    const directories = new Set<string>();
    for (const key of keys) {
      let directory = dirname(await this.#containedPath(key));
      while (!directories.has(directory)) {
        directories.add(directory);
        if (directory === this.root || directory === dirname(directory)) {break;}
        directory = dirname(directory);
      }
    }
    for (const directory of [...directories].sort((a, b) => b.length - a.length)) {
      await syncDirectory(directory);
    }
  }

  async #makeDirectory(directory: string): Promise<void> {
    let firstCreated: string | undefined;
    try {
      firstCreated = await mkdir(directory, { recursive: true });
    } catch (error) {
      throw await normalizeNotDirectory(error, directory);
    }
    if (!firstCreated || !this.#syncDirectories) {return;}
    const parent = dirname(firstCreated);
    for (let path = directory; ; path = dirname(path)) {
      await syncDirectory(path);
      if (path === parent) {return;}
    }
  }

  [stageFile](key: string, contents: Uint8Array): Promise<StagedFile> {
    return this.#stageFile(key, contents);
  }

  async #stageFile(key: string, contents: Uint8Array, replace = false): Promise<StagedFile> {
    const { file, staged } = await this.#writeTemporary(key, contents, replace);
    try {
      try {
        if (this.#syncWrites) {await file.sync();}
      } finally {
        await file.close();
      }
      return staged;
    } catch (error) {
      await staged.discard();
      throw error;
    }
  }

  async [stageFiles](entries: readonly FileEntry[]): Promise<StagedFile[]> {
    const written = await Promise.allSettled(entries.map(([key, contents]) => this.#writeTemporary(key, contents)));
    const opened = written.flatMap((result) => result.status === 'fulfilled' ? [result.value] : []);
    const writeError = written.find((result) => result.status === 'rejected');
    const synced = writeError || !this.#syncWrites ? [] : await Promise.allSettled(opened.map(({ file }) => file.sync()));
    const closed = await Promise.allSettled(opened.map(({ file }) => file.close()));
    const failure = writeError ?? synced.find((result) => result.status === 'rejected')
      ?? closed.find((result) => result.status === 'rejected');
    if (failure) {
      await Promise.allSettled(opened.map(({ staged }) => staged.discard()));
      throw failure.reason;
    }
    return opened.map(({ staged }) => staged);
  }

  async #writeTemporary(key: string, contents: Uint8Array, replace = false): Promise<{ file: FileHandle; staged: StagedFile }> {
    const path = await this.#containedPath(key);
    const directory = dirname(path);
    const temporary = resolve(directory, `.delta-${randomUUID()}.tmp`);
    const file = await open(temporary, 'wx').catch(async (error: unknown) => {
      if (!hasErrorCode(error, 'ENOENT')) {throw error;}
      await this.#makeDirectory(directory);
      return open(temporary, 'wx');
    });
    const discard = () => unlink(temporary).catch(() => {});
    try {
      await file.writeFile(contents);
    } catch (error) {
      await file.close().catch(() => {});
      await discard();
      throw error;
    }
    return {
      file,
      staged: {
        key,
        async publish() {
          try {
            if (replace) {await rename(temporary, path);}
            else {await link(temporary, path);}
            return true;
          } catch (error) {
            if (hasErrorCode(error, 'EEXIST')) {return false;}
            throw error;
          } finally {
            await discard();
          }
        },
        discard,
      },
    };
  }

  async remove(key: string): Promise<void> {
    await unlink(await this.#containedPath(key));
  }
}
