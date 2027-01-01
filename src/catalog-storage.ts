import { missingObjectError } from './cloud-storage-utils.js';
import { DeltaCommitConflictError, DeltaError, requireDefined } from './errors.js';
import { parseJson, versionName } from './protocol.js';
import { isRecord, maxLong } from './schema.js';
import type { CatalogCommit, CatalogMaintenance, CatalogTable, DeltaCatalog } from './catalog-types.js';
import type { ByteRange, DeltaStorage, StorageEntry } from './storage.js';

export const catalogManagedStorage: unique symbol = Symbol('Delta catalog-managed storage');
const commitPath = /^_delta_log\/(\d{20})\.json$/;
const stagedPath = /^_delta_log\/_staged_commits\/(\d{20})\.[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.json$/i;
const decoder = new TextDecoder('utf-8', { fatal: true });

export function isCatalogStorage(storage: DeltaStorage): storage is CatalogStorage {
  return catalogManagedStorage in storage;
}

function logVersion(key: string): bigint | undefined {
  const match = commitPath.exec(key);
  return match?.[1] === undefined ? undefined : BigInt(match[1]);
}

function visibleEntry(entry: StorageEntry, latest: bigint): boolean {
  const prefix = /^(\d{20})\./.exec(entry.name)?.[1];
  if (prefix !== undefined && BigInt(prefix) > latest) {return false;}
  const end = /^\d{20}\.(\d{20})\.compacted\.json$/.exec(entry.name)?.[1];
  return end === undefined || BigInt(end) <= latest;
}

function isArray(value: unknown): boolean {
  return Array.isArray(value);
}

function validateTable(table: CatalogTable): Map<bigint, CatalogCommit> {
  if (!table || typeof table.id !== 'string' || !table.id || typeof table.latestVersion !== 'bigint'
    || table.latestVersion < 0n || table.latestVersion > maxLong || !table.storage || !isArray(table.commits)) {
    throw new DeltaError('INVALID_METADATA', 'Invalid Delta catalog table response');
  }
  const commits = new Map<bigint, CatalogCommit>();
  for (const commit of table.commits) {
    if (!commit || typeof commit.version !== 'bigint' || commit.version < 0n || commit.version > table.latestVersion
      || commits.has(commit.version)) {throw new DeltaError('INVALID_METADATA', 'Invalid ratified Delta catalog version');}
    if (commit.contents instanceof Uint8Array && commit.path === undefined) {
      commits.set(commit.version, { version: commit.version, contents: new Uint8Array(commit.contents) });
    } else if (typeof commit.path === 'string' && commit.contents === undefined
      && stagedPath.exec(commit.path)?.[1]?.toLowerCase() === versionName(commit.version)) {
      commits.set(commit.version, { version: commit.version, path: commit.path });
    } else {throw new DeltaError('INVALID_METADATA', 'Invalid ratified Delta catalog commit');}
  }
  return commits;
}

function proposalId(contents: Uint8Array): string {
  const first = decoder.decode(contents).split('\n', 1)[0];
  const value: unknown = first === undefined ? undefined : parseJson(first);
  const info = isRecord(value) ? value.commitInfo : undefined;
  if (!isRecord(info) || typeof info.txnId !== 'string' || !info.txnId
    || typeof info.inCommitTimestamp !== 'number' || !Number.isSafeInteger(info.inCommitTimestamp)) {
    throw new DeltaError('INVALID_METADATA', 'Catalog commits require a transaction ID and in-commit timestamp');
  }
  return info.txnId;
}

export class CatalogStorage implements DeltaStorage {
  readonly [catalogManagedStorage] = true;
  readonly #catalog: DeltaCatalog;
  readonly #name: string;
  readonly #id: string;
  #table: CatalogTable;
  #commits: Map<bigint, CatalogCommit>;
  #pending: Promise<void> | undefined;

  readonly verifyLogIdentity: boolean;
  readonly directoryIdentity?: NonNullable<DeltaStorage['directoryIdentity']>;
  readonly create?: NonNullable<DeltaStorage['create']>;
  readonly replace?: NonNullable<DeltaStorage['replace']>;
  readonly remove?: NonNullable<DeltaStorage['remove']>;
  readonly removeBatch?: NonNullable<DeltaStorage['removeBatch']>;
  readonly stat?: NonNullable<DeltaStorage['stat']>;
  readonly walk?: NonNullable<DeltaStorage['walk']>;
  readonly readExternal?: NonNullable<DeltaStorage['readExternal']>;
  readonly statExternal?: NonNullable<DeltaStorage['statExternal']>;

  get latestVersion(): bigint {return this.#table.latestVersion;}

  private constructor(catalog: DeltaCatalog, name: string, table: CatalogTable) {
    this.#catalog = catalog;
    this.#name = name;
    this.#commits = validateTable(table);
    this.#id = table.id;
    this.#table = { ...table };
    const storage = table.storage;
    this.verifyLogIdentity = storage.verifyLogIdentity ?? false;
    if (storage.directoryIdentity) {this.directoryIdentity = (dir) => requireDefined(this.#table.storage.directoryIdentity).call(this.#table.storage, dir);}
    if (storage.create) {this.create = (key, contents) => this.#create(key, contents);}
    if (storage.replace) {this.replace = (key, contents) => {
      if (logVersion(key) !== undefined) {throw new DeltaError('INVALID_OPERATION', 'Catalog commits cannot be replaced');}
      return requireDefined(this.#table.storage.replace).call(this.#table.storage, key, contents);
    };}
    if (storage.remove) {this.remove = (key) => requireDefined(this.#table.storage.remove).call(this.#table.storage, key);}
    if (storage.removeBatch) {this.removeBatch = (keys) => requireDefined(this.#table.storage.removeBatch).call(this.#table.storage, keys);}
    if (storage.stat) {this.stat = (key) => this.#stat(key);}
    if (storage.walk) {this.walk = (...args) => requireDefined(this.#table.storage.walk).apply(this.#table.storage, args);}
    if (storage.readExternal) {this.readExternal = (...args) => requireDefined(this.#table.storage.readExternal).apply(this.#table.storage, args);}
    if (storage.statExternal) {this.statExternal = (...args) => requireDefined(this.#table.storage.statExternal).apply(this.#table.storage, args);}
  }

  static async open(catalog: DeltaCatalog, name: string, signal?: AbortSignal): Promise<CatalogStorage> {
    if (typeof name !== 'string' || !name.trim()) {throw new DeltaError('INVALID_ARGUMENT', 'A Delta catalog table name is required');}
    signal?.throwIfAborted();
    return new CatalogStorage(catalog, name, await catalog.resolveTable(name, signal));
  }

  async #refresh(): Promise<void> {
    this.#pending ??= (async () => {
      const minimum = this.#table.latestVersion;
      const table = await this.#catalog.resolveTable(this.#name);
      const commits = validateTable(table);
      if (table.id !== this.#id) {throw new DeltaError('COMMIT_CONFLICT', 'Delta catalog table identity changed');}
      if (table.latestVersion < minimum) {throw new DeltaError('INVALID_METADATA', 'Delta catalog version moved backwards');}
      if (table.latestVersion < this.#table.latestVersion) {return;}
      this.#table = { ...table };
      this.#commits = commits;
    })().finally(() => {this.#pending = undefined;});
    return this.#pending;
  }

  async list(directory: string): Promise<readonly StorageEntry[]> {
    return this.listFrom(directory, '');
  }

  async listFrom(directory: string, first: string): Promise<readonly StorageEntry[]> {
    if (directory === '_delta_log') {await this.#refresh();}
    // Match the physical listing with the catalog view captured before it started.
    const { storage, latestVersion } = this.#table;
    const commits = this.#commits;
    const entries = storage.listFrom ? await storage.listFrom(directory, first)
      : (await storage.list(directory)).filter(({ name }) => name >= first);
    if (directory !== '_delta_log') {return entries;}
    const visible = new Map(entries.filter((entry) => visibleEntry(entry, latestVersion)).map((entry) => [entry.name, entry]));
    for (const version of commits.keys()) {
      if (version > latestVersion) {continue;}
      const name = `${versionName(version)}.json`;
      if (name >= first) {visible.set(name, { name });}
    }
    return [...visible.values()];
  }

  async #commitBytes(version: bigint, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array | undefined> {
    signal?.throwIfAborted();
    if (version > this.#table.latestVersion) {await this.#refresh();}
    if (version > this.#table.latestVersion) {throw missingObjectError(undefined, `_delta_log/${versionName(version)}.json`);}
    const commit = this.#commits.get(version);
    if (!commit) {return;}
    if (commit.contents !== undefined) {return range ? commit.contents.slice(range.start, range.end) : new Uint8Array(commit.contents);}
    return this.#table.storage.read(commit.path, range, signal);
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    const version = logVersion(key);
    if (version !== undefined) {
      const bytes = await this.#commitBytes(version, range, signal);
      if (bytes !== undefined) {return bytes;}
    }
    return this.#table.storage.read(key, range, signal);
  }

  async #stat(key: string) {
    const version = logVersion(key);
    if (version !== undefined) {
      const bytes = await this.#commitBytes(version);
      if (bytes !== undefined) {return { size: bytes.byteLength };}
    }
    return requireDefined(this.#table.storage.stat).call(this.#table.storage, key);
  }

  async #create(key: string, contents: Uint8Array): Promise<boolean> {
    const version = logVersion(key);
    if (version === undefined) {return requireDefined(this.#table.storage.create).call(this.#table.storage, key, contents);}
    const transactionId = proposalId(contents);
    const saved = new Uint8Array(contents);
    const result = await this.#catalog.commit(this.#id, { version, transactionId, contents: new Uint8Array(saved) });
    if (result === 'conflict') {throw new DeltaCommitConflictError(version);}
    if (result !== 'committed') {throw new DeltaError('INVALID_METADATA', 'Invalid Delta catalog commit response');}
    if (version > this.#table.latestVersion) {this.#table = { ...this.#table, latestVersion: version };}
    this.#commits.set(version, { version, contents: saved });
    return true;
  }

  async authorize(operation: CatalogMaintenance, version: bigint): Promise<void> {
    if (await this.#catalog.authorizeMaintenance?.(this.#id, operation, version) !== true) {
      throw new DeltaError('INVALID_OPERATION', `The Delta catalog has not authorized ${operation}`);
    }
  }

  async requirePublished(version: bigint): Promise<void> {
    const key = `_delta_log/${versionName(version)}.json`;
    let published: Uint8Array;
    try {published = await this.#table.storage.read(key);}
    catch (cause) {throw new DeltaError('INVALID_OPERATION', 'A catalog commit must be published before checkpointing', { cause });}
    const ratified = await this.#commitBytes(version);
    if (ratified && (ratified.length !== published.length || ratified.some((byte, index) => byte !== published[index]))) {
      throw new DeltaError('INVALID_METADATA', 'The published Delta commit differs from the ratified commit');
    }
  }
}

export async function catalogMaintenance(storage: DeltaStorage, operation: CatalogMaintenance, version: bigint): Promise<void> {
  if (isCatalogStorage(storage)) {await storage.authorize(operation, version);}
}

export async function catalogCheckpoint(storage: DeltaStorage, version: bigint): Promise<void> {
  if (isCatalogStorage(storage)) {await storage.requirePublished(version);}
}
