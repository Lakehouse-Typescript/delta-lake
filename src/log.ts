import { ActiveFiles } from './active-files.js';
import { mapInBatches } from './async-batches.js';
import { checkpoints, lastCheckpointVersion, loadCheckpoint } from './checkpoint.js';
import type { Checkpoint } from './checkpoint.js';
import { retentionMillis } from './retention.js';
import { parseClusteringColumns } from './clustering.js';
import { DeltaError, DeltaVersionError, hasErrorCode, requireDefined } from './errors.js';
export { DeltaCommitConflictError, DeltaCommitOutcomeUnknownError, DeltaVersionError } from './errors.js';
import {
  actionKey, checkReader, columnMapping, inCommitTimestampsEnabled, json, readSchema,
  versionName, versionNumber, UnsupportedDeltaFeatureError,
} from './protocol.js';
import type { Action, AddFile, CommitInfo, DomainMetadata, Metadata, Protocol, RemoveFile, TransactionId } from './protocol.js';
import { action, decodeActions, readCommit } from './log-actions.js';
import { logCompactions, type LogCompaction } from './log-compaction.js';
export { decodeActions, readCommit } from './log-actions.js';
import { commitTimestamp, commitTimestamps, inCommitTimestampStart, nextInCommitTimestamp, versionAtTimestamp } from './log-timestamps.js';
export { commitTimestamp, commitTimestamps, inCommitTimestampStart, nextInCommitTimestamp, versionAtTimestamp };
import { maxLong, minLong, type DeltaSchema } from './schema.js';
import { readStorage, type DeltaStorage, type StorageEntry } from './storage.js';
import { isCatalogStorage } from './catalog-storage.js';

const encoder = new TextEncoder();

export interface SnapshotState {
  readonly version: bigint;
  readonly protocol: Protocol;
  readonly metadata: Metadata;
  readonly schema: DeltaSchema;
  readonly active: ActiveFiles;
  readonly removed: ReadonlyMap<string, RemoveFile>;
  readonly domainMetadata: ReadonlyMap<string, DomainMetadata>;
  readonly transactions: ReadonlyMap<string, TransactionId>;
  readonly transactionCutoff?: bigint | undefined;
  readonly storageIdentity?: string;
  readonly catalogManaged?: true;
  readonly recentCommits: ReadonlyMap<bigint, CommitInfo>;
}

export interface LogIndex {
  readonly commits: ReadonlyMap<bigint, string>;
  readonly modificationTimes: ReadonlyMap<bigint, number>;
  readonly checkpoints: readonly Checkpoint[];
  readonly compactions: readonly LogCompaction[];
  readonly latest: bigint | undefined;
}

export interface SnapshotOptions {
  readonly version?: number | bigint;
  readonly timestamp?: Date | number | string;
}

export async function listLog(storage: DeltaStorage, firstVersion?: bigint, withModificationTimes = false): Promise<LogIndex> {
  let entries: readonly StorageEntry[];
  if (withModificationTimes && storage.listWithModificationTimes) {
    entries = await storage.listWithModificationTimes('_delta_log');
  } else if (firstVersion !== undefined && storage.listFrom) {
    entries = await storage.listFrom('_delta_log', versionName(firstVersion));
  } else {
    entries = await storage.list('_delta_log');
  }
  const commits = new Map<bigint, string>();
  const modificationTimes = new Map<bigint, number>();
  const candidates = checkpoints(entries).filter((entry) => entry.version <= maxLong);
  let latest = candidates[0]?.version;
  for (const { name, modifiedAt } of entries) {
    const match = /^(\d{20})\.json$/.exec(name);
    if (!match) {continue;}
    const version = BigInt(requireDefined(match[1]));
    if (version > maxLong) {continue;}
    commits.set(version, name);
    if (modifiedAt !== undefined) {modificationTimes.set(version, modifiedAt);}
    if (latest === undefined || version > latest) {latest = version;}
  }
  if (isCatalogStorage(storage) && (firstVersion === undefined || firstVersion <= storage.latestVersion) && latest !== storage.latestVersion) {
    throw new DeltaVersionError(`Latest ratified Delta version ${storage.latestVersion} is unavailable`);
  }
  return { commits, modificationTimes, checkpoints: candidates, compactions: logCompactions(entries), latest };
}


export async function* readCommitBatches(
  storage: DeltaStorage, versions: readonly bigint[],
): AsyncGenerator<readonly { version: bigint; actions: Action[] }[], void, unknown> {
  yield* mapInBatches(versions, 16, async (version) => ({ version, actions: await readCommit(storage, version) }));
}

export function transactionRetentionCutoff(metadata: Metadata): bigint | undefined {
  const value = metadata.configuration['delta.setTransactionRetentionDuration'];
  return value === undefined ? undefined : BigInt(Date.now()) - BigInt(retentionMillis(value));
}

export function transactionExpired({ lastUpdated }: TransactionId, cutoff: bigint | undefined): boolean {
  if (cutoff === undefined) {return false;}
  return (typeof lastUpdated === 'bigint' || typeof lastUpdated === 'number' && Number.isSafeInteger(lastUpdated))
    && BigInt(lastUpdated) <= cutoff;
}

class Replay {
  readonly catalogManaged: boolean;
  protocol: Protocol | undefined;
  metadata: Metadata | undefined;
  active: ActiveFiles;
  readonly removed: Map<string, RemoveFile>;
  readonly domainMetadata: Map<string, DomainMetadata>;
  readonly transactions: Map<string, TransactionId>;
  readonly recentCommits: Map<bigint, CommitInfo>;

  constructor(base?: SnapshotState | Replay, catalogManaged = base?.catalogManaged === true) {
    this.catalogManaged = catalogManaged;
    this.protocol = base?.protocol;
    this.metadata = base?.metadata;
    this.active = base?.active ?? new ActiveFiles();
    this.removed = new Map(base?.removed);
    this.domainMetadata = new Map(base?.domainMetadata);
    this.transactions = new Map(base?.transactions);
    this.recentCommits = new Map(base?.recentCommits);
  }

  apply(actions: readonly Action[], version?: bigint): void {
    if (version !== undefined) {
      this.recentCommits.set(version, actions.find(({ commitInfo }) => commitInfo)?.commitInfo ?? {});
      if (this.recentCommits.size > 128) {this.recentCommits.delete(requireDefined(this.recentCommits.keys().next().value));}
    }
    for (const value of actions) {
      if (value.protocol) {this.protocol = value.protocol;}
      if (value.metaData) {this.metadata = value.metaData;}
      if (value.domainMetadata) {
        if (value.domainMetadata.removed) {this.domainMetadata.delete(value.domainMetadata.domain);}
        else {this.domainMetadata.set(value.domainMetadata.domain, { ...value.domainMetadata, removed: false });}
      }
      if (value.txn) {
        if (typeof value.txn.appId !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta transaction identifier');}
        const rawVersion = value.txn.version;
        if (typeof rawVersion !== 'bigint' && (typeof rawVersion !== 'number' || !Number.isSafeInteger(rawVersion))) {
          throw new DeltaError('INVALID_METADATA', 'Invalid Delta transaction version');
        }
        const version = BigInt(rawVersion);
        if (version < minLong || version > maxLong) {throw new DeltaError('INVALID_METADATA', 'Invalid Delta transaction version');}
        this.transactions.set(value.txn.appId, { ...value.txn, version });
      }
      if (value.remove) {
        const key = actionKey(value.remove);
        this.active = this.active.delete(key);
        this.removed.set(key, value.remove);
      }
      if (value.add) {
        const key = actionKey(value.add);
        this.removed.delete(key);
        this.active = this.active.set(key, value.add);
      }
    }
  }

  tableState(version: bigint): Pick<SnapshotState, 'protocol' | 'metadata' | 'schema'> {
    if (!this.protocol || !this.metadata) {throw new DeltaError('INVALID_METADATA', `Delta version ${version} has no protocol or metadata action`);}
    checkReader(this.protocol);
    if (this.protocol.writerFeatures?.includes('rowTracking') && !this.protocol.writerFeatures.includes('domainMetadata')) {
      throw new DeltaError('UNSUPPORTED_FEATURE', 'Invalid Delta protocol: rowTracking requires the domainMetadata writer feature');
    }
    if (this.domainMetadata.size && (this.protocol.minWriterVersion !== 7
      || !this.protocol.writerFeatures?.includes('domainMetadata'))) {
      throw new DeltaError('UNSUPPORTED_FEATURE', 'Invalid Delta protocol: domain metadata requires the domainMetadata writer feature');
    }
    if (this.protocol.writerFeatures?.includes('catalogOwned')
      || this.protocol.writerFeatures?.includes('catalogManaged') && !this.catalogManaged) {
      throw new UnsupportedDeltaFeatureError('A catalog is required to open this Delta table');
    }
    if (this.protocol.writerFeatures?.includes('catalogManaged') && !inCommitTimestampsEnabled(this.protocol, this.metadata)) {
      throw new DeltaError('INVALID_METADATA', 'Catalog-managed Delta tables require in-commit timestamps');
    }
    const schema = readSchema(this.protocol, this.metadata);
    const clusteringEnabled = this.protocol.writerFeatures?.includes('clustering') === true;
    const clusteringDomain = this.domainMetadata.get('delta.clustering');
    if (clusteringEnabled) {
      if (this.protocol.minWriterVersion !== 7 || !this.protocol.writerFeatures?.includes('domainMetadata')) {
        throw new DeltaError('UNSUPPORTED_FEATURE', 'Invalid Delta protocol: clustering requires clustering and domainMetadata writer features');
      }
      if (this.metadata.partitionColumns.length) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta table: clustering cannot be combined with partition columns');}
      parseClusteringColumns(clusteringDomain, schema, columnMapping(this.protocol, this.metadata));
    } else if (clusteringDomain) {
      throw new DeltaError('UNSUPPORTED_FEATURE', 'Invalid Delta table: clustering metadata requires the clustering writer feature');
    }
    return { protocol: this.protocol, metadata: this.metadata, schema };
  }

  snapshot(version: bigint): SnapshotState {
    const table = this.tableState(version);
    if (table.protocol.writerFeatures?.includes('clustering')) {
      parseClusteringColumns(this.domainMetadata.get('delta.clustering'), table.schema,
        columnMapping(table.protocol, table.metadata));
    }
    this.active.validate(table.protocol.readerFeatures?.includes('deletionVectors') ?? false);
    return {
      version, ...table,
      active: this.active, removed: this.removed, domainMetadata: this.domainMetadata,
      transactions: this.transactions, recentCommits: this.recentCommits,
      transactionCutoff: transactionRetentionCutoff(table.metadata),
      ...(this.catalogManaged ? { catalogManaged: true } : {}),
    };
  }
}

async function replayVersions(
  storage: DeltaStorage, index: LogIndex, versions: readonly bigint[], initial: Replay,
): Promise<Replay> {
  if (!versions.length) {return initial;}
  const last = requireDefined(versions.at(-1));
  const compacted = new Map<bigint, LogCompaction[]>();
  for (const entry of index.compactions ?? []) {
    if (entry.last > last) {continue;}
    const candidates = compacted.get(entry.first) ?? [];
    candidates.push(entry);
    compacted.set(entry.first, candidates);
  }
  let replay = initial;
  let offset = 0;
  while (offset < versions.length) {
    const version = requireDefined(versions[offset]);
    let used = false;
    for (const candidate of compacted.get(version) ?? []) {
      try {
        const filename = `_delta_log/${candidate.name}`;
        const actions = decodeActions(await readStorage(storage, filename), filename);
        if (!actions.length || actions.some(action => action.commitInfo || action.cdc || action.sidecar || action.checkpointMetadata)) {
          continue;
        }
        const next = new Replay(replay);
        next.apply(actions);
        // Validate the candidate before it can replace the original commits.
        next.snapshot(candidate.last);
        replay = next;
        offset += Number(candidate.last - candidate.first + 1n);
        used = true;
        break;
      } catch {
        // Compactions are optional. The original commits remain available for replay.
      }
    }
    if (used) {continue;}
    const start = offset++;
    while (offset < versions.length && !compacted.has(requireDefined(versions[offset]))) {offset++;}
    for await (const batch of readCommitBatches(storage, versions.slice(start, offset))) {
      for (const { version: commitVersion, actions } of batch) {replay.apply(actions, commitVersion);}
    }
  }
  return replay;
}

export function snapshotAfterCommit(version: bigint, actions: readonly Action[], base?: SnapshotState): SnapshotState {
  const replay = new Replay(base);
  replay.apply(actions.map(action), version);
  return withStorageIdentity(replay.snapshot(version), base?.storageIdentity);
}

function withStorageIdentity(state: SnapshotState, storageIdentity: string | undefined): SnapshotState {
  return storageIdentity === undefined ? state : { ...state, storageIdentity };
}

export async function captureSnapshotIdentity(storage: DeltaStorage, state: SnapshotState): Promise<SnapshotState> {
  try {
    return withStorageIdentity(state, await storage.directoryIdentity?.('_delta_log'));
  } catch {
    // The newly created table is already committed. Refresh can recover the witness.
    return state;
  }
}

async function initialTableId(storage: DeltaStorage): Promise<string | undefined> {
  try {
    const actions = await readCommit(storage, 0n);
    return actions.findLast(({ metaData }) => metaData)?.metaData?.id;
  } catch (error) {
    if (!hasErrorCode(error, 'ENOENT')) {throw error;}
    return undefined;
  }
}

export async function assertSnapshotIdentity(storage: DeltaStorage, state: SnapshotState): Promise<void> {
  if (storage.verifyLogIdentity) {
    const id = await initialTableId(storage) ?? (await loadLatestSnapshot(storage)).metadata.id;
    if (id !== state.metadata.id) {throw new DeltaVersionError('Delta table storage identity changed');}
  }
  if (storage.directoryIdentity && state.storageIdentity !== undefined
    && await storage.directoryIdentity('_delta_log') !== state.storageIdentity) {
    throw new DeltaVersionError('Delta table storage identity changed');
  }
}

function indexedVersions(index: LogIndex, first: bigint, last: bigint): bigint[] {
  const versions: bigint[] = [];
  for (let current = first; current <= last; current++) {
    if (!index.commits.has(current)) {throw new DeltaVersionError(`Missing Delta log commit ${current}`);}
    versions.push(current);
  }
  return versions;
}

async function extendSnapshot(storage: DeltaStorage, index: LogIndex, base: SnapshotState): Promise<SnapshotState | undefined> {
  const target = index.latest;
  if (target === undefined || target < base.version) {return;}
  if (target === base.version) {return { ...base, transactionCutoff: transactionRetentionCutoff(base.metadata) };}
  if (target - base.version > BigInt(index.commits.size)) {return;}

  let versions: bigint[];
  try {
    versions = indexedVersions(index, base.version + 1n, target);
  } catch (error) {
    if (!(error instanceof DeltaVersionError)) {throw error;}
    return;
  }
  const replay = await replayVersions(storage, index, versions, new Replay(base));
  return withStorageIdentity(replay.snapshot(target), base.storageIdentity);
}

export async function loadLatestSnapshot(storage: DeltaStorage, base?: SnapshotState): Promise<SnapshotState> {
  const identity = await storage.directoryIdentity?.('_delta_log');
  if (storage.directoryIdentity && base?.storageIdentity !== identity) {base = undefined;}
  if (base && storage.verifyLogIdentity && await initialTableId(storage) !== base.metadata.id) {base = undefined;}
  if (storage.listFrom) {
    const first = base?.version ?? await lastCheckpointVersion(storage);
    if (first !== undefined) {
      const index = await listLog(storage, first);
      if (base) {
        const extended = await extendSnapshot(storage, index, base);
        if (extended) {return extended;}
      }
      try {
        return await loadSnapshot(storage, index, undefined, identity);
      } catch (error) {
        if (!(error instanceof DeltaVersionError)) {throw error;}
        // A stale or unusable hint cannot hide an earlier usable checkpoint.
      }
    }
  }

  const index = await listLog(storage);
  return (base && await extendSnapshot(storage, index, base)) ?? loadSnapshot(storage, index, undefined, identity);
}

export async function loadSnapshot(
  storage: DeltaStorage, index: LogIndex, version?: bigint, identity?: string,
): Promise<SnapshotState> {
  const target = version ?? index.latest;
  if (target === undefined) {throw new DeltaVersionError('No Delta table was found');}
  if (index.latest === undefined || target > index.latest) {throw new DeltaVersionError(`Delta version ${target} is unavailable`);}

  const candidates = [...index.checkpoints.filter((entry) => entry.version <= target), undefined];
  let lastError: unknown;
  for (const checkpoint of candidates) {
    const first = (checkpoint?.version ?? -1n) + 1n;
    if (target - first + 1n > BigInt(index.commits.size)) {continue;}
    let replay = new Replay(undefined, isCatalogStorage(storage));
    if (checkpoint) {
      let recovered: SnapshotState | undefined;
      try {
        replay.apply(await loadCheckpoint(storage, checkpoint, decodeActions, action));
        recovered = replay.snapshot(checkpoint.version);
      } catch (error) {
        if (!(error instanceof UnsupportedDeltaFeatureError) || !replay.protocol) {
          lastError = error;
          continue;
        }
        // A later commit can drop the feature. Check the requested snapshot after replay.
        if (checkpoint.version === target) {throw error;}
      }
      if (recovered?.version === target) {
        return withStorageIdentity(recovered, identity ?? await storage.directoryIdentity?.('_delta_log'));
      }
    }
    let versions: bigint[];
    try {
      versions = indexedVersions(index, first, target);
    } catch (error) {
      if (!(error instanceof DeltaVersionError)) {throw error;}
      lastError = error;
      continue;
    }
    replay = await replayVersions(storage, index, versions, replay);
    return withStorageIdentity(replay.snapshot(target), identity ?? await storage.directoryIdentity?.('_delta_log'));
  }
  throw new DeltaVersionError(`Delta version ${target} cannot be reconstructed`, { cause: lastError });
}

export async function loadSnapshotAtTimestamp(
  storage: DeltaStorage, timestamp: Date | number | string,
): Promise<SnapshotState> {
  const index = await listLog(storage);
  const latest = await loadSnapshot(storage, index).catch((error: unknown) => {
    if (!(error instanceof UnsupportedDeltaFeatureError)) {throw error;}
    return undefined;
  });
  const target = await versionAtTimestamp(storage, index, timestamp, latest);
  return target === latest?.version ? requireDefined(latest) : loadSnapshot(storage, index, target);
}

export async function loadSnapshotAtVersion(storage: DeltaStorage, version: number | bigint): Promise<SnapshotState> {
  const index = await listLog(storage);
  return loadSnapshot(storage, index, versionNumber(version));
}

export async function loadOpenSnapshot(
  storage: DeltaStorage,
  options: SnapshotOptions = {},
): Promise<SnapshotState> {
  const { version, timestamp } = options;
  if (version !== undefined && timestamp !== undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Specify either a version or a timestamp');}
  if (timestamp !== undefined) {return loadSnapshotAtTimestamp(storage, timestamp);}
  if (version !== undefined) {return loadSnapshotAtVersion(storage, version);}
  return loadLatestSnapshot(storage);
}

export async function* replayChangeCommits(
  storage: DeltaStorage, index: LogIndex, first: bigint, last: bigint,
) {
  if (!index.commits.has(first)) {throw new DeltaVersionError(`Change data for Delta version ${first} is unavailable`);}
  let base: SnapshotState | undefined;
  if (first > 0n) {
    try {
      base = await loadSnapshot(storage, index, first - 1n);
    } catch (error) {
      if (!(error instanceof DeltaVersionError) || !index.checkpoints.some((checkpoint) => checkpoint.version === first)) {throw error;}
      // An exact checkpoint can serve the first commit when its changes don't need preimages.
      base = await loadSnapshot(storage, index, first);
    }
  }
  const replay = new Replay(base, isCatalogStorage(storage));
  let table: Pick<SnapshotState, 'protocol' | 'metadata' | 'schema'> | undefined = base;
  for (let version = first; version <= last; version++) {
    if (!index.commits.has(version)) {throw new DeltaVersionError(`Change data for Delta version ${version} is unavailable`);}
    const actions = await readCommit(storage, version);
    const originals = new Map<string, AddFile>();
    if (base?.version !== version) {
      for (const { remove } of actions) {
        if (!remove?.dataChange) {continue;}
        const key = actionKey(remove);
        const original = replay.active.get(key);
        if (original) {originals.set(key, original);}
      }
      replay.apply(actions, version);
    }
    if (!table || table.protocol !== replay.protocol || table.metadata !== replay.metadata) {
      table = replay.tableState(version);
    }
    yield { version, actions, table, originals };
  }
}

export function encodeCommit(version: bigint, actions: readonly Action[]): readonly [string, Uint8Array] {
  const filename = `_delta_log/${versionName(version)}.json`;
  const logActions = actions.map((value) => {
    if (!value.add || !('partitionValues_parsed' in value.add)) {return value;}
    const { partitionValues_parsed: _partitionValuesParsed, ...add } = value.add;
    return { ...value, add };
  });
  return [filename, encoder.encode(`${logActions.map(json).join('\n')}\n`)];
}

export async function publish(storage: DeltaStorage, version: bigint, actions: readonly Action[]): Promise<boolean> {
  if (!storage.create) {throw new DeltaError('INVALID_OPERATION', 'Delta storage is read-only');}
  return storage.create(...encodeCommit(version, actions));
}
