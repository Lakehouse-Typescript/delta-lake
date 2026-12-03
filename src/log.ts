import { checkpoints, lastCheckpointVersion, loadCheckpoint } from './checkpoint.js';
import type { Checkpoint } from './checkpoint.js';
import { retentionMillis } from './retention.js';
import { parseClusteringColumns } from './clustering.js';
import { DeltaError, DeltaVersionError, requireDefined } from './errors.js';
export { DeltaCommitConflictError, DeltaCommitOutcomeUnknownError, DeltaVersionError } from './errors.js';
import {
  actionKey, checkReader, columnMapping, inCommitTimestampsEnabled, json, readSchema,
  versionName, versionNumber, UnsupportedDeltaFeatureError,
} from './protocol.js';
import type { Action, AddFile, CommitInfo, DomainMetadata, Metadata, Protocol, RemoveFile, TransactionId } from './protocol.js';
import { action, decodeActions } from './log-actions.js';
export { decodeActions } from './log-actions.js';
import { maxLong, minLong, type DeltaSchema } from './schema.js';
import type { DeltaStorage } from './storage.js';

const encoder = new TextEncoder();

export interface SnapshotState {
  readonly version: bigint;
  readonly protocol: Protocol;
  readonly metadata: Metadata;
  readonly schema: DeltaSchema;
  readonly active: ReadonlyMap<string, AddFile>;
  readonly removed: ReadonlyMap<string, RemoveFile>;
  readonly domainMetadata: ReadonlyMap<string, DomainMetadata>;
  readonly transactions: ReadonlyMap<string, TransactionId>;
  readonly transactionCutoff?: bigint | undefined;
  readonly storageIdentity?: string;
  readonly recentCommits: ReadonlyMap<bigint, CommitInfo>;
}

export interface LogIndex {
  readonly commits: ReadonlyMap<bigint, string>;
  readonly modificationTimes: ReadonlyMap<bigint, number>;
  readonly checkpoints: readonly Checkpoint[];
  readonly latest: bigint | undefined;
}

export async function listLog(storage: DeltaStorage, firstVersion?: bigint): Promise<LogIndex> {
  const entries = firstVersion !== undefined && storage.listFrom
    ? await storage.listFrom('_delta_log', versionName(firstVersion))
    : await storage.list('_delta_log');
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
  return { commits, modificationTimes, checkpoints: candidates, latest };
}


export async function readCommit(storage: DeltaStorage, version: bigint): Promise<Action[]> {
  const filename = `_delta_log/${versionName(version)}.json`;
  return decodeActions(await storage.read(filename), filename);
}

export async function* readCommitBatches(
  storage: DeltaStorage, versions: readonly bigint[],
): AsyncGenerator<readonly { version: bigint; actions: Action[] }[], void, unknown> {
  const batchSize = 16;
  for (let start = 0; start < versions.length; start += batchSize) {
    const batch = versions.slice(start, start + batchSize);
    yield await Promise.all(batch.map(async (version) => ({ version, actions: await readCommit(storage, version) })));
  }
}

type ClockState = Pick<SnapshotState, 'protocol' | 'metadata'>;

function inCommitTimestampStart(state?: ClockState): { version: bigint; timestamp?: number } | undefined {
  if (!state || !inCommitTimestampsEnabled(state.protocol, state.metadata)) {return;}
  const config = state.metadata.configuration;
  const version = config['delta.inCommitTimestampEnablementVersion'];
  const timestamp = config['delta.inCommitTimestampEnablementTimestamp'];
  if (version === undefined && timestamp === undefined) {return { version: 0n };}
  if (version === undefined || !/^\d+$/.test(version) || timestamp === undefined || !/^\d+$/.test(timestamp)
    || !Number.isSafeInteger(Number(timestamp))) {
    throw new DeltaVersionError('Invalid Delta in-commit timestamp enablement metadata');
  }
  return { version: versionNumber(BigInt(version)), timestamp: Number(timestamp) };
}

export async function commitTimestamp(
  storage: DeltaStorage, version: bigint, actions: readonly Action[], listedAt?: number, state?: ClockState,
): Promise<number> {
  const info = actions.find((action) => action.commitInfo)?.commitInfo;
  const start = inCommitTimestampStart(state);
  const useInCommit = state ? start !== undefined && version >= start.version : info?.inCommitTimestamp != null;
  let timestamp: number | undefined;
  if (useInCommit) {
    timestamp = info?.inCommitTimestamp == null ? undefined : Number(info.inCommitTimestamp);
  } else if (listedAt !== undefined) {
    timestamp = listedAt;
  } else {
    const file = await storage.stat?.(
      `_delta_log/${versionName(version)}.json`,
    );
    timestamp = file?.modifiedAt ?? (info?.timestamp == null ? undefined : Number(info.timestamp));
  }
  const time = Number(timestamp);
  if (!Number.isSafeInteger(Math.trunc(time))) {
    throw new DeltaVersionError(`Commit timestamp for Delta version ${version} is unavailable`);
  }
  return Math.trunc(time);
}

interface CommitTimestampDetails {
  readonly timestamps: ReadonlyMap<bigint, number>;
  readonly discoveredStart?: { readonly version: bigint; readonly timestamp: number };
}

async function readCommitTimestampDetails(
  storage: DeltaStorage, index: LogIndex, state?: ClockState,
  knownCommits: ReadonlyMap<bigint, CommitInfo> = new Map(),
): Promise<CommitTimestampDetails> {
  const start = inCommitTimestampStart(state);
  const timestamps = new Map<bigint, number>();
  const versions = [...index.commits.keys()].sort((left, right) => left < right ? -1 : Number(left > right));
  let discoveredStart: CommitTimestampDetails['discoveredStart'];
  for (const version of versions) {
    let actions: Action[] | undefined;
    const cached = knownCommits.get(version);
    if (cached !== undefined) {actions = [{ commitInfo: cached }];}
    else if (state === undefined || start !== undefined && version >= start.version) {
      actions = await readCommit(storage, version);
    }
    const info = actions?.find((action) => action.commitInfo)?.commitInfo;
    if (state === undefined && discoveredStart === undefined && info?.inCommitTimestamp != null) {
      const timestamp = Number(info.inCommitTimestamp);
      if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
        throw new DeltaVersionError(`Invalid in-commit timestamp for Delta version ${version}`);
      }
      discoveredStart = { version, timestamp };
    }
    let time: number;
    try {
      time = await commitTimestamp(storage, version, actions ?? [], index.modificationTimes.get(version), state);
    } catch (error) {
      if (actions || !(error instanceof DeltaVersionError)) {throw error;}
      actions = await readCommit(storage, version);
      time = await commitTimestamp(storage, version, actions, index.modificationTimes.get(version), state);
    }
    timestamps.set(version, time);
  }
  return { timestamps, ...(discoveredStart === undefined ? {} : { discoveredStart }) };
}

export async function commitTimestamps(
  storage: DeltaStorage, index: LogIndex, state?: ClockState,
  knownCommits: ReadonlyMap<bigint, CommitInfo> = new Map(),
): Promise<ReadonlyMap<bigint, number>> {
  return (await readCommitTimestampDetails(storage, index, state, knownCommits)).timestamps;
}

export async function nextInCommitTimestamp(storage: DeltaStorage, base: SnapshotState): Promise<number> {
  const active = inCommitTimestampsEnabled(base.protocol, base.metadata);
  let previous: number;
  if (active) {
    const cached = base.recentCommits.get(base.version);
    const actions = cached ? [{ commitInfo: cached }] : await readCommit(storage, base.version);
    previous = await commitTimestamp(storage, base.version, actions, undefined, base);
  } else {
    const name = `${versionName(base.version)}.json`;
    const modifiedAt = (await storage.stat?.(`_delta_log/${name}`))?.modifiedAt
      ?? (await storage.list('_delta_log')).find((entry) => entry.name === name)?.modifiedAt;
    if (modifiedAt === undefined || !Number.isSafeInteger(Math.floor(modifiedAt))) {
      throw new DeltaVersionError('Enabling in-commit timestamps requires the preceding commit modification time');
    }
    previous = Math.floor(modifiedAt);
  }
  const timestamp = Math.max(Date.now(), previous + 1);
  if (!Number.isSafeInteger(timestamp) || timestamp < 0) {throw new DeltaVersionError('Delta commit timestamp is out of range');}
  return timestamp;
}

export async function versionAtTimestamp(
  storage: DeltaStorage, index: LogIndex, timestamp: Date | number | string, state?: ClockState,
): Promise<bigint> {
  let when: number;
  if (typeof timestamp === 'string') {when = Date.parse(timestamp);}
  else if (timestamp instanceof Date) {when = timestamp.getTime();}
  else {when = timestamp;}
  if (!Number.isSafeInteger(when)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta timestamp');}
  let selected: bigint | undefined;
  let start = inCommitTimestampStart(state);
  const details = await readCommitTimestampDetails(storage, index, state);
  const timestamps = details.timestamps;
  if (state === undefined && start === undefined) {
    start = details.discoveredStart;
  }
  let latestEligibleTimestamp = -Infinity;
  for (const version of [...index.commits.keys()].sort((left, right) => left < right ? -1 : Number(left > right))) {
    if (start?.timestamp !== undefined && (version >= start.version) !== (when >= start.timestamp)) {continue;}
    const commitTime = requireDefined(timestamps.get(version));
    latestEligibleTimestamp = Math.max(latestEligibleTimestamp, commitTime);
    if (commitTime <= when) {selected = version;}
  }
  if (selected === undefined || when > latestEligibleTimestamp && selected === index.latest) {
    throw new DeltaVersionError('Timestamp is outside the available Delta commit history');
  }
  if (latestEligibleTimestamp <= when && !index.commits.has(requireDefined(index.latest))) {
    throw new DeltaVersionError('The latest Delta commit timestamp is unavailable');
  }
  return selected;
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
  protocol: Protocol | undefined;
  metadata: Metadata | undefined;
  readonly active: Map<string, AddFile>;
  readonly removed: Map<string, RemoveFile>;
  readonly domainMetadata: Map<string, DomainMetadata>;
  readonly transactions: Map<string, TransactionId>;
  readonly recentCommits: Map<bigint, CommitInfo>;

  constructor(base?: SnapshotState) {
    this.protocol = base?.protocol;
    this.metadata = base?.metadata;
    this.active = new Map(base?.active);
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
        this.active.delete(key);
        this.removed.set(key, value.remove);
      }
      if (value.add) {
        const key = actionKey(value.add);
        this.removed.delete(key);
        this.active.set(key, value.add);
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
    if (this.protocol.writerFeatures?.some((feature) => feature === 'catalogManaged' || feature === 'catalogOwned')) {
      throw new UnsupportedDeltaFeatureError('A catalog is required to open this Delta table');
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
    const paths = new Set<string>();
    if (table.protocol.writerFeatures?.includes('clustering')) {
      parseClusteringColumns(this.domainMetadata.get('delta.clustering'), table.schema,
        columnMapping(table.protocol, table.metadata));
    }
    for (const file of this.active.values()) {
      if (paths.has(file.path)) {throw new DeltaError('INVALID_METADATA', `Multiple active Delta file actions for ${file.path}`);}
      paths.add(file.path);
      if (file.deletionVector && !table.protocol.readerFeatures?.includes('deletionVectors')) {
        throw new DeltaError('INVALID_METADATA', 'A Delta file has a deletion vector without the required reader feature');
      }
    }
    return {
      version, ...table,
      active: this.active, removed: this.removed, domainMetadata: this.domainMetadata,
      transactions: this.transactions, recentCommits: this.recentCommits,
      transactionCutoff: transactionRetentionCutoff(table.metadata),
    };
  }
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

export async function assertSnapshotIdentity(storage: DeltaStorage, state: SnapshotState): Promise<void> {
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
  const replay = new Replay(base);
  for await (const batch of readCommitBatches(storage, versions)) {
    for (const { version, actions } of batch) {replay.apply(actions, version);}
  }
  return withStorageIdentity(replay.snapshot(target), base.storageIdentity);
}

export async function loadLatestSnapshot(storage: DeltaStorage, base?: SnapshotState): Promise<SnapshotState> {
  const identity = await storage.directoryIdentity?.('_delta_log');
  if (storage.directoryIdentity && base?.storageIdentity !== identity) {base = undefined;}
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
    const replay = new Replay();
    if (checkpoint) {
      try {
        replay.apply(await loadCheckpoint(storage, checkpoint, decodeActions, action));
        if (!replay.protocol || !replay.metadata) {throw new DeltaError('INVALID_METADATA', 'Delta checkpoint is missing protocol or metadata');}
      } catch (error) {
        lastError = error;
        continue;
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
    for await (const batch of readCommitBatches(storage, versions)) {
      for (const { version, actions } of batch) {replay.apply(actions, version);}
    }
    return withStorageIdentity(replay.snapshot(target), identity ?? await storage.directoryIdentity?.('_delta_log'));
  }
  throw new DeltaVersionError(`Delta version ${target} cannot be reconstructed`, { cause: lastError });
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
  const replay = new Replay(base);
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
  return [filename, encoder.encode(`${actions.map(json).join('\n')}\n`)];
}

export async function publish(storage: DeltaStorage, version: bigint, actions: readonly Action[]): Promise<boolean> {
  if (!storage.create) {throw new DeltaError('INVALID_OPERATION', 'Delta storage is read-only');}
  return storage.create(...encodeCommit(version, actions));
}
