import { mapInBatches } from './async-batches.js';
import { DeltaError, hasErrorCode, requireDefined } from './errors.js';
import { realpath } from 'node:fs/promises';
import { isAbsolute, join, relative, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { checkpointSidecarName } from './checkpoint.js';
import type { Checkpoint } from './checkpoint.js';
import { deletionVectorPath } from './deletion-vector.js';
import { FileStorage, syncPublishedDirectories } from './fs-storage.js';
import { commitTimestamp, decodeActions, DeltaVersionError, inCommitTimestampStart, listLog, loadSnapshot, readCommit, readCommitBatches } from './log.js';
import type { LogIndex, SnapshotState } from './log.js';
import { readParquetRecords } from './parquet.js';
import { columnMapping, physicalName } from './protocol.js';
import type { Action, AddFile } from './protocol.js';
import { isRecord } from './schema.js';
import { dayMillis, hourMillis, retentionMillis } from './retention.js';
import { dataLocation, readData, readStorage } from './storage.js';
import type { DeltaStorage, StorageEntry, StorageFile } from './storage.js';
import { throwIfAborted } from './progress.js';
import type { ProgressCallback } from './progress.js';

export interface VacuumOptions {
  readonly retentionHours?: number;
  readonly enforceRetention?: boolean;
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}

const deletionVectorFile = /^deletion_vector_[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.bin$/i;
const stagedTemporaryFile = /^\.delta-[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.tmp$/i;

function vacuumRetention(state: SnapshotState, options: VacuumOptions): { retention: number; minimum: number } {
  const minimum = retentionMillis(state.metadata.configuration['delta.deletedFileRetentionDuration'] ?? 'interval 7 days');
  const hours = options.retentionHours;
  if (hours !== undefined && (!Number.isSafeInteger(hours) || hours < 0)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Delta vacuum retention must be a non-negative integer number of hours');
  }
  const retention = hours === undefined ? minimum : hours * hourMillis;
  if (!Number.isSafeInteger(retention)) {throw new DeltaError('INVALID_ARGUMENT', 'Delta vacuum retention is outside its supported range');}
  if (options.enforceRetention !== false && retention < minimum) {
    throw new DeltaError('INVALID_ARGUMENT', 'Delta vacuum retention is shorter than the configured deleted-file retention');
  }
  return { retention, minimum };
}

function localKey(root: string, path: string): string | undefined {
  const key = relative(root, path);
  if (key && !isAbsolute(key) && key !== '..' && !key.startsWith(`..${sep}`)) {return key.split(sep).join('/');}
}

function protectedPaths(storage: DeltaStorage) {
  const keys = new Set<string>();
  const external = new Set<string>();
  const protect = (path: string) => {
    const location = dataLocation(path);
    (location.external ? external : keys).add(location.key);
  };
  return {
    keys, protect,
    protectFile(file: Pick<AddFile, 'path' | 'deletionVector'>) {
      protect(file.path);
      if (!file.deletionVector) {return;}
      const path = deletionVectorPath(file.deletionVector);
      if (path !== undefined) {protect(path);}
    },
    async resolveExternalAliases(): Promise<boolean> {
      if (!external.size) {return true;}
      // Only the filesystem backend can resolve an absolute path to a table-relative key.
      if (!(storage instanceof FileStorage)) {return false;}
      const root = await realpath(storage.root);
      for (const uri of external) {
        let path: string | undefined;
        if (isAbsolute(uri)) {path = uri;}
        else if (/^file:/i.test(uri)) {path = fileURLToPath(uri);}
        if (path === undefined) {continue;}
        const lexical = localKey(storage.root, path);
        if (lexical !== undefined) {keys.add(lexical);}
        try {
          const physical = localKey(root, await realpath(path));
          if (physical !== undefined) {keys.add(physical);}
        } catch (error) {
          if (!hasErrorCode(error, 'ENOENT')) {throw error;}
        }
      }
      external.clear();
      return true;
    },
  };
}

function retainedRemoval(timestamp: number | bigint | undefined, cutoff: number): boolean {
  return timestamp == null || !Number.isFinite(Number(timestamp)) || Number(timestamp) >= cutoff;
}

async function logTimestamp(
  storage: DeltaStorage, state: SnapshotState, version: bigint, actions: readonly Action[], listedAt?: number,
): Promise<number | undefined> {
  try {
    return await commitTimestamp(storage, version, actions, listedAt, state);
  } catch (error) {
    if (!(error instanceof DeltaVersionError)) {throw error;}
  }
}

function commitVersions(index: LogIndex, head: bigint): bigint[] {
  const versions: bigint[] = [];
  let previous: bigint | undefined;
  let sorted = true;
  for (const version of index.commits.keys()) {
    if (version > head) {continue;}
    if (previous !== undefined && version < previous) {sorted = false;}
    versions.push(version);
    previous = version;
  }
  if (!sorted) {versions.sort((a, b) => a < b ? -1 : 1);}
  return versions;
}

function firstContiguousCommit(versions: readonly bigint[], head: bigint): bigint {
  let low = 0;
  let high = versions.length;
  // With unique sorted versions, only the contiguous suffix has the expected distance from head.
  while (low < high) {
    const middle = low + Math.floor((high - low) / 2);
    if (versions[middle] === head - BigInt(versions.length - 1 - middle)) {high = middle;}
    else {low = middle + 1;}
  }
  return versions[low] ?? head + 1n;
}

async function recentCommitStart(
  storage: DeltaStorage, state: SnapshotState, index: LogIndex, versions: readonly bigint[], cutoff: number,
): Promise<number | undefined> {
  const ictStart = inCommitTimestampStart(state);
  const ictIndex = ictStart === undefined ? versions.length : versions.findIndex((version) => version >= ictStart.version);
  const legacyEnd = ictIndex === -1 ? versions.length : ictIndex;
  let previous = -Infinity;
  for await (const times of mapInBatches(versions, 16, async (version) => ({
      version,
      time: await logTimestamp(storage, state, version, [], index.modificationTimes.get(version)),
  }), legacyEnd)) {
    for (const { version, time } of times) {
      if (time === undefined) {return versions.indexOf(version);}
      previous = Math.max(time, previous + 1);
      if (!Number.isSafeInteger(previous) || previous >= cutoff) {return versions.indexOf(version);}
    }
  }
  if (legacyEnd === versions.length) {return;}
  if (previous + 1 >= cutoff) {return legacyEnd;}

  let low = legacyEnd;
  let high = versions.length;
  while (low < high) {
    const middle = low + ((high - low) >>> 1);
    const version = requireDefined(versions[middle]);
    const actions = await readCommit(storage, version);
    const time = await logTimestamp(storage, state, version, actions, index.modificationTimes.get(version));
    if (time === undefined) {return legacyEnd;}
    const effective = Math.max(time, previous + middle - legacyEnd + 1);
    if (!Number.isSafeInteger(effective)) {return legacyEnd;}
    if (effective >= cutoff) {high = middle;}
    else {low = middle + 1;}
  }
  return low < versions.length ? low : undefined;
}

async function protectRecentLogFiles(
  storage: DeltaStorage, state: SnapshotState, cutoff: number, references: ReturnType<typeof protectedPaths>,
): Promise<boolean> {
  const index = await listLog(storage);
  const versions = commitVersions(index, state.version);
  const recent = await recentCommitStart(storage, state, index, versions, cutoff);
  const first = firstContiguousCommit(versions, state.version);
  const firstIndex = versions.indexOf(first);
  const coversCutoff = first === 0n || firstIndex >= 0 && (recent === undefined || firstIndex < recent);
  if (recent === undefined) {return coversCutoff;}
  for await (const batch of readCommitBatches(storage, versions.slice(recent))) {
    for (const { actions } of batch) {
      for (const { cdc, remove } of actions) {
        if (cdc) {references.protect(cdc.path);}
        if (remove && retainedRemoval(remove.deletionTimestamp, cutoff)) {references.protectFile(remove);}
      }
    }
  }
  return coversCutoff;
}

export async function vacuumCandidates(
  storage: DeltaStorage, state: SnapshotState, options: VacuumOptions, existing?: readonly StorageFile[],
): Promise<StorageFile[]> {
  throwIfAborted(options.signal);
  if (!storage.walk) {throw new DeltaError('UNSUPPORTED_FEATURE', 'Delta storage does not support enumerating data files');}
  const { retention, minimum } = vacuumRetention(state, options);
  const cutoff = Date.now() - retention;
  const protectedFiles = protectedPaths(storage);
  for (const file of state.active.values()) {protectedFiles.protectFile(file);}
  for (const file of state.removed.values()) {
    if (retainedRemoval(file.deletionTimestamp, cutoff)) {protectedFiles.protectFile(file);}
  }
  if (!await protectedFiles.resolveExternalAliases()) {return [];}

  const mode = columnMapping(state.protocol, state.metadata);
  const partitionNames = new Set(state.schema.fields.filter(({ name }) => state.metadata.partitionColumns.includes(name))
    .map((field) => physicalName(field, mode)));
  const include = (key: string, directory: boolean): boolean => {
    if (!directory && protectedFiles.keys.has(key)) {return false;}
    const parts = key.split('/');
    if (parts[0] === '_delta_log' || /[\\\0]/.test(key) || parts.some((part) => !part || part === '.' || part === '..')) {return false;}
    const name = requireDefined(parts.at(-1));
    if (!directory && stagedTemporaryFile.test(name)) {return true;}
    if (!directory && /^deletion_vector_/i.test(name) && !deletionVectorFile.test(name)) {return false;}
    return !parts.some((part, index) => {
      if (part === '_change_data' && index === 0) {return false;}
      const separator = part.indexOf('=');
      return (part.startsWith('.') || part.startsWith('_')) && (separator < 1 || !partitionNames.has(part.slice(0, separator)));
    });
  };
  const candidates: StorageFile[] = [];
  const files = existing ?? storage.walk('', include, storage.constructor === FileStorage);
  let filesProcessed = 0;
  for await (const file of files) {
    throwIfAborted(options.signal);
    if (file.modifiedAt < cutoff && include(file.key, false)) {candidates.push(file);}
    filesProcessed++;
    options.onProgress?.({ operation: 'vacuum', phase: 'planning', filesProcessed });
  }

  throwIfAborted(options.signal);
  if (!candidates.length) {return candidates;}
  const coversCutoff = await protectRecentLogFiles(storage, state, cutoff, protectedFiles);
  if (!await protectedFiles.resolveExternalAliases() || !coversCutoff && retention > minimum) {return [];}
  return candidates.filter(({ key }) => !protectedFiles.keys.has(key) && (coversCutoff || !key.startsWith('_change_data/')));
}

async function removeVacuumBatches(
  storage: DeltaStorage, candidates: readonly StorageFile[], options: Pick<VacuumOptions, 'signal' | 'onProgress'>,
): Promise<string[]> {
  const removed: string[] = [];
  const stat = requireDefined(storage.stat).bind(storage);
  const removeBatch = requireDefined(storage.removeBatch).bind(storage);
  for (let start = 0; start < candidates.length; start += 32) {
    throwIfAborted(options.signal);
    const batch = candidates.slice(start, start + 32);
    const checks = await Promise.allSettled(batch.map(async ({ key, modifiedAt }) =>
      (await stat(key)).modifiedAt === modifiedAt ? key : undefined));
    const keys: string[] = [];
    for (const result of checks) {
      if (result.status === 'fulfilled') {
        if (result.value !== undefined) {keys.push(result.value);}
      } else if (!hasErrorCode(result.reason, 'ENOENT')) {
        throw result.reason;
      }
    }
    throwIfAborted(options.signal);
    if (keys.length) {await removeBatch(keys);}
    removed.push(...keys);
    options.onProgress?.({
      operation: 'vacuum', phase: 'removing', filesProcessed: start + batch.length, filesTotal: candidates.length,
    });
  }
  return removed.sort();
}

export async function removeVacuumCandidates(
  storage: DeltaStorage, candidates: readonly StorageFile[], options: Pick<VacuumOptions, 'signal' | 'onProgress'> = {},
): Promise<string[]> {
  if (!storage.remove || !storage.stat) {throw new DeltaError('UNSUPPORTED_FEATURE', 'Delta storage does not support safe file removal');}
  if (storage.removeBatch && !(storage instanceof FileStorage)) {return removeVacuumBatches(storage, candidates, options);}
  const removed: string[] = [];
  const root = storage instanceof FileStorage ? await realpath(storage.root) : undefined;
  const failures: unknown[] = [];
  try {
    let filesProcessed = 0;
    for (const { key, modifiedAt } of candidates) {
      throwIfAborted(options.signal);
      try {
        if (root !== undefined && localKey(root, await realpath(join(root, key))) !== key) {continue;}
        if ((await storage.stat(key)).modifiedAt !== modifiedAt) {continue;}
        await storage.remove(key);
        removed.push(key);
      } catch (error) {
        if (!hasErrorCode(error, 'ENOENT')) {throw error;}
      }
      filesProcessed++;
      options.onProgress?.({ operation: 'vacuum', phase: 'removing', filesProcessed, filesTotal: candidates.length });
    }
  } catch (error) {
    failures.push(error);
  }
  try {
    if (storage instanceof FileStorage && removed.length) {await storage[syncPublishedDirectories](removed);}
  } catch (error) {
    failures.push(error);
  }
  if (failures.length > 1) {throw new AggregateError(failures, 'Delta vacuum removal and directory sync failed');}
  if (failures.length) {throw failures[0];}
  return removed.sort();
}

async function validCheckpoint(storage: DeltaStorage, checkpoint: Checkpoint): Promise<boolean> {
  try {
    await loadSnapshot(storage, {
      latest: checkpoint.version, checkpoints: [checkpoint], compactions: [],
      commits: new Map<bigint, string>(), modificationTimes: new Map<bigint, number>(),
    });
    return true;
  } catch {
    return false;
  }
}

async function referencedSidecars(storage: DeltaStorage, checkpoints: readonly Checkpoint[]): Promise<Set<string> | undefined> {
  const names = new Set<string>();
  try {
    for (const checkpoint of checkpoints) {
      await collectCheckpointSidecars(storage, checkpoint, names);
    }
  } catch {
    // An unreadable retained checkpoint cannot prove that a sidecar is unreferenced.
    return undefined;
  }
  return names;
}

async function collectCheckpointSidecars(storage: DeltaStorage, checkpoint: Checkpoint, names: Set<string>): Promise<void> {
  for (const file of checkpoint.files) {
    const path = `_delta_log/${file}`;
    const actions: readonly unknown[] = file.endsWith('.json')
      ? decodeActions(await readStorage(storage, path), path) : await readParquetRecords(storage, path);
    for (const action of actions) {
      if (!isRecord(action) || !isRecord(action.sidecar) || typeof action.sidecar.path !== 'string') {continue;}
      names.add(checkpointSidecarName(action.sidecar.path));
    }
  }
}

function addRetiredLogFiles(entries: readonly StorageEntry[], anchor: bigint, candidates: string[]): void {
  for (const { name } of entries) {
    const published = /^(\d{20})\.(?:json|crc|checkpoint(?:\.(?:[0-9a-f-]{36}|\d{10}\.\d{10}))?\.(?:json|parquet))$/i.exec(name);
    const compacted = /^(\d{20})\.(\d{20})\.compacted\.json$/.exec(name);
    if (published && BigInt(requireDefined(published[1])) < anchor || compacted && BigInt(requireDefined(compacted[1])) <= anchor) {
      candidates.push(`_delta_log/${name}`);
    }
  }
}

async function staleLogTemporaryFiles(
  storage: DeltaStorage, entries: readonly StorageEntry[], cutoff: number,
): Promise<string[]> {
  const candidates: string[] = [];
  for (const { name, modifiedAt } of entries) {
    if (!stagedTemporaryFile.test(name)) {continue;}
    const key = `_delta_log/${name}`;
    try {
      const time = modifiedAt ?? (await storage.stat?.(key))?.modifiedAt;
      if (time !== undefined && time < cutoff) {candidates.push(key);}
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) {throw error;}
    }
  }
  return candidates;
}

async function addRetiredStagedCommits(storage: DeltaStorage, anchor: bigint, candidates: string[]): Promise<void> {
  for (const { name } of await storage.list('_delta_log/_staged_commits')) {
    const staged = /^(\d{20})\.[0-9a-f-]{36}\.json$/i.exec(name);
    if (staged && BigInt(requireDefined(staged[1])) <= anchor) {candidates.push(`_delta_log/_staged_commits/${name}`);}
  }
}

async function addOrphanSidecars(
  storage: DeltaStorage, entries: readonly StorageEntry[], keep: ReadonlySet<string>, oldest: number, candidates: string[],
): Promise<void> {
  for (const { name, modifiedAt } of entries) {
    if (keep.has(name) || !/^[^/\\]+\.parquet$/i.test(name) || name.includes('\0')) {continue;}
    const key = `_delta_log/_sidecars/${name}`;
    try {
      const time = modifiedAt ?? (await storage.stat?.(key))?.modifiedAt;
      if (time !== undefined && time < oldest) {candidates.push(key);}
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) {throw error;}
    }
  }
}

export async function metadataCleanupCandidates(storage: DeltaStorage, state: SnapshotState): Promise<string[]> {
  const now = Date.now();
  const retention = retentionMillis(state.metadata.configuration['delta.logRetentionDuration'] ?? 'interval 30 days');
  const cutoff = Math.floor((now - retention) / dayMillis) * dayMillis;
  const [index, entries] = await Promise.all([listLog(storage), storage.list('_delta_log')]);
  const candidates = await staleLogTemporaryFiles(storage, entries, cutoff);
  const versions = commitVersions(index, state.version);
  const recent = await recentCommitStart(storage, state, index, versions, cutoff);
  let cutoffVersion: bigint | undefined;
  if (recent === undefined) {cutoffVersion = versions.at(-1);}
  else if (recent > 0) {cutoffVersion = versions[recent - 1];}
  if (cutoffVersion === undefined) {return candidates.sort();}

  const firstContiguous = firstContiguousCommit(versions, state.version);
  const usable = index.checkpoints.filter(({ version }) => version <= cutoffVersion && version >= firstContiguous);
  let anchor: bigint | undefined;
  for (const checkpoint of usable) {
    if (await validCheckpoint(storage, checkpoint)) {
      anchor = checkpoint.version;
      break;
    }
  }
  if (anchor === undefined) {return [];}

  addRetiredLogFiles(entries, anchor, candidates);
  await addRetiredStagedCommits(storage, anchor, candidates);
  const sidecars = await storage.list('_delta_log/_sidecars');
  if (sidecars.length) {
    const keep = await referencedSidecars(storage, index.checkpoints.filter(({ version }) => version >= anchor));
    if (keep) {
      const newestOrphan = Math.floor(now / dayMillis) * dayMillis - dayMillis;
      await addOrphanSidecars(storage, sidecars, keep, newestOrphan, candidates);
    }
  }
  return candidates.sort();
}

export async function removeMetadataCleanupCandidates(storage: DeltaStorage, candidates: readonly string[]): Promise<string[]> {
  if (!storage.remove || !storage.stat) {throw new DeltaError('UNSUPPORTED_FEATURE', 'Delta storage does not support safe metadata cleanup');}
  const observed: Array<StorageFile & { readonly size: number }> = [];
  for (const key of candidates) {
    try {
      const info = await storage.stat(key);
      observed.push({ key, size: info.size, modifiedAt: info.modifiedAt ?? 0 });
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) {throw error;}
    }
  }
  const removed: string[] = [];
  for (const file of observed) {
    try {
      const current = await storage.stat(file.key);
      if (current.size !== file.size
        || file.modifiedAt !== 0 && current.modifiedAt !== undefined && current.modifiedAt !== file.modifiedAt) {continue;}
      await storage.remove(file.key);
      removed.push(file.key);
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) {throw error;}
    }
  }
  if (storage instanceof FileStorage && removed.length) {await storage[syncPublishedDirectories](removed);}
  return removed.sort();
}

export async function ensureDataExists(storage: DeltaStorage, path: string): Promise<void> {
  const { key, external } = dataLocation(path);
  const stat = external ? storage.statExternal : storage.stat;
  if (stat) {await stat.call(storage, key);}
  else {await readData(storage, path, { start: 0, end: 1 });}
}
