import { mapInBatches } from './async-batches.js';
import { DeltaError, DeltaVersionError, requireDefined } from './errors.js';
import { readCommit } from './log-actions.js';
import { inCommitTimestampsEnabled, versionName, versionNumber } from './protocol.js';
import type { Action, CommitInfo } from './protocol.js';
import type { LogIndex, SnapshotState } from './log.js';
import type { DeltaStorage } from './storage.js';

type ClockState = Pick<SnapshotState, 'protocol' | 'metadata'>;

export function inCommitTimestampStart(state?: ClockState): { version: bigint; timestamp?: number } | undefined {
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

function recordMonotonicTimestamp(
  timestamps: Map<bigint, number>, version: bigint, time: number, previous: number,
): number {
  const next = Math.max(time, previous + 1);
  if (!Number.isSafeInteger(next)) {throw new DeltaVersionError(`Commit timestamp for Delta version ${version} is out of range`);}
  timestamps.set(version, next);
  return next;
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
  let previous = -Infinity;
  for await (const details of mapInBatches(versions, 16, async (version) => {
      let actions: Action[] | undefined;
      const cached = knownCommits.get(version);
      if (cached !== undefined) {actions = [{ commitInfo: cached }];}
      else if (state === undefined || start !== undefined && version >= start.version) {
        actions = await readCommit(storage, version);
      }
      let time: number;
      try {
        time = await commitTimestamp(storage, version, actions ?? [], index.modificationTimes.get(version), state);
      } catch (error) {
        if (actions || !(error instanceof DeltaVersionError)) {throw error;}
        actions = await readCommit(storage, version);
        time = await commitTimestamp(storage, version, actions, index.modificationTimes.get(version), state);
      }
      return { version, actions, info: actions?.find((action) => action.commitInfo)?.commitInfo, time };
  })) {
    for (const { version, info, time } of details) {
      if (state === undefined && discoveredStart === undefined && info?.inCommitTimestamp != null) {
        const timestamp = Number(info.inCommitTimestamp);
        if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
          throw new DeltaVersionError(`Invalid in-commit timestamp for Delta version ${version}`);
        }
        discoveredStart = { version, timestamp };
      }
      previous = recordMonotonicTimestamp(timestamps, version, time, previous);
    }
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

async function monotonicTimestamps(
  storage: DeltaStorage, index: LogIndex, versions: readonly bigint[], state: ClockState,
): Promise<ReadonlyMap<bigint, number>> {
  const timestamps = new Map<bigint, number>();
  let previous = -Infinity;
  for await (const details of mapInBatches(versions, 16, async (version) => {
      let time: number;
      try {
        time = await commitTimestamp(storage, version, [], index.modificationTimes.get(version), state);
      } catch (error) {
        if (!(error instanceof DeltaVersionError)) {throw error;}
        const actions = await readCommit(storage, version);
        time = await commitTimestamp(storage, version, actions, index.modificationTimes.get(version), state);
      }
      return { version, time };
  })) {
    for (const { version, time } of details) {
      previous = recordMonotonicTimestamp(timestamps, version, time, previous);
    }
  }
  return timestamps;
}

async function inCommitTimestampAt(storage: DeltaStorage, index: LogIndex, state: ClockState, version: bigint): Promise<number> {
  const actions = await readCommit(storage, version);
  return commitTimestamp(storage, version, actions, index.modificationTimes.get(version), state);
}

async function versionInCommitRange(
  storage: DeltaStorage, index: LogIndex, state: ClockState, versions: readonly bigint[], first: bigint, when: number,
): Promise<bigint> {
  const firstInCommit = versions.findIndex((version) => version >= first);
  if (firstInCommit < 0) {throw new DeltaVersionError('Timestamp is outside the available Delta commit history');}
  const legacy = versions.slice(0, firstInCommit);
  const legacyTimes = await monotonicTimestamps(storage, index, legacy, state);
  const previous = legacy.length ? requireDefined(legacyTimes.get(requireDefined(legacy.at(-1)))) : -Infinity;
  const count = versions.length - firstInCommit;
  let low = 0;
  let high = count;
  const effectiveAt = async (position: number): Promise<number> => {
    const version = requireDefined(versions[firstInCommit + position]);
    const time = await inCommitTimestampAt(storage, index, state, version);
    const effective = Math.max(time, previous + position + 1);
    if (!Number.isSafeInteger(effective)) {throw new DeltaVersionError(`Commit timestamp for Delta version ${version} is out of range`);}
    return effective;
  };
  const latestEligibleTimestamp = await effectiveAt(count - 1);
  while (low < high) {
    const middle = low + ((high - low) >>> 1);
    if (await effectiveAt(middle) <= when) {low = middle + 1;}
    else {high = middle;}
  }
  const selected = low ? requireDefined(versions[firstInCommit + low - 1]) : undefined;
  return selectedVersion(index, when, selected, latestEligibleTimestamp);
}

function selectedVersion(
  index: LogIndex, when: number, selected: bigint | undefined, latestEligibleTimestamp: number,
): bigint {
  if (selected === undefined || when > latestEligibleTimestamp && selected === index.latest) {
    throw new DeltaVersionError('Timestamp is outside the available Delta commit history');
  }
  if (latestEligibleTimestamp <= when && !index.commits.has(requireDefined(index.latest))) {
    throw new DeltaVersionError('The latest Delta commit timestamp is unavailable');
  }
  return selected;
}

function scanTimestampRange(
  index: LogIndex, when: number, versions: readonly bigint[], timestamps: ReadonlyMap<bigint, number>,
): bigint {
  let selected: bigint | undefined;
  let latestEligibleTimestamp = -Infinity;
  for (const version of versions) {
    const commitTime = requireDefined(timestamps.get(version));
    latestEligibleTimestamp = Math.max(latestEligibleTimestamp, commitTime);
    if (commitTime <= when) {selected = version;}
  }
  return selectedVersion(index, when, selected, latestEligibleTimestamp);
}

export async function versionAtTimestamp(
  storage: DeltaStorage, index: LogIndex, timestamp: Date | number | string, state?: ClockState,
): Promise<bigint> {
  let when: number;
  if (typeof timestamp === 'string') {when = Date.parse(timestamp);}
  else if (timestamp instanceof Date) {when = timestamp.getTime();}
  else {when = timestamp;}
  if (!Number.isSafeInteger(when)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta timestamp');}

  const versions = [...index.commits.keys()].sort((left, right) => left < right ? -1 : Number(left > right));
  const ictStart = inCommitTimestampStart(state);
  if (state && ictStart) {
    if (ictStart.timestamp === undefined || when >= ictStart.timestamp) {
      return versionInCommitRange(storage, index, state, versions, ictStart.version, when);
    }
    const legacy = versions.filter((version) => version < ictStart.version);
    return scanTimestampRange(index, when, legacy, await monotonicTimestamps(storage, index, legacy, state));
  }

  const { timestamps, discoveredStart } = await readCommitTimestampDetails(storage, index, state);
  const start = discoveredStart?.timestamp;
  const eligible = start === undefined ? versions : versions.filter(
    (version) => (version >= requireDefined(discoveredStart).version) === (when >= start),
  );
  return scanTimestampRange(index, when, eligible, timestamps);
}
