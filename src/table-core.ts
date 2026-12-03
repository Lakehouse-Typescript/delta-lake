import { writeCheckpoint } from './checkpoint-write.js';
import type { CheckpointOptions } from './checkpoint-write.js';
import { clusteringDomain, parseClusteringColumns } from './clustering.js';
import { DeltaError } from './errors.js';
import { assertSnapshotIdentity, loadLatestSnapshot, loadSnapshot, listLog, transactionExpired, versionAtTimestamp } from './log.js';
import type { SnapshotState } from './log.js';
import { UnsupportedDeltaFeatureError, versionNumber, columnMapping } from './protocol.js';
import type { AddFile, Metadata, Protocol } from './protocol.js';
import type { DeltaSchema } from './schema.js';
import type { DeltaStorage } from './storage.js';
import { checkWriteDurability } from './table-support.js';

export abstract class DeltaTableCore<Self extends DeltaTableCore<Self>> {
protected readonly _storage: DeltaStorage;
  protected readonly _state: SnapshotState;

  protected constructor(storage: DeltaStorage, state: SnapshotState, makeSnapshot: (state: SnapshotState) => Self) {
    this._storage = storage;
    this._state = state;
    this._makeSnapshot = makeSnapshot;
    this._sameSnapshotFactory = () => makeSnapshot(state);
  }

  protected readonly _makeSnapshot: (state: SnapshotState) => Self;

  protected _sameSnapshotFactory: () => Self;

  protected _newSnapshot(state: SnapshotState): Self {
    return this._makeSnapshot(state);
  }

  protected _sameSnapshot(): Self {
    return this._sameSnapshotFactory();
  }

  protected _setSameSnapshotFactory(factory: () => Self): void {
    this._sameSnapshotFactory = factory;
  }

get version(): bigint { return this._state.version; }

get schema(): DeltaSchema { return structuredClone(this._state.schema); }

get metadata(): Metadata { return structuredClone(this._state.metadata); }

get protocol(): Protocol { return structuredClone(this._state.protocol); }

get clusteringColumns(): readonly (readonly string[])[] {
    if (!this._state.protocol.writerFeatures?.includes('clustering')) {return [];}
    return parseClusteringColumns(
      this._state.domainMetadata.get(clusteringDomain), this._state.schema,
      columnMapping(this._state.protocol, this._state.metadata),
    ).map(({ path }) => [...path]);
  }

files(): readonly AddFile[] { return structuredClone([...this._state.active.values()]); }

transactionVersion(appId: string): bigint | undefined {
    const txn = this._state.transactions.get(appId);
    return txn && !transactionExpired(txn, this._state.transactionCutoff) ? BigInt(txn.version) : undefined;
  }

transactionVersions(prefix: string): ReadonlyMap<string, bigint> {
    if (typeof prefix !== 'string' || prefix.length === 0) {
      throw new DeltaError('INVALID_ARGUMENT', 'Transaction app ID prefix must be a non-empty string');
    }
    const versions = new Map<string, bigint>();
    for (const [appId, transaction] of this._state.transactions) {
      if (appId.startsWith(prefix) && !transactionExpired(transaction, this._state.transactionCutoff)) {
        versions.set(appId, BigInt(transaction.version));
      }
    }
    return versions;
  }

async checkpoint(options: CheckpointOptions = {}): Promise<string> {
    checkWriteDurability(this._storage, this._state.metadata);
    await assertSnapshotIdentity(this._storage, this._state);
    return writeCheckpoint(this._storage, this._state, options);
  }

async atVersion(version: number | bigint): Promise<Self> {
    const index = await listLog(this._storage);
    return this._newSnapshot(await loadSnapshot(this._storage, index, versionNumber(version)));
  }

async atTimestamp(timestamp: Date | number | string): Promise<Self> {
    const index = await listLog(this._storage);
    const latest = await loadSnapshot(this._storage, index).catch((error: unknown) => {
      if (!(error instanceof UnsupportedDeltaFeatureError)) {throw error;}
      return undefined;
    });
    const version = await versionAtTimestamp(this._storage, index, timestamp, latest);
    return this._newSnapshot(version === latest?.version ? latest : await loadSnapshot(this._storage, index, version));
  }

async latest(): Promise<Self> {
    return this._newSnapshot(await loadLatestSnapshot(this._storage, this._state));
  }
}
