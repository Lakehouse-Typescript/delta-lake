import { writeCheckpoint } from './checkpoint-write.js';
import type { CheckpointOptions } from './checkpoint-write.js';
import { clusteringDomain, parseClusteringColumns } from './clustering.js';
import { DeltaError } from './errors.js';
import {
  assertSnapshotIdentity, loadLatestSnapshot, loadSnapshotAtTimestamp, loadSnapshotAtVersion, transactionExpired,
} from './log.js';
import type { SnapshotState } from './log.js';
import { columnMapping } from './protocol.js';
import type { AddFile, Metadata, Protocol } from './protocol.js';
import type { DeltaSchema } from './schema.js';
import { canRebaseSchema, preservesColumnMapping } from './schema-compatibility.js';
import type { DeltaStorage } from './storage.js';
import { checkWriteDurability } from './table-support.js';

export abstract class DeltaTableCore<Self extends DeltaTableCore<Self>> {
/** @internal */
protected readonly _storage: DeltaStorage;
  /** @internal */
  protected readonly _state: SnapshotState;

  /** @internal */
  protected constructor(
    storage: DeltaStorage, state: SnapshotState, makeSnapshot: (state: SnapshotState) => Self,
    private readonly checkRebaseSchema: boolean,
  ) {
    this._storage = storage;
    this._state = state;
    this._makeSnapshot = makeSnapshot;
    this._sameSnapshotFactory = () => makeSnapshot(state);
  }

  /** @internal */
  protected readonly _makeSnapshot: (state: SnapshotState) => Self;

  /** @internal */
  protected _sameSnapshotFactory: () => Self;

  /** @internal */
  protected _newSnapshot(state: SnapshotState): Self {
    return this._makeSnapshot(state);
  }

  /** @internal */
  protected _sameSnapshot(): Self {
    return this._sameSnapshotFactory();
  }

  /** @internal */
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

  /** @internal */
  protected _snapshotAtVersion(version: number | bigint): Promise<SnapshotState> {
    return loadSnapshotAtVersion(this._storage, version);
  }

  /** @internal */
  protected _snapshotAtTimestamp(timestamp: Date | number | string): Promise<SnapshotState> {
    return loadSnapshotAtTimestamp(this._storage, timestamp);
  }

  /** @internal */
  protected _latestSnapshot(): Promise<SnapshotState> {
    return loadLatestSnapshot(this._storage, this._state);
  }

  /** @internal */
  protected async _refreshForWrite(): Promise<Self> {
    const state = await this._latestSnapshot();
    if (state.metadata.id === this._state.metadata.id && (!preservesColumnMapping(this._state, state)
      || this.checkRebaseSchema && !canRebaseSchema(this._state.schema, state.schema))) {
      throw new DeltaError('COMMIT_CONFLICT', 'Delta schema changed during the write; open the latest snapshot before retrying');
    }
    return this._newSnapshot(state);
  }
}
