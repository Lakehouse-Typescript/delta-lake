import type { DeltaStorage } from './storage.js';

/** A ratified commit that has not yet been published to the standard log. */
export type CatalogCommit =
  | { readonly version: bigint; readonly contents: Uint8Array; readonly path?: never }
  | { readonly version: bigint; readonly path: string; readonly contents?: never };

export interface CatalogTable {
  /** Stable catalog identity for the resolved table. */
  readonly id: string;
  readonly storage: DeltaStorage;
  /** The latest ratified version, including unpublished commits. */
  readonly latestVersion: bigint;
  /** All ratified commits still held by the catalog. */
  readonly commits: readonly CatalogCommit[];
}

export interface CatalogCommitProposal {
  readonly version: bigint;
  readonly transactionId: string;
  /** Complete newline-delimited Delta actions. */
  readonly contents: Uint8Array;
}

export type CatalogMaintenance = 'vacuum' | 'metadataCleanup' | 'optimize' | 'restore';

export interface DeltaCatalog {
  /** Resolves the name and returns a coherent view of ratified commits. */
  resolveTable(name: string, signal?: AbortSignal): Promise<CatalogTable>;
  /** Atomically ratifies the proposed version or reports a definite conflict. */
  commit(tableId: string, proposal: CatalogCommitProposal): Promise<'committed' | 'conflict'>;
  /** Maintenance is permitted only when this method explicitly returns true. */
  authorizeMaintenance?(tableId: string, operation: CatalogMaintenance, version: bigint): Promise<boolean>;
}
