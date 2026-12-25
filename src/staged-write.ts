import { DeltaCommitConflictError } from './errors.js';
import type { SnapshotState } from './log.js';
import { actionKey, json, type Action, type AddFile } from './protocol.js';
import type { Plan } from './writer-commit-utils.js';

interface StagedFiles {
  readonly actions: readonly Action[];
  readonly paths: readonly string[];
  readonly metrics: { readonly rows: number; readonly bytes: number };
}

export type StagedWrite = StagedFiles & (
  | { readonly kind: 'append' }
  | { readonly kind: 'optimize'; readonly remove: readonly AddFile[] }
);

const stagedWrites = new WeakMap<DeltaCommitConflictError, StagedWrite>();

export function stagedWriteConflict(version: bigint, staged: StagedWrite): DeltaCommitConflictError {
  const error = new DeltaCommitConflictError(version);
  stagedWrites.set(error, staged);
  return error;
}

export function stagedWrite(error: unknown): StagedWrite | undefined {
  return error instanceof DeltaCommitConflictError ? stagedWrites.get(error) : undefined;
}

export function sameWriteDefinition(before: SnapshotState, after: SnapshotState): boolean {
  if (json(before.metadata) !== json(after.metadata) || json(before.protocol) !== json(after.protocol)) {return false;}
  const domains = (state: SnapshotState) => [...state.domainMetadata].filter(([name]) => name !== 'delta.rowTracking');
  return json(domains(before)) === json(domains(after));
}

export function unchangedInputs(state: SnapshotState, files: readonly AddFile[]): boolean {
  return files.every((file) => {
    const current = state.active.get(actionKey(file));
    return current !== undefined && json(current) === json(file);
  });
}

export function canReuseStaged(plan: Plan, hasExpressions: boolean): boolean {
  if (!plan.retainStagedFilesOnConflict || hasExpressions || plan.actions?.length
    || plan.changes?.length || plan.sidecars?.length
    || plan.rewriteEvents || plan.columnarBatches) {return false;}
  if (plan.operation === 'OPTIMIZE') {return Boolean(!plan.transaction && plan.compaction && plan.remove?.length);}
  return plan.operation === 'WRITE' && plan.parameters?.mode === 'Append' && !plan.remove?.length && !plan.compaction;
}
