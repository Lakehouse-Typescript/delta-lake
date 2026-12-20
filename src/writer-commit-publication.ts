import { DeltaCommitConflictError, DeltaCommitOutcomeUnknownError } from './errors.js';
import { isConditionalRequestConflict } from './cloud-storage-utils.js';
import { syncPublishedDirectories } from './fs-storage.js';
import type { FileStorage, StagedFile } from './fs-storage.js';
import { publish, readCommit } from './log.js';
import type { Action } from './protocol.js';
import type { DeltaStorage } from './storage.js';
import { cleanup } from './writer-commit-utils.js';
import type { Plan } from './writer-commit-utils.js';

export async function publishPlannedCommit(
  storage: DeltaStorage,
  plan: Plan,
  commitId: string,
  actions: Action[],
  created: readonly string[],
  stagedCommit: StagedFile | undefined,
  local: FileStorage | undefined,
): Promise<Action[]> {
  let published: boolean;
  try {
    if (stagedCommit && local) {
      published = await stagedCommit.publish();
      if (published) {await local[syncPublishedDirectories]([stagedCommit.key]);}
    } else {
      published = await publish(storage, plan.version, actions);
    }
  } catch (error) {
    if (error instanceof DeltaCommitConflictError) {
      await cleanup(storage, created);
      throw error;
    }
    if (isConditionalRequestConflict(error)) {
      let transactionId: unknown;
      try {
        const existing = await readCommit(storage, plan.version);
        transactionId = existing.find(({ commitInfo }) => commitInfo)?.commitInfo?.txnId;
      } catch (readError) {
        throw new DeltaCommitOutcomeUnknownError(plan.version, commitId, { cause: readError });
      }
      if (transactionId === commitId) {return actions;}
      await cleanup(storage, created);
      throw new DeltaCommitConflictError(plan.version);
    }
    throw new DeltaCommitOutcomeUnknownError(plan.version, commitId, { cause: error });
  }
  if (!published) {
    let transactionId: unknown;
    try {
      const existing = await readCommit(storage, plan.version);
      transactionId = existing.find(({ commitInfo }) => commitInfo)?.commitInfo?.txnId;
    } catch (error) {
      throw new DeltaCommitOutcomeUnknownError(plan.version, commitId, { cause: error });
    }
    if (transactionId === commitId) {return actions;}
    await cleanup(storage, created);
    throw new DeltaCommitConflictError(plan.version);
  }
  return actions;
}
