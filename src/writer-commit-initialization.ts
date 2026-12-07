import { DeltaError, requireDefined } from './errors.js';
import type { Action } from './protocol.js';
import { maxLong } from './schema.js';
import type { DeltaStorage } from './storage.js';
import type { CommitSettings } from './writer-commit-settings.js';
import { fileRowCount, rowTrackingLong, withoutRowTracking } from './writer-commit-utils.js';
import type { Plan } from './writer-commit-utils.js';

export async function initializeCommitActions(
  storage: DeltaStorage,
  originalActions: readonly Action[],
  plan: Plan,
  settings: CommitSettings,
  initialRowIdHighWaterMark: bigint,
): Promise<{ actions: Action[]; rowIdHighWaterMark: bigint }> {
  let rowIdHighWaterMark = initialRowIdHighWaterMark;
  const actions = [...originalActions];
  if (settings.rowTrackingSuspended) {
    return { actions: actions.map(withoutRowTracking), rowIdHighWaterMark };
  }
  if (!settings.rowTrackingSupported) {return { actions, rowIdHighWaterMark };}
  for (let index = 0; index < actions.length; index++) {
    const action = requireDefined(actions[index]);
    if (action.add) {
      const result = await withRowTracking(storage, action, plan, rowIdHighWaterMark);
      actions[index] = result.action;
      rowIdHighWaterMark = result.rowIdHighWaterMark;
    }
  }
  return { actions, rowIdHighWaterMark };
}

async function withRowTracking(
  storage: DeltaStorage,
  action: Action,
  plan: Plan,
  rowIdHighWaterMark: bigint,
): Promise<{ action: Action; rowIdHighWaterMark: bigint }> {
  const add = requireDefined(action.add);
  const count = await fileRowCount(storage, add);
  const existingBaseRowId = rowTrackingLong(add.baseRowId, 'base row ID');
  const defaultRowCommitVersion = rowTrackingLong(add.defaultRowCommitVersion, 'default row commit version');
  let baseRowId: bigint;
  if (existingBaseRowId === undefined) {
    baseRowId = rowIdHighWaterMark + 1n;
    if (baseRowId > maxLong) {throw new DeltaError('INVALID_OPERATION', 'Delta row IDs are exhausted');}
    const high = rowIdHighWaterMark + count;
    if (high > maxLong) {throw new DeltaError('INVALID_OPERATION', 'Delta row IDs are exhausted');}
    rowIdHighWaterMark = high;
  } else {
    baseRowId = existingBaseRowId;
    if (count > 0n) {
      const high = baseRowId + count - 1n;
      if (high > maxLong) {throw new DeltaError('INVALID_OPERATION', 'Delta row IDs are exhausted');}
      if (high > rowIdHighWaterMark && !plan.allowRowTrackingHighWaterMarkAdvance) {
        throw new DeltaError('INVALID_METADATA', 'Delta row ID high-water mark does not cover an existing file row range');
      }
      if (high > rowIdHighWaterMark) {rowIdHighWaterMark = high;}
    }
  }
  return {
    action: { ...action, add: {
      ...add, baseRowId,
      defaultRowCommitVersion: defaultRowCommitVersion ?? plan.version,
    } },
    rowIdHighWaterMark,
  };
}
