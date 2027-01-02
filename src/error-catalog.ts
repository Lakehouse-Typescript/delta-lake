import { DeltaError } from './errors.js';

export {
  DeltaCommitConflictError,
  DeltaCommitOutcomeUnknownError,
  DeltaError,
  DeltaReadLimitError,
  DeltaVersionError,
  isDeltaReadLimitError,
  UnsupportedDeltaFeatureError,
  getDeltaErrorCode,
  isUnsupportedDeltaFeatureError,
  isDeltaCommitConflictError,
  isDeltaCommitOutcomeUnknownError,
  isDeltaVersionError,
} from './errors.js';
export type { DeltaErrorCode } from './errors.js';
export type { DeltaReadLimitName } from './parquet-limits.js';

/** Match DeltaError and optionally narrow its code. */
export function isDeltaError<Code extends DeltaError['deltaCode']>(
  error: unknown, deltaCode: Code, ...others: Code[]
): error is DeltaError & { readonly deltaCode: Code };
export function isDeltaError(
  error: unknown, ...codes: DeltaError['deltaCode'][]
): error is DeltaError;
export function isDeltaError(
  error: unknown, ...codes: DeltaError['deltaCode'][]
): error is DeltaError {
  if (!(error instanceof DeltaError)) {
    return false;
  }
  const failure: DeltaError = error;
  return codes.length === 0 || codes.includes(failure.deltaCode);
}
