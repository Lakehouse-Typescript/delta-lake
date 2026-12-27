import { DeltaError } from './errors.js';

export {
  DeltaCommitConflictError,
  DeltaCommitOutcomeUnknownError,
  DeltaError,
  DeltaVersionError,
  UnsupportedDeltaFeatureError,
  getDeltaErrorCode,
} from './errors.js';
export type { DeltaErrorCode } from './errors.js';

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
  return error instanceof DeltaError &&
    (codes.length === 0 || codes.includes(error.deltaCode));
}
