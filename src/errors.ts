import type { DeltaReadLimitName } from './parquet-limits.js';

const codes = {
  COMMIT_CONFLICT: true,
  COMMIT_STATE_UNKNOWN: true,
  CORRUPT_DATA: true,
  FILE_ALREADY_EXISTS: true,
  FILE_NOT_FOUND: true,
  INTERNAL_ERROR: true,
  INVALID_ARGUMENT: true,
  INVALID_METADATA: true,
  INVALID_OPERATION: true,
  IO_FAILURE: true,
  UNSUPPORTED_FEATURE: true,
  VERSION_ERROR: true,
};

export type DeltaErrorCode = keyof typeof codes;

function isKnownErrorCode(value: unknown): value is DeltaErrorCode {
  return typeof value === 'string' && Object.hasOwn(codes, value);
}

export class DeltaError<Code extends DeltaErrorCode = DeltaErrorCode> extends Error {
  constructor(
    readonly deltaCode: Code,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'DeltaError';
  }
}

export function requireDefined<T>(value: T): NonNullable<T> {
  if (value === undefined || value === null) {
    throw new DeltaError('INTERNAL_ERROR', 'An expected value was missing');
  }
  return value;
}

export function observePromise(value: unknown): boolean {
  if (typeof value !== 'object' || value === null || !('then' in value)) {return false;}
  // Leave data accessors to the normalizer, which owns their validation and error context.
  const own = Object.getOwnPropertyDescriptor(value, 'then');
  if (typeof (own ? own.value : value.then) !== 'function') {return false;}
  void Promise.resolve(value).catch(() => {});
  return true;
}

export function requireSynchronous(value: unknown, context: string): void {
  if (observePromise(value)) {throw new DeltaError('INVALID_ARGUMENT', `Expected synchronous Delta ${context}`);}
}

export function hasErrorCode(error: unknown, code: string): boolean {
  return error instanceof Error && 'code' in error && error.code === code;
}

/** An otherwise valid Parquet size exceeds a Delta reader ceiling. */
export class DeltaReadLimitError extends DeltaError<'CORRUPT_DATA'> {
  /** The fixed Delta reader ceiling, when the source reports a known key. */
  readonly limitName: DeltaReadLimitName | undefined;

  constructor(
    readonly resource: string,
    readonly actual: number | bigint,
    readonly limit: number,
    readonly unit: string,
    options?: ErrorOptions & { readonly limitName?: DeltaReadLimitName },
  ) {
    super('CORRUPT_DATA', `${resource} limit exceeded (${actual} ${unit}, limit ${limit} ${unit})`, options);
    this.limitName = options?.limitName;
    this.name = 'DeltaReadLimitError';
  }
}

/** Match a Delta read limit and optionally narrow the measured resource. */
export function isDeltaReadLimitError<Resource extends string>(
  error: unknown, resource: Resource, ...others: Resource[]
): error is DeltaReadLimitError & { readonly resource: Resource };
export function isDeltaReadLimitError(error: unknown, ...resources: string[]): error is DeltaReadLimitError;
export function isDeltaReadLimitError(error: unknown, ...resources: string[]): error is DeltaReadLimitError {
  return error instanceof DeltaReadLimitError && (resources.length === 0 || resources.includes(error.resource));
}

export class DeltaVersionError extends DeltaError<'VERSION_ERROR'> {
  constructor(message: string, options?: ErrorOptions) {
    super('VERSION_ERROR', message, options);
    this.name = 'DeltaVersionError';
  }
}

export class DeltaCommitConflictError extends DeltaError<'COMMIT_CONFLICT'> {
  constructor(version: bigint) {
    super('COMMIT_CONFLICT', `Delta commit version ${version} already exists`);
    this.name = 'DeltaCommitConflictError';
  }
}

export class DeltaCommitOutcomeUnknownError extends DeltaError<'COMMIT_STATE_UNKNOWN'> {
  constructor(readonly version: bigint, readonly commitId: string, options?: ErrorOptions) {
    super(
      'COMMIT_STATE_UNKNOWN',
      `Delta commit version ${version} may have been published. Reopen the table before retrying.`,
      options,
    );
    this.name = 'DeltaCommitOutcomeUnknownError';
  }
}

export class UnsupportedDeltaFeatureError extends DeltaError<'UNSUPPORTED_FEATURE'> {
  constructor(message: string) {
    super('UNSUPPORTED_FEATURE', message);
    this.name = 'UnsupportedDeltaFeatureError';
  }
}

/** Reads the code on the outer error, including errors from another bundle. */
export function getDeltaErrorCode(error: unknown): DeltaErrorCode | undefined {
  if (typeof error !== 'object' || error === null) {return;}
  try {
    const code: unknown = Object.getOwnPropertyDescriptor(error, 'deltaCode')?.value;
    if (isKnownErrorCode(code)) {return code;}
  } catch {
    // An arbitrary thrown value can be a proxy with a throwing trap.
  }
}

/** Attaches a code when an error must retain its built-in prototype. */
export function withDeltaErrorCode<
  E extends Error,
  Code extends DeltaErrorCode,
>(error: E, deltaCode: Code): E & { readonly deltaCode: Code } {
  return Object.assign(error, { deltaCode });
}

export function isUnsupportedDeltaFeatureError(error: unknown): error is UnsupportedDeltaFeatureError {
  return error instanceof UnsupportedDeltaFeatureError;
}

export function isDeltaCommitConflictError(error: unknown): error is DeltaCommitConflictError {
  return error instanceof DeltaCommitConflictError;
}

export function isDeltaCommitOutcomeUnknownError(error: unknown): error is DeltaCommitOutcomeUnknownError {
  return error instanceof DeltaCommitOutcomeUnknownError;
}

export function isDeltaVersionError(error: unknown): error is DeltaVersionError {
  return error instanceof DeltaVersionError;
}
