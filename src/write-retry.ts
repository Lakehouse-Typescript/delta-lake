import { setTimeout as delay } from 'node:timers/promises';
import { DeltaError } from './errors.js';

export function writeRetryCount(value: number | undefined, fallback: number, operation: string): number {
  const retries = value ?? fallback;
  if (!Number.isSafeInteger(retries) || retries < 0) {
    throw new DeltaError('INVALID_ARGUMENT', `${operation} retries must be a non-negative integer`);
  }
  return retries;
}

export async function waitForWriteRetry(attempt: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  const maximumDelay = Math.min(10 * 2 ** attempt, 250);
  const delayMs = Math.floor(Math.random() * (maximumDelay + 1));
  if (delayMs > 0) {
    await delay(delayMs, undefined, signal === undefined ? undefined : { signal });
  }
  signal?.throwIfAborted();
}
