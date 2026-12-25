import { setTimeout as delay } from 'node:timers/promises';
import { DeltaError } from './errors.js';

export function writeRetryCount(value: number | undefined, fallback: number, operation: string): number {
  const retries = value ?? fallback;
  if (!Number.isSafeInteger(retries) || retries < 0) {
    throw new DeltaError('INVALID_ARGUMENT', `${operation} retries must be a non-negative integer`);
  }
  return retries;
}

export async function waitForWriteRetry(attempt: number, signal?: AbortSignal): Promise<number> {
  signal?.throwIfAborted();
  const maximumDelay = Math.min(10 * 2 ** attempt, 250);
  const delayMs = Math.floor(Math.random() * (maximumDelay + 1));
  if (delayMs > 0) {
    await delay(delayMs, undefined, signal === undefined ? undefined : { signal });
  }
  signal?.throwIfAborted();
  return delayMs;
}

// Writers sharing a storage instance can wait before reading and rewriting the same files.
const pendingRewrites = new WeakMap<object, Promise<void>>();

export async function queueRewrite<T>(storage: object, signal: AbortSignal | undefined, run: () => Promise<T>): Promise<T> {
  signal?.throwIfAborted();
  const previous = pendingRewrites.get(storage) ?? Promise.resolve();
  let stopWaiting: (() => void) | undefined;
  const result = previous.then(() => {
    stopWaiting?.();
    signal?.throwIfAborted();
    return run();
  });
  const tail = result.then(clear, clear);
  pendingRewrites.set(storage, tail);
  function clear(): void {
    if (pendingRewrites.get(storage) === tail) {pendingRewrites.delete(storage);}
  }
  if (!signal) {return result;}
  // Only race cancellation while queued. Once running, publication determines the outcome.
  return new Promise<T>((resolve, reject) => {
    const cancel = () => reject(signal.reason);
    signal.addEventListener('abort', cancel, { once: true });
    stopWaiting = () => signal.removeEventListener('abort', cancel);
    void result.then(resolve, reject);
  });
}
