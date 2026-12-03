import { availableParallelism } from 'node:os';
import { isMainThread, Worker } from 'node:worker_threads';
import { compressSnappy } from './snappy-compress.js';

interface Slot {
  readonly worker: Worker;
  ready: boolean;
  pending?: ((value: Uint8Array | undefined) => void) | undefined;
  timer?: NodeJS.Timeout;
}

const limit = isMainThread ? Math.min(2, availableParallelism() - 1) : 0;
const workers = new Set<Slot>();
const idleMs = 15_000;
let starting = false;

function idle(slot: Slot): void {
  slot.worker.unref();
  slot.timer = setTimeout(() => {
    slot.ready = false;
    void slot.worker.terminate().catch(() => {});
  }, idleMs).unref();
}

function startWorkers(): void {
  while (workers.size < limit) {
    let worker: Worker;
    try {
      worker = new Worker(new URL('./snappy-worker.js', import.meta.url));
    } catch {
      return;
    }
    const slot: Slot = { worker, ready: false };
    workers.add(slot);
    worker.on('message', (output: Uint8Array | null) => {
      if (output === null) {
        slot.ready = true;
        return;
      }
      const pending = slot.pending;
      slot.pending = undefined;
      idle(slot);
      pending?.(output);
    });
    worker.on('error', () => { slot.ready = false; });
    worker.once('exit', () => {
      clearTimeout(slot.timer);
      workers.delete(slot);
      slot.pending?.(undefined);
    });
    idle(slot);
  }
}

export function prepareCompressionWorkers(): void {
  if (starting || workers.size >= limit) {return;}
  starting = true;
  setImmediate(() => {
    starting = false;
    startWorkers();
  }).unref();
}

export function hasIdleCompressionWorker(): boolean {
  for (const slot of workers) {if (slot.ready && !slot.pending) {return true;}}
  return false;
}

export function compressOnWorker(bytes: Uint8Array): Promise<Uint8Array> | undefined {
  if (bytes.byteLength < 256 * 1024 || bytes.byteLength > 2 * 1024 * 1024) {return;}
  const slot = [...workers].find((worker) => worker.ready && !worker.pending);
  if (!slot) {return;}
  return new Promise<Uint8Array | undefined>((resolve) => {
    clearTimeout(slot.timer);
    slot.pending = resolve;
    slot.worker.ref();
    try {
      slot.worker.postMessage(bytes);
    } catch {
      slot.pending = undefined;
      idle(slot);
      resolve(undefined);
    }
  }).then((compressed) => compressed ?? compressSnappy(bytes));
}
