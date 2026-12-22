import { DeltaError } from './errors.js';
import { throwIfAborted } from './progress.js';
import { isRecord, type Row } from './schema.js';
import type { RewriteEvent } from './writer-files.js';

export interface RewriteCheckpoint {
  readonly created: number;
  readonly actions: number;
  readonly rowIdHighWaterMark: bigint;
  readonly rows: number;
  readonly bytes: number;
}

interface RewriteWriter {
  readonly maxRows: number;
  readonly signal: AbortSignal | undefined;
  checkpoint(): RewriteCheckpoint;
  discard(checkpoint: RewriteCheckpoint): Promise<void>;
  write(rows: readonly Row[], change: boolean): Promise<void>;
  finish(event: Extract<RewriteEvent, { type: 'finish' }>): Promise<void>;
  markMutation(): void;
}

const maxBufferBytes = 32 * 1024 * 1024;
interface PendingRows { readonly rows: Row[]; bytes: number }

function isUnknownArray(value: unknown): value is readonly unknown[] {return Array.isArray(value);}
function isUnknownMap(value: unknown): value is ReadonlyMap<unknown, unknown> {return value instanceof Map;}

function estimatedBytes(value: unknown, budget: number, depth = 0): number {
  if (budget <= 0 || depth > 32) {return maxBufferBytes;}
  if (typeof value === 'string') {return value.length * 2;}
  if (ArrayBuffer.isView(value)) {return value.byteLength;}
  let size = 16;
  if (isUnknownArray(value)) {
    for (const item of value) {
      size += estimatedBytes(item, budget - size, depth + 1);
      if (size >= budget) {break;}
    }
  } else if (isUnknownMap(value)) {
    for (const [key, item] of value) {
      size += estimatedBytes(key, budget - size, depth + 1);
      size += estimatedBytes(item, budget - size, depth + 1);
      if (size >= budget) {break;}
    }
  } else if (isRecord(value)) {
    for (const item of Object.values(value)) {
      size += estimatedBytes(item, budget - size, depth + 1);
      if (size >= budget) {break;}
    }
  }
  return size;
}

export async function stageRewriteEvents(events: AsyncIterable<RewriteEvent, void, unknown>, writer: RewriteWriter): Promise<void> {
  const limit = Math.min(writer.maxRows, 100_000);
  let active: { path: string; checkpoint: RewriteCheckpoint; rows: PendingRows; changes: PendingRows } | undefined;
  const flush = async (pending: PendingRows, change: boolean) => {
    if (!pending.rows.length) {return;}
    await writer.write(pending.rows, change);
    pending.rows.length = 0;
    pending.bytes = 0;
  };
  const buffer = async (rows: readonly Row[], pending: PendingRows, change: boolean) => {
    for (const row of rows) {
      const size = estimatedBytes(row, maxBufferBytes);
      if (pending.bytes + size > maxBufferBytes) {await flush(pending, change);}
      pending.rows.push(row);
      pending.bytes += size;
      if (pending.rows.length === limit || pending.bytes >= maxBufferBytes) {await flush(pending, change);}
    }
  };
  for await (const event of events) {
    throwIfAborted(writer.signal);
    if (event.type === 'begin') {
      if (active) {throw new DeltaError('INTERNAL_ERROR', 'Nested Delta rewrite batches are invalid');}
      active = {
        path: event.file.path, checkpoint: writer.checkpoint(), rows: { rows: [], bytes: 0 }, changes: { rows: [], bytes: 0 },
      };
    } else if (event.type === 'rows' || event.type === 'changes') {
      const change = event.type === 'changes';
      if (active) {await buffer(event.rows, change ? active.changes : active.rows, change);}
      else {
        await writer.write(event.rows, change);
        if (event.rows.length) {writer.markMutation();}
      }
    } else {
      if (!active || active.path !== event.file.path) {
        throw new DeltaError('INTERNAL_ERROR', 'Delta rewrite batch boundaries do not match');
      }
      if (event.touched) {
        await flush(active.rows, false);
        await flush(active.changes, true);
        await writer.finish(event);
      } else {await writer.discard(active.checkpoint);}
      active = undefined;
    }
  }
  if (active) {throw new DeltaError('INTERNAL_ERROR', 'Delta rewrite batch ended before its file was finalized');}
}
