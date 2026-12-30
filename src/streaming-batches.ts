import { DeltaError, requireDefined, requireSynchronous } from './errors.js';
import { serializePartitionForWrite } from './partition.js';
import { isRecord, normalizeValue, type Row } from './schema.js';
import type { CommitSettings } from './writer-commit-settings.js';
import type { Plan } from './writer-commit-utils.js';
import type { ColumnarBatch } from './writer-files.js';
import { isVariantScalarValue, isPreservedVariantValue, preserveParquetVariant } from './variant.js';
import { throwIfAborted } from './progress.js';

/** A borrowed vector is valid until the consumer requests the next batch. */
export interface StreamingBatch<T extends object = Row> {
  readonly rowCount: number;
  readonly columns: Readonly<Partial<{
    [K in keyof T]: ArrayLike<T[K]> | { readonly length: number; get(index: number): T[K] };
  }>>;
}

export type BatchSource<T extends object = Row> =
  AsyncIterable<StreamingBatch<T>, unknown, unknown> | Iterable<StreamingBatch<T>, unknown, unknown>;

// A missing source must never be mistaken for an intentional empty write.
// Check for the iterator without starting a one-shot producer.
export function validateBatchSource(source: unknown): void {
  if (source === null || (typeof source !== 'object' && typeof source !== 'function')
    || !(Symbol.iterator in source || Symbol.asyncIterator in source)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Expected a synchronous or asynchronous iterable of batches');
  }
}

export interface BufferOptions {
  /** Estimated uncompressed value bytes per file. Defaults to 128 MiB. */
  readonly targetFileSizeBytes?: number;
  /** Estimated value bytes shared across all pending partitions. Defaults to 64 MiB. */
  readonly maxBufferedBytes?: number;
  /** Flush the least recently used partition at this limit. Defaults to 128. */
  readonly maxActivePartitions?: number;
}

function limit(value: number | undefined, fallback: number, name: string): number {
  if (value === undefined) {return fallback;}
  if (!Number.isSafeInteger(value) || value < 1) {throw new DeltaError('INVALID_ARGUMENT', name + ' must be a positive safe integer');}
  return value;
}

interface BufferGroup {
  readonly vectors: unknown[][];
  readonly columns: Record<string, unknown[]>;
  rowCount: number;
  bytes: number;
}

// Copy the visible bytes of binary views, including views nested inside containers.
function ownValue(value: unknown, budget: { bytes: number }, depth = 0): unknown {
  budget.bytes += 8;
  if (typeof value === 'string') {budget.bytes += 16 + 2 * value.length;}
  if (typeof value !== 'object' || value === null) {return value;}
  requireSynchronous(value, 'streaming value');
  if (depth > 128) {throw new DeltaError('INVALID_ARGUMENT', 'Excessive nesting in streaming input');}
  budget.bytes += 48;
  if (value instanceof Uint8Array) {budget.bytes += value.byteLength; return new Uint8Array(value);}
  if (value instanceof Date) {return new Date(value.getTime());}
  const copy = (item: unknown) => ownValue(item, budget, depth + 1);
  if (isVariantScalarValue(value)) {return value;}
  if (isPreservedVariantValue(value)) {
    const { metadata, value: bytes } = value.encoded;
    budget.bytes += metadata.byteLength + bytes.byteLength;
    return preserveParquetVariant(copy(value.value), { metadata: new Uint8Array(metadata), value: new Uint8Array(bytes) });
  }
  if (Array.isArray(value)) {return Array.from<unknown>(value).map(copy);}
  if (value instanceof Map) {
    const result = new Map<unknown, unknown>();
    value.forEach((item: unknown, key: unknown) => result.set(copy(key), copy(item)));
    return result;
  }
  if (isRecord(value)) {return Object.fromEntries(Object.entries(value).map(([name, item]) => [copy(name), copy(item)]));}
  throw new DeltaError('INVALID_ARGUMENT', 'Unsupported streaming value');
}

function readers(input: StreamingBatch, fields: ReadonlySet<string>) {
  const { rowCount, columns } = input;
  if (!Number.isSafeInteger(rowCount) || rowCount < 0 || !isRecord(columns)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta streaming batch');
  }
  // Distinguish omitted columns from explicit nulls for generated values and defaults.
  const names = Object.keys(columns).filter(name => columns[name] !== undefined).sort();
  const shape = JSON.stringify(names);
  const read = names.map(name => {
    if (!fields.has(name)) {throw new DeltaError('INVALID_OPERATION', 'Unknown Delta column: ' + name);}
    const vector = columns[name];
    if (!vector || typeof vector !== 'object' || vector.length !== rowCount) {
      throw new DeltaError('INVALID_ARGUMENT', 'Invalid vector length for ' + name);
    }
    return 'get' in vector ? (index: number) => vector.get(index) : (index: number) => vector[index];
  });
  return { rowCount, names, shape, read };
}

export async function* deleteBatches(plan: Plan, settings: CommitSettings): AsyncGenerator<Row[], void, unknown> {
  if (!plan.deletedRows) {return;}
  let rows: Row[] = [];
  const budget = { bytes: 0 };
  const max = limit(plan.bufferOptions?.maxBufferedBytes, 64 * 1024 * 1024, 'maxBufferedBytes');
  for await (const row of plan.deletedRows) {
    throwIfAborted(plan.signal);
    const copy = ownValue(row, budget);
    if (!isRecord(copy)) {throw new DeltaError('CORRUPT_DATA', 'Invalid row in change feed');}
    rows.push({ ...copy, _change_type: 'delete' });
    if (rows.length >= Math.min(settings.maxRows, 4096) || budget.bytes >= max) {
      yield rows;
      rows = [];
      budget.bytes = 0;
    }
  }
  if (rows.length) {yield rows;}
}

function partitionKey(settings: CommitSettings, names: string[], shape: string) {
  // Expressions may generate partition values or allocate identities in source order.
  if (settings.expressions || !settings.partitions.length) {return () => shape;}
  const partition = settings.partitions.map(field => ({ field, index: names.indexOf(field.name) }));
  // Each batch has one shape. Limit reuse of partition names to short strings in this batch.
  const single = partition.length === 1 ? partition[0] : undefined;
  let previousValue: unknown, previousKey: string | undefined;
  let namesToKeys: Map<string, string> | undefined;
  return (values: readonly unknown[]) => {
    const raw = single ? values[single.index] : undefined;
    if (previousKey !== undefined && Object.is(previousValue, raw)) {return previousKey;}
    const shortName = typeof raw === 'string' && raw.length <= 128;
    if (shortName) {
      const cached = namesToKeys?.get(raw);
      if (cached !== undefined) {
        previousValue = raw;
        previousKey = cached;
        return cached;
      }
    }
    const key = shape + JSON.stringify(partition.map(({ field, index }) =>
      serializePartitionForWrite(normalizeValue(values[index], field.type, field.nullable), field)));
    if (shortName) {
      namesToKeys ??= new Map();
      if (namesToKeys.size < 64) {namesToKeys.set(raw, key);}
    }
    if (single && (raw === null || typeof raw !== 'object')) {
      previousKey = key;
      previousValue = raw;
    }
    return key;
  };
}

export async function* coalesce(
  batches: BatchSource, plan: Plan, settings: CommitSettings,
): AsyncGenerator<ColumnarBatch, void, unknown> {
  const options = plan.bufferOptions;
  const target = limit(options?.targetFileSizeBytes, 128 * 1024 * 1024, 'targetFileSizeBytes');
  const maximum = limit(options?.maxBufferedBytes, 64 * 1024 * 1024, 'maxBufferedBytes');
  const active = limit(options?.maxActivePartitions, 128, 'maxActivePartitions');
  const capacity = settings.expressions ? 1 : active;
  const fields = new Set(plan.schema.fields.map(field => field.name));
  const groups = new Map<string, BufferGroup>();
  let buffered = 0;
  function flush(key: string): ColumnarBatch {
    const group = requireDefined(groups.get(key));
    groups.delete(key);
    buffered -= group.bytes;
    return { columns: group.columns, rowCount: group.rowCount };
  }

  for await (const input of batches) {
    throwIfAborted(plan.signal);
    const { rowCount, names, shape, read } = readers(input, fields);
    const keyFor = partitionKey(settings, names, shape);
    const values = new Array<unknown>(names.length);
    let mostRecent: string | undefined;
    const budget = { bytes: 0 };
    for (let row = 0; row < rowCount; row++) {
      if ((row & 1023) === 0) {throwIfAborted(plan.signal);}
      budget.bytes = 8;
      for (let i = 0; i < read.length; i++) {values[i] = ownValue(requireDefined(read[i])(row), budget);}
      const key = keyFor(values);
      while (groups.size && (buffered + budget.bytes > maximum || (!groups.has(key) && groups.size >= capacity))) {
        yield flush(requireDefined(groups.keys().next().value));
      }
      let group = groups.get(key);
      if (group && group.bytes + budget.bytes > target) {yield flush(key); group = undefined;}
      if (!group) {
        const vectors = names.map((): unknown[] => []);
        group = { vectors, columns: Object.fromEntries(names.map((name, i) => [name, requireDefined(vectors[i])])), rowCount: 0, bytes: 0 };
        groups.set(key, group);
      } else if (mostRecent !== key && groups.size > 1) {
        groups.delete(key);
        groups.set(key, group);
      }
      mostRecent = key;
      for (let i = 0; i < values.length; i++) {requireDefined(group.vectors[i]).push(values[i]);}
      buffered += budget.bytes;
      group.bytes += budget.bytes;
      group.rowCount++;
      if (group.rowCount >= settings.maxRows || group.bytes >= target || group.bytes >= maximum) {yield flush(key);}
    }
  }
  throwIfAborted(plan.signal);
  for (const key of groups.keys()) {yield flush(key);}
}
