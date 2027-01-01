import { variantDecode } from 'parquet-typescript/internal';
import { DeltaCommitConflictError, DeltaError, requireDefined } from './errors.js';
import { dateFromEpochDays, decimalString, integerKeyConverter, isNumberOrBigint, isRecord, own, VARIANT_NULL, type DeltaSchema, type Row } from './schema.js';
import { canAssignType } from './schema-compatibility.js';
import { mapFromPairs } from './map-entries.js';
import { membership } from './merge-join.js';
import { deltaSource, type DeltaSqlSourceOptions, type SqlScanPredicate } from './sql.js';
import { sqlColumn, type SqlValue } from './sql-values.js';
import type { DeltaTable } from './table.js';
import type { Predicate } from './predicate.js';
import type { StreamingBatch } from './streaming-batches.js';

type Values = readonly unknown[];
type Target = readonly SqlValue[];
type Patch = Readonly<Record<string, unknown>>;
type Action = { type: 'delete' } | { type: 'update'; values: Patch };
interface Controls {
  readonly signal?: AbortSignal | undefined;
  readonly branch?: string | undefined;
}
interface Insert extends Controls {
  readonly columns: readonly { name: string }[];
  readonly sourceColumns?: readonly { type: string }[] | undefined;
  readonly rows: AsyncIterable<Values, unknown, unknown>;
  readonly columnBatches?: () => AsyncIterable<{
    rowCount: number; vectors: readonly { get(index: number): unknown }[];
  }, unknown, unknown>;
  readonly overwriteByRowFilter?: unknown;
}
interface Merge<Source extends Values> extends Controls {
  type: 'merge';
  rows: AsyncIterable<Source, unknown, unknown>;
  keys: readonly { column: string; evaluate(row: Source): unknown; sourceType: string; nullsMatch?: boolean }[];
  onMatch?: (target: Target, source: Source) => boolean;
  matched?: (target: Target, source: Source) => Action | undefined;
  bySource?: (target: Target) => Action | undefined;
  byTarget?: (source: Source) => Patch | undefined;
  whenMatchedIsUnconditionalDelete?: boolean;
}
type Mutation<Source extends Values> = Merge<Source> | (Controls & {
  where: SqlScanPredicate;
  bind?: (signal?: AbortSignal) => Promise<void>;
} & ({ type: 'delete'; prepare?: unknown } | { type: 'update'; update(row: Target): Patch }));

function invalid(message: string): never {throw new DeltaError('INVALID_OPERATION', message);}

function native(value: unknown): unknown {
  if (value === null || typeof value !== 'object') {return value;}
  if (isRecord(value)) {
    const { kind, coefficient, scale, day, bytes, epochNanoseconds, fields, elements, entries } = value;
    if (kind === 'date' && typeof day === 'number') {return dateFromEpochDays(day);}
    if (kind === 'decimal' && typeof coefficient === 'bigint' && typeof scale === 'number') {return decimalString(coefficient, scale);}
    if (kind === 'binary' && bytes instanceof Uint8Array) {return new Uint8Array(bytes);}
    if (kind === 'timestamp' && typeof epochNanoseconds === 'bigint') {
      if (epochNanoseconds % 1000n) {invalid('Delta timestamps require microsecond precision');}
      return epochNanoseconds / 1000n;
    }
    if (kind === 'variant' && value.metadata instanceof Uint8Array && value.value instanceof Uint8Array) {
      const decoded = variantDecode.decodeVariant({metadata: value.metadata, value: value.value});
      return decoded === null ? VARIANT_NULL : decoded;
    }
    if (kind === 'struct' && isRecord(fields)) {return patch(fields);}
    if (kind === 'list' && Array.isArray(elements)) {return Array.from<unknown>(elements).map(native);}
    if (kind === 'map' && Array.isArray(entries)) {
      return mapFromPairs(Array.from<unknown>(entries).map(pair => {
        if (!Array.isArray(pair) || pair.length !== 2) {invalid('Invalid SQL map entry');}
        const [key, item] = Array.from<unknown>(pair);
        return [native(key), native(item)];
      }));
    }
  }
  invalid('Unsupported Delta SQL value');
}

function patch(values: Patch): Row {
  return Object.fromEntries(Object.entries(values).map(([name, value]) => [name, native(value)]));
}

function predicate(where: SqlScanPredicate, dates: Set<string>): Predicate {
  if ('predicates' in where) {return {op: where.op, predicates: where.predicates.map(child => predicate(child, dates))};}
  if (where.op === 'runtime' || where.column.length !== 1) {invalid('A top-level Delta predicate is required');}
  const column = requireDefined(where.column[0]);
  const convert = (value: unknown) => dates.has(column) && typeof value === 'number' ? dateFromEpochDays(value) : value;
  if (where.op === 'in') {return {op: where.op, column, values: where.values.map(convert)};}
  if ('value' in where) {return {op: where.op, column, value: convert(where.value)};}
  return {op: where.op, column};
}

function validateInsert(table: DeltaTable, request: Insert) {
  const fields = new Map(table.schema.fields.map(field => [field.name, field]));
  if (request.sourceColumns && request.sourceColumns.length !== request.columns.length) {
    invalid('Delta SQL column count mismatch');
  }
  request.columns.forEach(({name}, i) => {
    const field = fields.get(name) ?? invalid('Unknown Delta SQL column: ' + name);
    const source = request.sourceColumns?.[i]?.type;
    if (!source || source === 'unknown') {return;}
    const target = sqlColumn(field).column.type;
    if (target === source || target === 'variant') {return;}
    if (source === 'integer' && (target === 'bigint' || target === 'double' || target === 'decimal')) {return;}
    if (source === 'bigint' && target === 'decimal') {return;}
    invalid('Incompatible Delta SQL column ' + name + ': ' + source + ' to ' + target);
  });
}

async function* batches(request: Insert, size: number): AsyncGenerator<StreamingBatch, void, unknown> {
  const names = request.columns.map(c => c.name);
  if (new Set(names).size !== names.length) {invalid('Duplicate Delta SQL column');}
  if (request.columnBatches) {
    for await (const {rowCount, vectors} of request.columnBatches()) {
      request.signal?.throwIfAborted();
      if (vectors.length !== names.length) {invalid('Delta SQL column count mismatch');}
      yield {rowCount, columns: Object.fromEntries(names.map((name, i) => [
        name, {length: rowCount, get: (row: number) => native(requireDefined(vectors[i]).get(row))},
      ]))};
    }
    return;
  }
  let columns = Object.fromEntries(names.map(name => [name, new Array<unknown>()]));
  let rowCount = 0;
  for await (const row of request.rows) {
    request.signal?.throwIfAborted();
    if (row.length !== names.length) {invalid('Delta SQL column count mismatch');}
    names.forEach((name, i) => requireDefined(columns[name]).push(native(row[i])));
    if (++rowCount === size) {
      yield {rowCount, columns};
      columns = Object.fromEntries(names.map(name => [name, new Array<unknown>()]));
      rowCount = 0;
    }
  }
  if (rowCount) {yield {rowCount, columns};}
}

function mergeKey<Source extends Values>(schema: DeltaSchema, keys: Merge<Source>['keys']) {
  for (const key of keys) {
    const type = schema.fields.find(field => field.name === key.column)?.type;
    if (!type) {continue;}
    if ((type === 'string' || type === 'boolean') && type === key.sourceType) {return key;}
    if (key.sourceType !== 'integer' && key.sourceType !== 'bigint') {continue;}
    const convert = integerKeyConverter(type);
    if (convert) {
      return {...key, evaluate(row: Source) {
        const value = key.evaluate(row);
        return isNumberOrBigint(value) ? convert(value) : value;
      }};
    }
  }
}

async function mergeRows<Source extends Values>(table: DeltaTable, request: Merge<Source>, convert: (row: Row) => Target) {
  const matches = request.onMatch ?? invalid('Delta SQL MERGE requires a bound ON expression');
  const {signal} = request;
  const source: Source[] = [];
  const seen = new Set<number>();
  const key = mergeKey(table.schema, request.keys);
  const index = new Map<unknown, number[]>();
  for await (const row of request.rows) {
    signal?.throwIfAborted();
    const value = key?.evaluate(row);
    const position = source.length;
    source.push(row);
    // Older callers omit nullsMatch. In that case onMatch decides null equality.
    if (key && (value === undefined || value === null && key.nullsMatch === false)) {continue;}
    let group = index.get(value);
    if (!group) {group = []; index.set(value, group);}
    group.push(position);
  }
  function select(row: Row) {
    const target = convert(row);
    let found = false;
    let selected: Action | undefined;
    for (const i of index.get(key && row[key.column]) ?? []) {
      const item = requireDefined(source[i]);
      if (!matches(target, item)) {continue;}
      seen.add(i);
      found = true;
      const action = request.matched?.(target, item);
      if (!action) {continue;}
      if (selected && !(request.whenMatchedIsUnconditionalDelete && selected.type === 'delete' && action.type === 'delete')) {
        invalid('Delta merge has multiple source rows modifying the same target row');
      }
      selected = action;
    }
    if (!found) {selected = request.bySource?.(target);}
    if (!selected) {return;}
    return selected.type === 'delete' ? null : patch(selected.values);
  }
  const inserts = () => source.flatMap((row, i) => {
    const values = seen.has(i) ? undefined : request.byTarget?.(row);
    return values ? [patch(values)] : [];
  });
  return table._mergeSql(source.length, {
    transform: select, inserts, modifiesTarget: Boolean(request.matched || request.bySource),
    hasBySource: Boolean(request.bySource),
    filePredicate: key && !request.bySource ? membership(key.column, index.keys()) : undefined,
  }, signal ? {signal} : {});
}

// SQL binds columns synchronously, before the selected Delta log can be loaded.
async function* historicalScan(
  table: DeltaTable, historical: DeltaTable, options: DeltaSqlSourceOptions,
  request: Parameters<ReturnType<typeof deltaSource>['scan']>[0],
) {
  const source = deltaSource(historical, options);
  const expected = table.metadata;
  const selected = historical.metadata;
  if (expected.id !== selected.id) {invalid('Delta table identity changed during time travel');}
  if (expected.schemaString === selected.schemaString) {
    yield* source.scan(request);
    return;
  }
  const current = new Map(table.schema.fields.map(field => [field.name, field]));
  const fields = historical.schema.fields;
  const byId = new Map(fields.map(field => [field.metadata['delta.columnMapping.id'], field]));
  const byName = new Map(fields.map(field => [field.name, field]));
  const columns: { name: string }[] = [];
  const indices = request.columns.map(({ name }) => {
    const field = current.get(name);
    if (!field) {invalid(`Unknown Delta SQL column ${name}`);}
    const id = field.metadata['delta.columnMapping.id'];
    const previous = id === undefined ? byName.get(name) : byId.get(id);
    if (!previous && field.nullable) {return -1;}
    if (!previous || !canAssignType(field.type, previous.type) || (!field.nullable && previous.nullable)) {
      invalid(`Incompatible historical Delta column ${name}`);
    }
    return columns.push({ name: previous.name }) - 1;
  });
  // SQL retains the final filter. A renamed or reused name cannot safely be pushed down.
  for await (const batch of source.scan({ columns, signal: request.signal })) {
    const missing = { get(index: number) {
      if (!Number.isInteger(index) || index < 0 || index >= batch.rowCount) {invalid('SQL batch row index is out of range');}
      return null;
    } };
    yield { rowCount: batch.rowCount, vectors: indices.map(i => i < 0 ? missing : requireDefined(batch.vectors[i])) };
  }
}

/** Register an evolving Delta table while each SQL statement reads one immutable snapshot. */
export function writableDeltaSource<Read extends object, Write extends object>(
  table: DeltaTable<Read, Write>, options: DeltaSqlSourceOptions = {},
) {
  const initial = table._sqlSnapshot();
  let current = initial;
  const snapshot = (table: DeltaTable) => ({
    ...deltaSource(table, options),
    atSnapshot(selection: {snapshotId?: number | bigint; asOf?: number | bigint | Date}) {
      const {snapshotId, asOf} = selection;
      if (snapshotId === undefined && asOf === undefined) {invalid('Specify a Delta version or timestamp');}
      const source = deltaSource(table, options);
      return { ...source, async *scan(request: Parameters<typeof source.scan>[0]) {
        request.signal?.throwIfAborted();
        const historical = snapshotId !== undefined ? await table.atVersion(snapshotId)
          : await table.atTimestamp(typeof asOf === 'bigint' ? Number(asOf) : requireDefined(asOf));
        yield* historicalScan(table, historical, options, request);
      }};
    },
  });
  let tail = Promise.resolve();
  function enqueue<T>(request: Controls, write: (table: DeltaTable) => Promise<T>) {
    const pending = tail.then(async () => {
      request.signal?.throwIfAborted();
      if (request.branch !== undefined) {invalid('Delta writes require the main table');}
      try {
        return await write(current);
      } catch (error) {
        if (error instanceof DeltaCommitConflictError) {
          // Refresh before releasing the queue, but never replay a consumed input.
          try {
            const next = await current.latest();
            const before = current.metadata;
            const after = next.metadata;
            // A dropped and re-added column can have the same name but a new physical ID.
            if (before.id === after.id && before.schemaString === after.schemaString) {
              current = next._sqlSnapshot();
            }
          } catch {
            // Preserve the original conflict if the snapshot cannot be refreshed.
          }
        }
        throw error;
      }
    });
    tail = pending.then(() => undefined, () => undefined);
    return pending;
  }
  function insert(request: Insert, overwrite: boolean) {
    return enqueue(request, async table => {
      if (overwrite && request.overwriteByRowFilter !== true) {invalid('Delta SQL overwrite requires a full table replacement');}
      validateInsert(table, request);
      let rowsWritten = 0n;
      async function* input() {
        for await (const batch of batches(request, options.batchSize ?? 4096)) {
          rowsWritten += BigInt(batch.rowCount);
          yield batch;
        }
      }
      const settings = request.signal ? {signal: request.signal} : {};
      current = overwrite ? await table.overwriteBatches(input(), settings) : await table.appendBatches(input(), settings);
      return {rowsWritten};
    });
  }
  return {
    ...snapshot(initial),
    snapshotForStatement: () => snapshot(current),
    get columns() {return deltaSource(current, options).columns;},
    scan: (request: Parameters<ReturnType<typeof deltaSource>['scan']>[0]) => deltaSource(current, options).scan(request),
    append: (request: Insert) => insert(request, false),
    replacePartitions: (request: Insert) => insert(request, true),
    mutate<Source extends Values>(request: Mutation<Source>) {
      return enqueue(request, async table => {
        const fields = table.schema.fields;
        const conversions = fields.map(field => ({name: field.name, convert: sqlColumn(field).convert}));
        const convert = (row: Readonly<Row>) => conversions.map(f => f.convert(own(row, f.name)));
        if (request.type === 'merge') {current = await mergeRows(table, request, convert);}
        else {
          if (request.type === 'delete' && request.prepare) {invalid('Delta DELETE requires a row-local condition');}
          await request.bind?.(request.signal);
          const condition = request.where;
          const dates = new Set(fields.filter(f => f.type === 'date').map(f => f.name));
          const where = condition.op === 'runtime' ? (row: Readonly<Row>) => condition.evaluate(convert(row)) : predicate(condition, dates);
          const settings = {where, ...(request.signal && {signal: request.signal})};
          current = request.type === 'delete' ? await table.delete(settings)
            : await table.update({...settings, values: row => patch(request.update(convert(row)))});
        }
        const metrics = current.version === table.version ? undefined : await current.operationMetrics();
        return {rowsAffected: BigInt((metrics?.updatedRows ?? 0) + (metrics?.deletedRows ?? 0) + (metrics?.insertedRows ?? 0))};
      });
    },
  };
}
