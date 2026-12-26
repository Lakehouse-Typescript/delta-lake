import { DeltaError, requireDefined } from './errors.js';
import { dateFromEpochDays, normalizeValue, own } from './schema.js';
import type { DeltaField, DeltaSchema } from './schema.js';
import type { Predicate } from './predicate.js';
import { sqlColumn } from './sql-values.js';
import type { SqlColumn, SqlValue } from './sql-values.js';

type SqlComparison = 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte';
type SqlPredicateLiteral = string | number | bigint | boolean;

export type SqlScanPredicate =
  | { readonly op: 'runtime'; readonly evaluate: (row: unknown) => boolean }
  | { readonly op: 'and'; readonly predicates: readonly SqlScanPredicate[] }
  | { readonly op: 'or'; readonly predicates: readonly SqlScanPredicate[] }
  | { readonly op: SqlComparison; readonly column: readonly string[]; readonly value: SqlPredicateLiteral }
  | { readonly op: 'in'; readonly column: readonly string[]; readonly values: readonly SqlPredicateLiteral[] }
  | { readonly op: 'is-null'; readonly column: readonly string[] }
  | { readonly op: 'not-null'; readonly column: readonly string[] };

interface DeltaSqlTable {
  readonly schema: DeltaSchema;
  scan(options: {
    readonly columns?: readonly string[];
    readonly where?: unknown;
    readonly signal?: AbortSignal;
  }): AsyncIterable<object, unknown, unknown>;
  scanColumnar?(options: {
    readonly columns?: readonly string[];
    readonly where?: unknown;
    readonly signal?: AbortSignal;
    readonly batchSize?: number;
  }): AsyncIterable<{ readonly rowCount: number; readonly columns: object }, unknown, unknown>;
}

export interface SqlBatch {
  readonly rowCount: number;
  readonly vectors: readonly { get(index: number): SqlValue }[];
}

export interface DeltaSqlSource {
  readonly columns: readonly SqlColumn[];
  /** Delta can apply supported predicates; SQL retains the final filter. */
  readonly supportsPredicatePushdown: true;
  readonly exactColumnPredicates: false;
  scan(request: {
    readonly columns: readonly { readonly name: string }[];
    readonly where?: SqlScanPredicate | undefined;
    readonly signal?: AbortSignal | undefined;
  }): AsyncGenerator<SqlBatch, void, unknown>;
}

export interface DeltaSqlSourceOptions {
  /** Maximum rows per batch, defaulting to 4,096. */
  readonly batchSize?: number;
}

function batch(rowCount: number, columns: readonly SqlValue[][]): SqlBatch {
  return {
    rowCount,
    vectors: columns.map((values) => ({
      get(index) {
        const value = values[index];
        if (value === undefined) {
          throw new DeltaError('INVALID_ARGUMENT', 'SQL batch row index is out of range');
        }
        return value;
      },
    })),
  };
}

function isVector(value: unknown): value is ArrayLike<unknown> {
  return typeof value === 'object' && value !== null && 'length' in value && typeof value.length === 'number';
}

type SqlField = {
  readonly field: DeltaField;
  readonly column: SqlColumn;
  readonly convert: (value: unknown) => SqlValue;
};

function predicateValue(
  field: SqlField,
  value: SqlPredicateLiteral,
): unknown | undefined {
  const { type } = field.field;
  if (
    typeof type !== 'string' ||
    type === 'float' || type === 'double' || type === 'binary' ||
    type === 'variant' || type === 'void' ||
    type === 'string' && field.column.icebergType === 'uuid'
  ) {
    return;
  }
  try {
    const normalized = type === 'date' && typeof value === 'number'
      ? dateFromEpochDays(value)
      : value;
    return normalizeValue(normalized, type, false);
  } catch {
    return;
  }
}

function deltaPredicate(
  predicate: SqlScanPredicate,
  fields: ReadonlyMap<string, SqlField>,
): Predicate | undefined {
  if (predicate.op === 'runtime') {
    return;
  }
  if (predicate.op === 'and') {
    // Supported conjuncts narrow the scan safely; SQL checks the full filter.
    const predicates = predicate.predicates.flatMap((child) => {
      const translated = deltaPredicate(child, fields);
      return translated ? [translated] : [];
    });
    if (predicates.length === 1) {
      return predicates[0];
    }
    return predicates.length > 1 ? { op: 'and', predicates } : undefined;
  }
  if (predicate.op === 'or') {
    // Dropping an OR branch could lose matching rows, so require every branch.
    const predicates = predicate.predicates.map((child) =>
      deltaPredicate(child, fields)
    );
    if (predicates.some((child) => child === undefined)) {
      return;
    }
    const translated = predicates.filter(
      (child): child is Predicate => child !== undefined,
    );
    if (translated.length === 1) {
      return translated[0];
    }
    return translated.length > 1
      ? { op: 'or', predicates: translated }
      : undefined;
  }

  if (predicate.column.length !== 1) {
    return;
  }
  const name = predicate.column[0];
  if (name === undefined) {
    return;
  }
  const field = fields.get(name);
  if (!field || typeof field.field.type !== 'string') {
    return;
  }
  if (predicate.op === 'is-null' || predicate.op === 'not-null') {
    return { op: predicate.op, column: name };
  }
  if (predicate.op === 'in') {
    const values = predicate.values.map((value) => predicateValue(field, value));
    if (values.some((value) => value === undefined)) {
      return;
    }
    return { op: 'in', column: name, values };
  }
  if (
    field.field.type === 'boolean' &&
    predicate.op !== 'eq' && predicate.op !== 'neq'
  ) {
    return;
  }
  const value = predicateValue(field, predicate.value);
  if (value === undefined) {
    return;
  }
  return { op: predicate.op, column: name, value };
}

/** Adapt a Delta snapshot for read-only use with either embedded SQL engine. */
export function deltaSource(
  table: DeltaSqlTable,
  { batchSize = 4_096 }: DeltaSqlSourceOptions = {},
): DeltaSqlSource {
  if (!Number.isSafeInteger(batchSize) || batchSize < 1) {
    throw new DeltaError('INVALID_ARGUMENT', 'SQL batch size must be a positive integer');
  }
  const fields = table.schema.fields.map((field) => ({
    field,
    ...sqlColumn(field),
  }));
  const byName = new Map(fields.map((field) => [field.column.name, field]));
  return {
    columns: fields.map(({ column }) => column),
    supportsPredicatePushdown: true,
    exactColumnPredicates: false,
    async *scan({ columns, where, signal }): AsyncGenerator<SqlBatch, void, unknown> {
      signal?.throwIfAborted();
      const projected = columns.map(({ name }) => {
        const field = byName.get(name);
        if (!field) {
          throw new DeltaError('INVALID_ARGUMENT', `Unknown Delta SQL column ${name}`);
        }
        return field;
      });
      const selected = projected.map(({ column }) => column.name);
      const filter = where && deltaPredicate(where, byName);
      if (table.scanColumnar) {
        for await (const input of table.scanColumnar({
          columns: selected, batchSize, ...(filter && { where: filter }), ...(signal && { signal }),
        })) {
          signal?.throwIfAborted();
          const values = projected.map(({ column, convert }) => {
            const vector = own(input.columns, column.name);
            if (!isVector(vector) || vector.length !== input.rowCount) {
              throw new DeltaError('CORRUPT_DATA', `Invalid Delta column vector ${column.name}`);
            }
            return { get(index: number) {
              if (!Number.isInteger(index) || index < 0 || index >= input.rowCount) {
                throw new DeltaError('INVALID_ARGUMENT', 'SQL batch row index is out of range');
              }
              return convert(vector[index]);
            } };
          });
          yield { rowCount: input.rowCount, vectors: values };
        }
        return;
      }
      let values: SqlValue[][] = projected.map(() => []);
      let rowCount = 0;
      for await (const row of table.scan({
        columns: selected,
        ...(filter && { where: filter }),
        ...(signal && { signal }),
      })) {
        signal?.throwIfAborted();
        projected.forEach(({ column, convert }, index) => {
          requireDefined(values[index]).push(convert(own(row, column.name)));
        });
        rowCount++;
        if (rowCount === batchSize) {
          yield batch(rowCount, values);
          values = projected.map(() => []);
          rowCount = 0;
        }
      }
      if (rowCount > 0) {
        signal?.throwIfAborted();
        yield batch(rowCount, values);
      }
    },
  };
}

export { writableDeltaSource } from './sql-write.js';
