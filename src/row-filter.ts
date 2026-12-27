import { DeltaError } from './errors.js';
import { compile } from './expression-parser.js';
import type { Expression } from './expression-operators.js';
import { bindPredicate } from './predicate.js';
import type { Predicate, RowFilter, RowPredicate } from './predicate.js';
import { own } from './schema.js';
import type { DeltaField, DeltaSchema, Row } from './schema.js';
import { copyCallbackRow } from './variant.js';

type BoundPredicate = ReturnType<typeof bindPredicate>;

export interface RowFilterBinding<RowType extends object = Row> {
  readonly bound: BoundPredicate | undefined;
  readonly callback: RowPredicate<RowType> | undefined;
  readonly matches: RowPredicate<RowType> | undefined;
  readonly references: ReadonlySet<string> | undefined;
}

/** @internal */
export interface RowScanFilter {
  readonly projection: Set<DeltaField>;
  readonly nullOnly: Set<DeltaField>;
  readonly nullColumn: string | undefined;
  readonly bindColumns: BoundPredicate['bindColumns'];
  readonly mayMatch?: BoundPredicate['mayMatch'];
}

/** @internal */
export interface RowFilterScanPlan<RowType extends object = Row> {
  readonly callback: RowPredicate<RowType> | undefined;
  readonly bound: BoundPredicate | undefined;
  readonly filteredFields: readonly DeltaField[];
  readonly filter: RowScanFilter | undefined;
}

export function requireSynchronous(value: unknown, context: string): void {
  if (typeof value === 'object' && value !== null && 'then' in value && typeof value.then === 'function') {
    // Observe rejections even though the calling operation fails synchronously.
    void Promise.resolve(value).catch(() => {});
    throw new DeltaError('INVALID_ARGUMENT', `Expected synchronous Delta ${context}`);
  }
}

export function bindRowFilter<RowType extends object = Row>(
  filter: RowFilter<RowType> | undefined,
  schema: DeltaSchema,
  context: string,
  timeZone = 'UTC',
): RowFilterBinding<RowType> {
  if (filter === undefined) {
    return { bound: undefined, callback: undefined, matches: undefined, references: undefined };
  }
  if (typeof filter === 'function') {
    const callback: RowPredicate<RowType> = (row) => {
      const result: unknown = filter(copyCallbackRow(row));
      if (typeof result === 'boolean') {return result;}
      requireSynchronous(result, context);
      throw new DeltaError('INVALID_ARGUMENT', `Expected Delta ${context} to return a boolean`);
    };
    return { bound: undefined, callback, matches: callback, references: undefined };
  }

  let predicate: Predicate | undefined;
  let expression: Expression | undefined;
  let callback: RowPredicate<RowType> | undefined;
  let references: ReadonlySet<string> | undefined;
  if (typeof filter === 'string') {
    const compiled = compile(filter, schema, context, timeZone);
    expression = compiled.expression;
    if (expression.type !== 'boolean' && expression.type !== 'null') {
      throw new DeltaError('INVALID_ARGUMENT', 'Expected a Boolean SQL filter');
    }
    references = compiled.references;
    predicate = compiled.pruningPredicate;
    if (!compiled.predicate) {
      callback = sqlCallback(expression);
    }
  } else {
    predicate = filter;
  }

  let bound: BoundPredicate | undefined;
  if (predicate !== undefined) {
    try {
      bound = bindPredicate(predicate, schema);
    } catch (error) {
      if (typeof filter !== 'string') {throw error;}
      callback ??= sqlCallback(requireExpression(expression));
    }
  }
  if (typeof filter === 'string' && !bound && !callback) {
    callback = sqlCallback(requireExpression(expression));
  }

  const matches: RowPredicate<RowType> = callback ?? (row => bound?.evaluate((field) => own(row, field.name)) === true);
  return { bound, callback, matches, references };
}

/** @internal */
export function prepareRowFilterScan<RowType extends object = Row>(
  where: RowFilter<RowType> | undefined,
  schema: DeltaSchema,
  projectedFields: readonly DeltaField[],
  context: string,
  timeZone = 'UTC',
): RowFilterScanPlan<RowType> {
  const { callback, bound, references } = bindRowFilter(where, schema, context, timeZone);
  let filteredFields: readonly DeltaField[];
  if (callback) {
    filteredFields = references
      ? [...new Set([...projectedFields, ...schema.fields.filter(({ name }) => references.has(name))])]
      : schema.fields;
  } else if (bound) {
    filteredFields = [...new Set([...projectedFields, ...bound.fields])];
  } else {
    filteredFields = projectedFields;
  }
  const filter = bound && !callback ? {
    projection: new Set(projectedFields),
    nullOnly: new Set([...bound.fields].filter((field) => !bound.valueFields.has(field) && !projectedFields.includes(field))),
    nullColumn: typeof where === 'object' && where?.op === 'is-null' ? where.column : undefined,
    bindColumns: bound.bindColumns,
    mayMatch: bound.mayMatch,
  } : undefined;
  return { callback, bound, filteredFields, filter };
}

function requireExpression(expression: Expression | undefined): Expression {
  if (!expression) {throw new DeltaError('INVALID_OPERATION', 'A compiled SQL filter expression is missing');}
  return expression;
}

function sqlCallback<RowType extends object>(expression: Expression): RowPredicate<RowType> {
  return (row) => expression.read(row) === true;
}
