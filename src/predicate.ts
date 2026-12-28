import { DeltaError, requireDefined } from './errors.js';
import { dateToEpochDays, decimalType, decimalUnscaled, normalizeValue, parsePartition } from './schema.js';
import type { DeltaField, DeltaSchema, Row } from './schema.js';
import { physicalName } from './protocol.js';
import type { AddFile, ColumnMappingMode } from './protocol.js';
import { columnStatistics } from './statistics.js';
import type { ColumnStatistics } from './statistics.js';
import { compareBytes, compareUtf8, utf8Value } from './byte-order.js';

type Comparison = 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte';

export type RowPredicate<RowType extends object = Row> = (row: Readonly<RowType>) => boolean;

type ColumnName<RowType extends object> = Extract<keyof RowType, string>;

type ColumnCondition<RowType extends object> = {
  [Column in ColumnName<RowType>]: { readonly column: Column } & (
    | { readonly op: Comparison; readonly value: unknown }
    | { readonly op: 'in'; readonly values: readonly unknown[] }
    | { readonly op: 'starts-with' | 'not-starts-with'; readonly value: string }
    | { readonly op: 'is-null' | 'not-null' | 'is-nan' | 'not-nan' }
  )
}[ColumnName<RowType>];

/** A predicate on top-level scalar Delta columns using SQL null semantics. */
export type Predicate<RowType extends object = Row> =
  | { readonly op: 'and' | 'or'; readonly predicates: readonly Predicate<RowType>[] }
  | { readonly op: 'not'; readonly predicate: Predicate<RowType> }
  | ColumnCondition<RowType>;

export type RowFilter<RowType extends object = Row> = RowPredicate<RowType> | Predicate<RowType> | string;

type Match = boolean | null;
type ValueFor = (field: DeltaField) => unknown;
type Evaluate = (valueFor: ValueFor) => Match;
type ColumnReader = (index: number) => unknown;
type ColumnReaders = (field: DeltaField) => ColumnReader;
type ColumnPredicate = (index: number) => Match;
type PossibleMatches = number;
type StatisticsFor = (field: DeltaField) => ColumnStatistics | undefined;
type MatchRange = (stats: ColumnStatistics) => PossibleMatches;
interface Evaluation {
  readonly evaluate: Evaluate;
  bindColumns(readers: ColumnReaders): ColumnPredicate;
  possible(valueFor: ValueFor, statsFor: StatisticsFor): PossibleMatches;
}

type FieldPredicate = Extract<Predicate, { readonly column: string }>;

const TRUE = 1;
const FALSE = 2;
const UNKNOWN = 4;
const ANY = TRUE | FALSE | UNKNOWN;

function matchBit(value: Match): PossibleMatches {
  if (value === true) {return TRUE;}
  if (value === false) {return FALSE;}
  return UNKNOWN;
}

function combine(left: PossibleMatches, right: PossibleMatches, identity: number, decisive: number): PossibleMatches {
  let result = (left & right & identity) | ((left | right) & decisive);
  if ((left & UNKNOWN && right & (identity | UNKNOWN)) || (right & UNKNOWN && left & (identity | UNKNOWN))) {
    result |= UNKNOWN;
  }
  return result;
}

function compare(left: unknown, right: unknown): number {
  if (left === right) {return 0;}
  if (left instanceof Uint8Array && right instanceof Uint8Array) {return compareBytes(left, right);}
  if (typeof left === 'string' && typeof right === 'string') {
    return compareUtf8(left, right);
  }
  if (typeof left === 'number' && typeof right === 'number') {
    if (Number.isNaN(left)) {return Number.isNaN(right) ? 0 : 1;}
    if (Number.isNaN(right)) {return -1;}
    return left < right ? -1 : 1;
  }
  if (typeof left === 'bigint' && typeof right === 'bigint') {return left < right ? -1 : 1;}
  if (typeof left === 'boolean' && typeof right === 'boolean') {return Number(left) - Number(right);}
  throw new DeltaError('INVALID_ARGUMENT', 'Incompatible Delta predicate values');
}

function compareResult(order: number, op: Comparison): boolean {
  switch (op) {
    case 'eq': return order === 0;
    case 'neq': return order !== 0;
    case 'lt': return order < 0;
    case 'lte': return order <= 0;
    case 'gt': return order > 0;
    case 'gte': return order >= 0;
  }
}

function comparisonRange({ minimum, maximum }: ColumnStatistics, literal: unknown, op: Comparison): PossibleMatches {
  if (literal === null) {return UNKNOWN;}
  const low = minimum === undefined ? -Infinity : compare(minimum, literal);
  const high = maximum === undefined ? Infinity : compare(maximum, literal);
  if (op === 'eq' || op === 'neq') {
    const equal = low <= 0 && high >= 0;
    const different = low < 0 || high > 0;
    return op === 'eq' ? possibilities(equal, different) : possibilities(different, equal);
  }
  if (op === 'lt' || op === 'lte') {return possibilities(compareResult(low, op), !compareResult(high, op));}
  return possibilities(compareResult(high, op), !compareResult(low, op));
}

function possibilities(canMatch: boolean, canFail: boolean): PossibleMatches {
  return (canMatch ? TRUE : 0) | (canFail ? FALSE : 0);
}

function prefixRange(prefix: string, positive: boolean): MatchRange {
  const hit = positive ? TRUE : FALSE;
  const miss = positive ? FALSE : TRUE;
  if (!prefix.length) {return () => hit;}
  // startsWith compares UTF-16 code units. A lone high surrogate can match
  // part of a code point, so it cannot be ordered against UTF-8 bounds.
  const unpaired = /[\uD800-\uDFFF]/u;
  if (unpaired.test(prefix)) {return () => TRUE | FALSE;}
  return ({ minimum, maximum }) => {
    const low = typeof minimum === 'string' && !unpaired.test(minimum) ? minimum : undefined;
    const high = typeof maximum === 'string' && !unpaired.test(maximum) ? maximum : undefined;
    // All strings with the prefix form one contiguous interval in UTF-8 order.
    if (high !== undefined && compareUtf8(high, prefix) < 0) {return miss;}
    if (low?.startsWith(prefix)) {
      if (high?.startsWith(prefix)) {return hit;}
    } else if (low !== undefined && compareUtf8(low, prefix) > 0) {return miss;}
    return TRUE | FALSE;
  };
}

function membershipRange(values: readonly unknown[], containsNull: boolean): MatchRange {
  const sorted = [...new Set(values.filter((value) => value !== null))].sort(compare);
  const miss = containsNull ? UNKNOWN : FALSE;
  return ({ minimum, maximum }) => {
    let start = 0;
    if (minimum !== undefined) {
      let end = sorted.length;
      while (start < end) {
        const middle = start + ((end - start) >>> 1);
        if (compare(requireDefined(sorted[middle]), minimum) < 0) {start = middle + 1;}
        else {end = middle;}
      }
    }
    const first = sorted[start];
    if (first === undefined || maximum !== undefined && compare(first, maximum) > 0) {return miss;}
    return minimum !== undefined && maximum !== undefined && compare(first, minimum) === 0 && compare(first, maximum) === 0
      ? TRUE : TRUE | miss;
  };
}

function checkTerms<T>(terms: readonly ((context: T) => Match)[], identity: boolean): (context: T) => Match {
  return (context) => {
    let result: Match = identity;
    for (const check of terms) {
      const match = check(context);
      if (match === !identity) {return match;}
      if (match === null) {result = null;}
    }
    return result;
  };
}

function negate<T>(check: (context: T) => Match): (context: T) => Match {
  return (context) => {
    const match = check(context);
    return match === null ? null : !match;
  };
}

function comparableValue(type: string): (value: unknown) => unknown {
  const decimal = decimalType(type);
  return (value) => {
    if (decimal) {return decimalUnscaled(value, decimal.precision, decimal.scale);}
    if (type === 'date') {
      if (typeof value !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a string for a Delta date predicate');}
      return dateToEpochDays(value);
    }
    return value;
  };
}

function fieldTest(
  field: DeltaField, match: (value: unknown) => Match, range: MatchRange = () => TRUE | FALSE,
): Evaluation {
  return {
    evaluate: (get) => match(get(field)),
    bindColumns(readers) {
      const read = readers(field);
      return (index) => match(read(index));
    },
    possible(get, statsFor) {
      const value = get(field);
      if (value !== undefined) {return matchBit(match(value));}
      const stats = statsFor(field);
      if (!stats) {return ANY;}
      return (stats.mayHaveNull ? matchBit(match(null)) : 0) | (stats.mayHaveValue ? range(stats) : 0);
    },
  };
}

function bindInPredicate(
  item: Extract<FieldPredicate, { readonly op: 'in' }>, type: string,
  comparable: (value: unknown) => unknown, literal: (value: unknown) => unknown, field: DeltaField,
): Evaluation {
  if (!Array.isArray(item.values)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected an array of Delta predicate values');}
  const values = Array.from(item.values, literal);
  const containsNull = values.includes(null);
  const memberValue = (value: unknown) => type === 'string' && typeof value === 'string' ? utf8Value(value) : value;
  const members = type === 'binary' ? undefined : new Set(values.map(memberValue));
  const sortedRange = values.length >= 16 && type !== 'binary' ? membershipRange(values, containsNull) : undefined;
  return fieldTest(field, (value) => {
    if (value === null) {return null;}
    const left = comparable(value);
    const matches = members?.has(memberValue(left)) ?? values.some((right) => right !== null && compare(left, right) === 0);
    if (matches) {return true;}
    return containsNull ? null : false;
  }, sortedRange ?? ((stats) => {
    let result = containsNull ? UNKNOWN : FALSE;
    for (const value of values) {
      if (value === null) {continue;}
      const match = comparisonRange(stats, value, 'eq');
      if (match === TRUE) {return TRUE;}
      result |= match & TRUE;
    }
    return result;
  }));
}

function bindFieldPredicate(
  item: FieldPredicate, field: DeltaField, fields: Set<DeltaField>, valueFields: Set<DeltaField>,
): Evaluation {
  const { type } = field;
  if (typeof type !== 'string') {throw new DeltaError('INVALID_ARGUMENT', `Delta predicate requires a scalar column: ${field.name}`);}
  if (type === 'variant' && item.op !== 'is-null' && item.op !== 'not-null') {
    throw new DeltaError('UNSUPPORTED_FEATURE', `Delta Variant columns support only null predicates: ${field.name}`);
  }
  fields.add(field);
  if (item.op !== 'is-null' && item.op !== 'not-null') {valueFields.add(field);}
  const comparable = comparableValue(type);
  const timestamp = type === 'timestamp' || type === 'timestamp_ntz';
  const literal = (value: unknown) => {
    if (value === null) {return null;}
    const input = timestamp && typeof value === 'number' && Number.isSafeInteger(value) ? BigInt(value) : value;
    return comparable(normalizeValue(input, type, false));
  };
  switch (item.op) {
    case 'is-null': return fieldTest(field, (value) => value === null, () => FALSE);
    case 'not-null': return fieldTest(field, (value) => value !== null, () => TRUE);
    case 'is-nan': case 'not-nan': {
      if (type !== 'float' && type !== 'double') {throw new DeltaError('INVALID_ARGUMENT', `Expected a floating-point column: ${field.name}`);}
      const isNaN = item.op === 'is-nan';
      return fieldTest(field, (value) => value === null ? !isNaN : Number.isNaN(value) === isNaN);
    }
    case 'starts-with': case 'not-starts-with': {
      if (type !== 'string' || typeof item.value !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a string prefix and column');}
      const prefix = item.value;
      const positive = item.op === 'starts-with';
      return fieldTest(field, (value) => {
        if (value === null) {return null;}
        if (typeof value !== 'string') {throw new DeltaError('INVALID_METADATA', 'Expected a string value for a Delta prefix predicate');}
        return value.startsWith(prefix) === positive;
      }, prefixRange(prefix, positive));
    }
    case 'in': return bindInPredicate(item, type, comparable, literal, field);
    case 'eq': case 'neq': case 'lt': case 'lte': case 'gt': case 'gte': {
      const right = literal(item.value);
      const { op } = item;
      return fieldTest(field, (value) => value === null || right === null ? null : compareResult(compare(comparable(value), right), op),
        (stats) => comparisonRange(stats, right, op));
    }
    default: throw new DeltaError('INVALID_ARGUMENT', 'Unknown Delta predicate operator');
  }
}

// Bind references and literals once, like the Iceberg TypeScript scan planner.
export function bindPredicate<RowType extends object = Row>(predicate: Predicate<RowType>, schema: DeltaSchema): {
  readonly fields: ReadonlySet<DeltaField>;
  readonly valueFields: ReadonlySet<DeltaField>;
  readonly evaluate: Evaluate;
  bindColumns(readers: ColumnReaders): ColumnPredicate;
  mayMatch(statsFor: StatisticsFor): boolean;
  forFile(file: AddFile, partitions: ReadonlySet<string>, mode: ColumnMappingMode): boolean | undefined;
} {
  const fields = new Set<DeltaField>();
  const valueFields = new Set<DeltaField>();
  const byName = new Map(schema.fields.map((field) => [field.name, field]));
  const bind = (item: Predicate): Evaluation => {
    if (!item || typeof item !== 'object' || Array.isArray(item)) {
      throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta predicate');
    }
    if (item.op === 'and' || item.op === 'or') {
      if (!Array.isArray(item.predicates)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected an array of Delta predicates');}
      const children = Array.from(item.predicates, bind);
      const identity = item.op === 'and';
      const neutral = identity ? TRUE : FALSE;
      const decisive = identity ? FALSE : TRUE;
      return {
        evaluate: checkTerms(children.map(({ evaluate }) => evaluate), identity),
        bindColumns: (readers) => checkTerms(children.map((child) => child.bindColumns(readers)), identity),
        possible(get, statsFor) {
          let result = neutral;
          for (const child of children) {
            result = combine(result, child.possible(get, statsFor), neutral, decisive);
            if (result === decisive) {break;}
          }
          return result;
        },
      };
    }
    if (item.op === 'not') {
      const child = bind(item.predicate);
      return {
        evaluate: negate(child.evaluate),
        bindColumns: (readers) => negate(child.bindColumns(readers)),
        possible(get, statsFor) {
          const matches = child.possible(get, statsFor);
          return ((matches & TRUE) << 1) | ((matches & FALSE) >> 1) | (matches & UNKNOWN);
        },
      };
    }
    if (!('column' in item)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta predicate');}
    const field = byName.get(item.column);
    if (!field) {throw new DeltaError('INVALID_ARGUMENT', `Unknown Delta column: ${item.column}`);}
    return bindFieldPredicate(item, field, fields, valueFields);
  };
  const bound = bind(predicate);
  return {
    fields,
    valueFields,
    evaluate: bound.evaluate,
    bindColumns: bound.bindColumns,
    mayMatch(statsFor) {
      return (bound.possible(() => undefined, statsFor) & TRUE) !== 0;
    },
    forFile(file, partitions, mode) {
      const matches = bound.possible((field) => {
        if (!partitions.has(field.name)) {return;}
        const name = physicalName(field, mode);
        if (!Object.hasOwn(file.partitionValues, name)) {return;}
        const value = file.partitionValues[name];
        if (value === undefined) {return;}
        return parsePartition(value, field);
      }, (field) => partitions.has(field.name) ? undefined : columnStatistics(file, field, mode));
      if (matches === TRUE) {return true;}
      if (!(matches & TRUE)) {return false;}
    },
  };
}
