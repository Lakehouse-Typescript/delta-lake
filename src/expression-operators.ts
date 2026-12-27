import { DeltaError, requireDefined } from './errors.js';
import { dateToEpochDays, decimalType, decimalUnscaled, integerKeyConverter, isNumberOrBigint, normalizeValue, VARIANT_NULL } from './schema.js';
import type { DeltaType, Row } from './schema.js';
import { compareUtf8, utf8Value } from './byte-order.js';
import type { Predicate } from './predicate.js';

export type SqlValue = string | number | bigint | boolean | null | typeof VARIANT_NULL;

function isSqlValue(value: unknown): value is SqlValue {
  return value === null || value === VARIANT_NULL || typeof value === 'string'
    || isNumberOrBigint(value) || typeof value === 'boolean';
}

export function sqlValue(value: unknown): SqlValue {
  if (!isSqlValue(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a scalar SQL value');}
  return value;
}

export function sqlType(type: DeltaType): string {
  if (typeof type !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a scalar Delta type');}
  return type;
}

function sqlInteger(value: SqlValue): number | bigint {
  if (!isNumberOrBigint(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a SQL integer value');}
  return value;
}

function sqlString(value: SqlValue): string {
  if (typeof value !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a SQL string value');}
  return value;
}

export function sqlBigint(value: SqlValue): bigint {
  if (typeof value !== 'bigint') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a SQL long value');}
  return value;
}

function sqlNumber(value: SqlValue): number {
  if (typeof value !== 'number') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a SQL numeric value');}
  return value;
}

export interface JoinKey {
  readonly source: string;
  readonly target: string;
  readonly nullSafe: boolean;
  readonly convertSource?: (value: number | bigint) => number | bigint | undefined;
}

export interface Expression {
  readonly type: string;
  readonly constant?: SqlValue;
  readonly column?: string;
  readonly sourceColumn?: string;
  readonly joinKeys?: readonly JoinKey[];
  readonly predicate?: Predicate;
  readonly pruningPredicate?: Predicate;
  readonly isNull?: (row: Readonly<Row>) => boolean;
  read(row: Readonly<Row>): SqlValue;
}

const integers = new Set(['byte', 'short', 'integer', 'long']);
export const approximate = new Set(['float', 'double']);
export const casts: Readonly<Record<string, string>> = {
  boolean: 'boolean', tinyint: 'byte', byte: 'byte', smallint: 'short', short: 'short',
  int: 'integer', integer: 'integer', bigint: 'long', long: 'long', float: 'float', real: 'float',
  double: 'double', string: 'string', date: 'date', timestamp: 'timestamp', timestamp_ntz: 'timestamp_ntz',
};

export function literal(value: SqlValue, type: string): Expression {
  return { type, constant: value, read: () => value };
}

function floatingLiteral(number: string, suffix: string | undefined): Expression {
  const value = suffix === 'f' ? Math.fround(Number(number)) : Number(number);
  if (!Number.isFinite(value)) {throw new DeltaError('INVALID_ARGUMENT', 'SQL floating literal is outside its supported range');}
  return literal(value, suffix === 'f' ? 'float' : 'double');
}

function integerLiteral(number: string, suffix: string | undefined): Expression | undefined {
  if (number.includes('.') || suffix === 'bd') {return;}
  const value = BigInt(number);
  if (value >= -2147483648n && value <= 2147483647n && suffix !== 'l') {return literal(Number(value), 'integer');}
  if (value >= -9223372036854775808n && value <= 9223372036854775807n) {return literal(value, 'long');}
  if (suffix === 'l') {throw new DeltaError('INVALID_ARGUMENT', 'SQL long literal is outside its supported range');}
}

function decimalLiteral(input: string): Expression {
  let number = input;
  if (number.startsWith('.')) {number = '0' + number;}
  if (number.startsWith('-.')) {number = '-0' + number.slice(1);}
  if (number.endsWith('.')) {number = number.slice(0, -1);}
  const [wholeValue, fraction = ''] = number.split('.');
  const whole = requireDefined(wholeValue);
  const precision = Math.max(1, whole.replace(/^-?0*/, '').length + fraction.length);
  if (precision > 38) {throw new DeltaError('INVALID_ARGUMENT', 'SQL decimal literal exceeds maximum precision');}
  return literal(number, `decimal(${precision},${fraction.length})`);
}

export function numericLiteral(text: string): Expression {
  const suffix = /bd$|[lfd]$/i.exec(text)?.[0].toLowerCase();
  const number = suffix ? text.slice(0, -suffix.length) : text;
  if (suffix === 'l' && !/^-?\d+$/.test(number) || suffix === 'bd' && /e/i.test(number)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Unsupported SQL numeric literal');
  }
  if (suffix === 'd' || suffix === 'f' || /e/i.test(number)) {
    return floatingLiteral(number, suffix);
  }
  return integerLiteral(number, suffix) ?? decimalLiteral(number);
}

function order<T extends number | bigint>(left: T, right: T): number {
  if (left < right) {return -1;}
  if (left > right) {return 1;}
  return 0;
}

export function numeric(type: string): boolean {
  return integers.has(type) || approximate.has(type) || decimalType(type) !== undefined;
}

function exactOperand(value: SqlValue, type: string, scale: number): bigint {
  const decimal = decimalType(type);
  const units = decimal ? decimalUnscaled(value, decimal.precision, decimal.scale) : BigInt(sqlInteger(value));
  return units * 10n ** BigInt(scale - (decimal?.scale ?? 0));
}

function asFloat(value: SqlValue): number {
  if (typeof value === 'number') {return value;}
  const number = Number(value);
  if (typeof value === 'bigint' && !Number.isSafeInteger(number)) {throw new DeltaError('INVALID_ARGUMENT', 'SQL comparison would lose integer precision');}
  return number;
}

export function coerceValue(value: SqlValue, type: string): SqlValue {
  if (value === null) {return null;}
  if (decimalType(type) && (typeof value === 'number' || typeof value === 'bigint')) {value = String(value);}
  if (integers.has(type) && typeof value === 'string' && /^-?\d+$/.test(value)) {value = BigInt(value);}
  if (integers.has(type) && type !== 'long' && typeof value === 'bigint') {value = Number(value);}
  if (approximate.has(type) && typeof value === 'string') {
    if (!/^[+-]?(?:(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?|infinity|nan)$/i.test(value)) {
      throw new DeltaError('INVALID_ARGUMENT', `Invalid SQL value for ${type}`);
    }
    const special = value.toLowerCase();
    if (special === 'infinity' || special === '+infinity') {value = Infinity;}
    else if (special === '-infinity') {value = -Infinity;}
    else {value = Number(value);}
  }
  if (approximate.has(type) && typeof value === 'bigint') {value = asFloat(value);}
  if ((type === 'timestamp' || type === 'timestamp_ntz') && typeof value === 'number' && Number.isSafeInteger(value)) {
    value = BigInt(value);
  }
  return sqlValue(normalizeValue(value, type, false));
}

function numericComparator(leftType: string, rightType: string): (a: SqlValue, b: SqlValue) => number {
  const leftDecimal = decimalType(leftType);
  const rightDecimal = decimalType(rightType);
  if (approximate.has(leftType) || approximate.has(rightType)) {
    if (leftDecimal || rightDecimal || leftType === 'double' || rightType === 'double'
      || integers.has(leftType) || integers.has(rightType)) {
      return (a, b) => compareFloatValues(Number(a), Number(b));
    }
    return (a, b) => compareFloatValues(singleFloat(a), singleFloat(b));
  }
  const scale = Math.max(leftDecimal?.scale ?? 0, rightDecimal?.scale ?? 0);
  return (a, b) => order(exactOperand(a, leftType, scale), exactOperand(b, rightType, scale));
}

function compareFloatValues(left: number, right: number): number {
  if (Number.isNaN(left)) {return Number.isNaN(right) ? 0 : 1;}
  return Number.isNaN(right) ? -1 : order(left, right);
}

function singleFloat(value: SqlValue): number {
  const number = asFloat(value);
  const single = Math.fround(number);
  if (Number.isFinite(number) && single !== number) {throw new DeltaError('INVALID_ARGUMENT', 'SQL comparison would lose floating-point precision');}
  return single;
}

function comparisonFor(leftType: string, rightType: string): (a: SqlValue, b: SqlValue) => number {
  if (leftType === 'null' || rightType === 'null') {return () => 0;}
  if (leftType === 'variant' || rightType === 'variant') {throw new DeltaError('UNSUPPORTED_FEATURE', 'Delta Variant values cannot be compared');}
  if (numeric(leftType) && numeric(rightType)) {return numericComparator(leftType, rightType);}
  if (leftType === 'string' && rightType === 'string') {
    return (a, b) => compareUtf8(sqlString(a), sqlString(b));
  }
  if ((leftType === 'date' && ['date', 'string'].includes(rightType)) || (leftType === 'string' && rightType === 'date')) {
    const date = (value: SqlValue) => dateToEpochDays(sqlString(coerceValue(value, 'date')));
    return (a, b) => order(date(a), date(b));
  }
  if (leftType === rightType && (leftType === 'timestamp' || leftType === 'timestamp_ntz')) {
    return (a, b) => order(sqlBigint(a), sqlBigint(b));
  }
  if (leftType === 'boolean' && rightType === 'boolean') {return (a, b) => Number(a) - Number(b);}
  throw new DeltaError('INVALID_ARGUMENT', `Incompatible SQL comparison types: ${leftType} and ${rightType}`);
}

function comparisonResult(result: number, operator: string): boolean {
  switch (operator) {
    case '=': case '==': case '<=>': return result === 0;
    case '!=': case '<>': return result !== 0;
    case '<': return result < 0;
    case '>': return result > 0;
    case '<=': return result <= 0;
    case '>=': return result >= 0;
    default: throw new SyntaxError('Unsupported SQL comparison');
  }
}

function comparisonPredicateValue(value: SqlValue, constantType: string, columnType: string): SqlValue | undefined {
  if (columnType === 'float' && constantType !== 'float') {return;}
  if (decimalType(columnType) !== undefined && approximate.has(constantType)) {return;}
  if (constantType === columnType) {return value;}
  if (!((numeric(constantType) && numeric(columnType)) || columnType === 'date' && constantType === 'string')) {return;}
  try {return coerceValue(value, columnType);}
  catch {return;}
}

function joinEquality(left: Expression, right: Expression, operator: string): JoinKey | undefined {
  if (left.type === 'null' || !['=', '==', '<=>'].includes(operator)) {return;}
  const [source, target] = left.sourceColumn === undefined ? [right, left] : [left, right];
  if (source.sourceColumn === undefined || target.column === undefined) {return;}
  const key = { source: source.sourceColumn, target: target.column, nullSafe: operator === '<=>' };
  if (source.type === target.type) {return key;}
  if (!integers.has(source.type)) {return;}
  const convertSource = integerKeyConverter(target.type);
  if (convertSource) {return { ...key, convertSource };}
}

export function bindCompare(left: Expression, right: Expression, operator: string): Expression {
  const compare = comparisonFor(left.type, right.type);
  const key = joinEquality(left, right, operator);
  let column = left.column;
  let reverse = false;
  let constantSide = right;
  if (column === undefined && right.column !== undefined && Object.hasOwn(left, 'constant')) {
    column = right.column;
    reverse = true;
    constantSide = left;
  }
  let predicate: Predicate | undefined;
  if (column !== undefined && Object.hasOwn(constantSide, 'constant')) {
    const value = sqlValue(constantSide.constant);
    const columnSide = reverse ? right : left;
    if (operator === '<=>') {
      if (value === null) {predicate = { op: 'is-null', column };}
    } else if (value !== null) {
      const predicateValue = comparisonPredicateValue(value, constantSide.type, columnSide.type);
      const operators: Readonly<Record<string, 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte'>> = {
        '=': 'eq', '==': 'eq', '!=': 'neq', '<>': 'neq', '<': 'lt', '<=': 'lte', '>': 'gt', '>=': 'gte',
      };
      let comparison = operators[operator];
      if (reverse && comparison) {
        const reversed: Readonly<Record<NonNullable<typeof comparison>, NonNullable<typeof comparison>>> = {
          eq: 'eq', neq: 'neq', lt: 'gt', lte: 'gte', gt: 'lt', gte: 'lte',
        };
        comparison = reversed[comparison];
      }
      if (comparison && predicateValue !== undefined) {predicate = { op: comparison, column, value: predicateValue };}
    }
  }
  return {
    type: 'boolean',
    ...(key ? { joinKeys: [key] } : {}),
    ...(predicate === undefined ? {} : { predicate, pruningPredicate: predicate }),
    read(row) {
      const a = left.read(row);
      const b = right.read(row);
      if (a === null || b === null) {return operator === '<=>' ? a === b : null;}
      return comparisonResult(compare(a, b), operator);
    },
  };
}

export function requireBoolean(expression: Expression): void {
  if (expression.type !== 'boolean' && expression.type !== 'null') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Boolean SQL expression');}
}

export function logicMany(expressions: readonly Expression[], and: boolean): Expression {
  expressions.forEach(requireBoolean);
  const stop = !and;
  // Only AND requires every child equality. An OR branch can match without it.
  const joinKeys = and && expressions.some(item => item.joinKeys)
    ? expressions.flatMap(item => item.joinKeys ?? []) : undefined;
  const predicates = expressions.map(({ predicate }) => predicate);
  let predicate: Predicate | undefined;
  if (predicates.every((item): item is Predicate => item !== undefined)) {
    predicate = predicates.length === 1 ? predicates[0] : { op: and ? 'and' : 'or', predicates };
  }
  const pruningPredicates = expressions.map(({ pruningPredicate, predicate: exactPredicate }) => pruningPredicate ?? exactPredicate);
  let pruningPredicate: Predicate | undefined;
  if (and) {
    const available = pruningPredicates.filter((item): item is Predicate => item !== undefined);
    if (available.length) {
      pruningPredicate = available.length === 1 ? available[0] : { op: 'and', predicates: available };
    }
  } else if (pruningPredicates.every((item): item is Predicate => item !== undefined)) {
    pruningPredicate = pruningPredicates.length === 1
      ? pruningPredicates[0] : { op: 'or', predicates: pruningPredicates };
  }
  return {
    type: 'boolean',
    ...(joinKeys ? { joinKeys } : {}),
    ...(predicate === undefined ? {} : { predicate }),
    ...(pruningPredicate === undefined ? {} : { pruningPredicate }),
    read(row) {
      let unknown = false;
      for (const expression of expressions) {
        const value = expression.read(row);
        if (value === stop) {return stop;}
        if (value === null) {unknown = true;}
      }
      return unknown ? null : and;
    },
  };
}

export function negate(expression: Expression): Expression {
  requireBoolean(expression);
  let predicate: Predicate | undefined;
  if (expression.predicate !== undefined) {predicate = { op: 'not', predicate: expression.predicate };}
  return { type: 'boolean', ...(predicate === undefined ? {} : { predicate, pruningPredicate: predicate }), read(row) {
    const value = expression.read(row);
    return value === null ? null : !value;
  } };
}

export function inList(left: Expression, values: readonly Expression[]): Expression {
  const constants = values.map((expression) => Object.hasOwn(expression, 'constant')
    ? sqlValue(expression.constant) : undefined);
  const integerConstants = integers.has(left.type) && values.every((value, index) =>
    constants[index] !== undefined && (integers.has(value.type) || value.type === 'null'));
  const integerMembers = integerConstants ? new Set(constants.flatMap((value) =>
    typeof value === 'number' || typeof value === 'bigint' ? [BigInt(value)] : [])) : undefined;
  const constantsOnly = values.every((value, index) => value.type === left.type && constants[index] !== undefined);
  const comparisons = constantsOnly || integerConstants ? [] : values.map((value) => comparisonFor(left.type, value.type));
  const containsNull = constants.some((value) => value === null);
  const presentConstants = constants.filter((value) => value !== undefined);
  const normalizedConstants = constantsOnly ? presentConstants.map((value) => coerceValue(value, left.type)) : [];
  const memberKey = (value: SqlValue) => left.type === 'string' && typeof value === 'string' ? utf8Value(value) : value;
  const members = constantsOnly
    ? new Set(normalizedConstants.filter((value) => value !== null).map(memberKey))
    : undefined;
  // Variant supports null checks but no membership predicates in the scan.
  const column = left.type === 'variant' ? undefined : left.column;
  let pruningValues: SqlValue[] | undefined;
  if (column !== undefined) {
    const converted = values.map((expression) => {
      if (!Object.hasOwn(expression, 'constant')) {return;}
      const value = sqlValue(expression.constant);
      return value === null ? null : comparisonPredicateValue(value, expression.type, left.type);
    });
    if (converted.every((value): value is SqlValue => value !== undefined)) {pruningValues = converted;}
  }
  let predicate: Predicate | undefined;
  if (column !== undefined && constantsOnly) {
    predicate = { op: 'in', column, values: normalizedConstants };
  } else if (column !== undefined && integerConstants && pruningValues !== undefined) {
    predicate = { op: 'in', column, values: pruningValues };
  }
  const pruningPredicate: Predicate | undefined = column !== undefined && pruningValues !== undefined
    ? { op: 'in', column, values: pruningValues } : undefined;
  return { type: 'boolean', ...(predicate === undefined ? {} : { predicate }), ...(pruningPredicate === undefined ? {} : { pruningPredicate }), read(row) {
    const candidate = left.read(row);
    if (candidate === null) {return null;}
    if (integerMembers && (typeof candidate === 'number' || typeof candidate === 'bigint')) {
      if (integerMembers.has(BigInt(candidate))) {return true;}
      return containsNull ? null : false;
    }
    if (members?.has(memberKey(candidate))) {return true;}
    if (constantsOnly) {return containsNull ? null : false;}
    let containsNullValue = false;
    for (let index = 0; index < values.length; index++) {
      const value = requireDefined(values[index]).read(row);
      if (value === null) {containsNullValue = true; continue;}
      if (requireDefined(comparisons[index])(candidate, value) === 0) {return true;}
    }
    return containsNullValue ? null : false;
  } };
}

export function arithmetic(left: Expression, right: Expression, operator: string): Expression {
  const types = [left.type, right.type];
  if (types.some((type) => !integers.has(type) && !approximate.has(type) && type !== 'null')) {
    throw new DeltaError('INVALID_ARGUMENT', 'SQL arithmetic supports integer and floating operands');
  }
  let type: string;
  if (types.includes('double')) {type = 'double';}
  else if (types.includes('float')) {type = 'float';}
  else if (types.includes('long')) {type = 'long';}
  else {type = 'integer';}
  if (type === 'float' && types.some((operand) => integers.has(operand))) {
    throw new DeltaError('INVALID_ARGUMENT', 'SQL integer and float arithmetic requires an explicit common type');
  }
  return { type, read(row) {
    const a = left.read(row);
    const b = right.read(row);
    if (a === null || b === null) {return null;}
    if (integers.has(type)) {
      const l = BigInt(sqlInteger(a));
      const r = BigInt(sqlInteger(b));
      if (operator === '%' && r === 0n) {throw new DeltaError('INVALID_ARGUMENT', 'SQL division by zero');}
      let value: bigint;
      if (operator === '+') {value = l + r;}
      else if (operator === '-') {value = l - r;}
      else if (operator === '*') {value = l * r;}
      else {value = l % r;}
      return coerceValue(value, type);
    }
    const l = asFloat(a);
    const r = asFloat(b);
    if (operator === '%' && r === 0) {throw new DeltaError('INVALID_ARGUMENT', 'SQL division by zero');}
    let value: number;
    if (operator === '+') {value = l + r;}
    else if (operator === '-') {value = l - r;}
    else if (operator === '*') {value = l * r;}
    else {value = l % r;}
    return coerceValue(value, type);
  } };
}

export function functionCall(name: string, args: readonly Expression[]): Expression {
  if (name === 'coalesce' && args.length) {
    const type = args.find((arg) => arg.type !== 'null')?.type ?? 'null';
    if (args.every((arg) => arg.type === 'null' || arg.type === type)) {
      return { type, read(row) {
        for (const arg of args) {
          const value = arg.read(row);
          if (value !== null) {return value;}
        }
        return null;
      } };
    }
  }
  if (name === 'concat' && args.length && args.every((arg) => arg.type === 'string' || arg.type === 'null')) {
    return { type: 'string', read(row) {
      const values = args.map((arg) => arg.read(row));
      return values.includes(null) ? null : values.join('');
    } };
  }
  if (name === 'length' && args.length === 1 && requireDefined(args[0]).type === 'string') {
    return { type: 'integer', read(row) {
      const value = requireDefined(args[0]).read(row);
      return value === null ? null : Array.from(sqlString(value)).length;
    } };
  }
  if (name === 'abs' && args.length === 1 && (integers.has(requireDefined(args[0]).type) || approximate.has(requireDefined(args[0]).type))) {
    const target = requireDefined(args[0]);
    return { type: target.type, read(row) {
      const value = target.read(row);
      if (value === null) {return null;}
      if (typeof value === 'bigint') {return coerceValue(value < 0n ? -value : value, target.type);}
      return coerceValue(Math.abs(sqlNumber(value)), target.type);
    } };
  }
  throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported SQL function or argument types: ${name}`);
}

