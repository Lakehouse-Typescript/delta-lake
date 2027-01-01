import { DeltaError, requireDefined } from './errors.js';
import { tokens } from './expression-tokens.js';
import type { Token } from './expression-tokens.js';
import { dateFromTimestampMicros, dateFromTimestampMicrosInTimeZone, decimalString, decimalType, decimalUnscaled, own, validateTimeZone } from './schema.js';
import type { DeltaField, DeltaSchema, DeltaType, Row } from './schema.js';
import type { Predicate } from './predicate.js';
import {
  approximate, arithmetic, bindCompare, casts, coerceValue, functionCall, inList, literal, logicMany, negate,
  numeric, numericLiteral, requireBoolean, sqlBigint, sqlType, sqlValue,
} from './expression-operators.js';
import type { Expression } from './expression-operators.js';
export { bindCompare, coerceValue, sqlType, sqlValue };
export type { Expression, SqlValue } from './expression-operators.js';

type Scope = 'row' | 'merge';

class Parser {
  readonly #tokens: readonly Token[];
  readonly #schema: DeltaSchema;
  readonly #scope: Scope;
  readonly #timeZone: string | null;
  readonly references = new Set<string>();
  #position = 0;

  constructor(sql: string, schema: DeltaSchema, timeZone: string | null, scope: Scope) {
    if (typeof sql !== 'string' || !sql.trim()) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a SQL expression');}
    this.#tokens = tokens(sql);
    this.#schema = schema;
    this.#scope = scope;
    this.#timeZone = timeZone;
  }

  parse(): Expression {
    const expression = this.#or();
    if (this.#position !== this.#tokens.length) {throw new SyntaxError('Unexpected SQL token: ' + requireDefined(this.#tokens[this.#position]).text);}
    return expression;
  }

  #take(value: string): boolean {
    const token = this.#tokens[this.#position];
    if (!token || token.kind !== 'word' && token.kind !== 'symbol' || token.text.toLowerCase() !== value) {return false;}
    this.#position++;
    return true;
  }

  #require(value: string): void {
    if (!this.#take(value)) {throw new SyntaxError(`Expected SQL token ${value}`);}
  }

  #or(): Expression {
    const expressions = [this.#and()];
    while (this.#take('or')) {expressions.push(this.#and());}
    return expressions.length === 1 ? requireDefined(expressions[0]) : logicMany(expressions, false);
  }

  #and(): Expression {
    const expressions = [this.#not()];
    while (this.#take('and')) {expressions.push(this.#not());}
    return expressions.length === 1 ? requireDefined(expressions[0]) : logicMany(expressions, true);
  }

  #not(): Expression {
    return this.#take('not') ? negate(this.#not()) : this.#comparison();
  }

  #comparison(): Expression {
    const left = this.#sum();
    const operator = this.#tokens[this.#position]?.text;
    if (operator && this.#tokens[this.#position]?.kind === 'symbol' && ['=', '==', '<=>', '!=', '<>', '<', '>', '<=', '>='].includes(operator)) {
      this.#position++;
      return bindCompare(left, this.#sum(), operator);
    }
    if (this.#take('is')) {
      const not = this.#take('not');
      this.#require('null');
      let predicate: Predicate | undefined;
      if (left.column !== undefined) {
        predicate = not ? { op: 'not-null', column: left.column } : { op: 'is-null', column: left.column };
      }
      const isNull = left.isNull ?? ((row: Readonly<Row>) => left.read(row) === null);
      return {
        type: 'boolean',
        ...(predicate === undefined ? {} : { predicate, pruningPredicate: predicate }),
        read: (row) => isNull(row) !== not,
      };
    }
    const not = this.#take('not');
    let result: Expression;
    if (this.#take('between')) {
      const minimum = this.#sum();
      this.#require('and');
      result = logicMany([bindCompare(left, minimum, '>='), bindCompare(left, this.#sum(), '<=')], true);
    } else if (this.#take('in')) {
      this.#require('(');
      const values = [this.#sum()];
      while (this.#take(',')) {values.push(this.#sum());}
      this.#require(')');
      result = inList(left, values);
    } else {
      if (not) {throw new SyntaxError('Expected BETWEEN or IN after SQL NOT');}
      return left;
    }
    return not ? negate(result) : result;
  }

  #sum(): Expression {
    let result = this.#product();
    for (;;) {
      if (this.#take('+')) {result = arithmetic(result, this.#product(), '+');}
      else if (this.#take('-')) {result = arithmetic(result, this.#product(), '-');}
      else {return result;}
    }
  }

  #product(): Expression {
    let result = this.#primary();
    for (;;) {
      if (this.#take('*')) {result = arithmetic(result, this.#primary(), '*');}
      else if (this.#take('%')) {result = arithmetic(result, this.#primary(), '%');}
      else {return result;}
    }
  }

  #primary(): Expression {
    if (this.#take('(')) {
      const expression = this.#or();
      this.#require(')');
      return expression;
    }
    if (this.#take('+')) {return this.#signed(false);}
    if (this.#take('-')) {return this.#signed(true);}
    if (this.#take('null')) {return literal(null, 'null');}
    if (this.#take('true')) {return literal(true, 'boolean');}
    if (this.#take('false')) {return literal(false, 'boolean');}
    const token = this.#tokens[this.#position++];
    if (!token) {throw new SyntaxError('Expected a SQL expression');}
    if (token.kind === 'number') {return numericLiteral(token.text);}
    if (token.kind === 'string') {return literal(token.text, 'string');}
    return this.#identifier(token);
  }

  #signed(negative: boolean): Expression {
    if (negative) {
      const next = this.#tokens[this.#position];
      if (next?.kind === 'number') {
        this.#position++;
        return numericLiteral('-' + next.text);
      }
    }
    const operand = this.#primary();
    if (!negative) {
      if (operand.type !== 'null' && !numeric(operand.type)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a numeric SQL operand');}
      return operand;
    }
    const decimal = decimalType(operand.type);
    if (decimal) {return { type: operand.type, read(row) {
      const value = operand.read(row);
      return value === null ? null : decimalString(-decimalUnscaled(value, decimal.precision, decimal.scale), decimal.scale);
    } };}
    return arithmetic(literal(0, approximate.has(operand.type) ? operand.type : 'integer'), operand, '-');
  }

  #identifier(token: Token): Expression {
    if (token.kind !== 'word' && token.kind !== 'name') {throw new SyntaxError('Expected a SQL column or literal');}
    const name = token.text.toLowerCase();
    const typed = token.kind === 'word' ? this.#typedLiteral(name) : undefined;
    if (typed) {return typed;}
    if (token.kind === 'word' && this.#take('(')) {return this.#function(name);}
    const path = [token.text];
    while (this.#take('.')) {
      const part = this.#tokens[this.#position++];
      if (part?.kind !== 'word' && part?.kind !== 'name') {throw new SyntaxError('Expected a field name after SQL dot');}
      path.push(part.text);
    }
    return this.#field(path);
  }

  #typedLiteral(name: string): Expression | undefined {
    if (!['date', 'timestamp', 'timestamp_ntz'].includes(name)) {return;}
    const text = this.#tokens[this.#position];
    if (text?.kind !== 'string') {return;}
    this.#position++;
    if (name === 'timestamp' && !/(?:Z|[+-]\d\d:\d\d)$/.test(text.text)) {
      throw new DeltaError('INVALID_ARGUMENT', 'SQL TIMESTAMP literals require an explicit time zone');
    }
    return literal(coerceValue(text.text, name), name);
  }

  #function(name: string): Expression {
    if (name === 'cast') {return this.#cast();}
    const args: Expression[] = [];
    if (!this.#take(')')) {
      do { args.push(this.#or()); } while (this.#take(','));
      this.#require(')');
    }
    return functionCall(name, args);
  }

  #cast(): Expression {
    const expression = this.#or();
    this.#require('as');
    const name = this.#tokens[this.#position++];
    if (name?.kind !== 'word') {throw new SyntaxError('Expected a SQL cast type');}
    let type: string | undefined = Object.hasOwn(casts, name.text.toLowerCase()) ? casts[name.text.toLowerCase()] : undefined;
    if (name.text.toLowerCase() === 'decimal') {
      this.#require('(');
      const precision = this.#tokens[this.#position++]?.text ?? '';
      this.#require(',');
      const scale = this.#tokens[this.#position++]?.text ?? '';
      this.#require(')');
      type = `decimal(${precision},${scale})`;
      if (!decimalType(type)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid SQL decimal cast type');}
    }
    this.#require(')');
    if (type === undefined) {throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported SQL cast type: ${name.text}`);}
    const output = type;
    const timeZone = this.#timeZone;
    if (output.startsWith('timestamp') && ![output, 'null', 'string', ...(output === 'timestamp_ntz' ? ['date'] : [])].includes(expression.type)
      || output === 'date' && !['date', 'null', 'string', 'timestamp', 'timestamp_ntz'].includes(expression.type)) {
      throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported SQL conversion from ${expression.type} to ${output}`);
    }
    if (output === 'string' && (approximate.has(expression.type) || expression.type.startsWith('timestamp'))) {
      throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported SQL conversion from ${expression.type} to string`);
    }
    return { type: output, read(row) {
      const value = expression.read(row);
      if (output === 'timestamp' && typeof value === 'string' && !/(?:Z|[+-]\d\d:\d\d)$/.test(value)) {
        throw new DeltaError('INVALID_ARGUMENT', 'SQL timestamp casts require an explicit time zone');
      }
      if (output === 'string' && value !== null) {
        const decimal = decimalType(expression.type);
        return decimal ? decimalString(decimalUnscaled(value, decimal.precision, decimal.scale), decimal.scale) : String(value);
      }
      if (output === 'date' && expression.type === 'timestamp' && value !== null) {
        if (timeZone === null) {throw new DeltaError('INVALID_ARGUMENT', 'SQL timestamp-to-date conversion requires an explicit timeZone');}
        return dateFromTimestampMicrosInTimeZone(sqlBigint(value), timeZone);
      }
      if (output === 'date' && expression.type === 'timestamp_ntz' && value !== null) {return dateFromTimestampMicros(sqlBigint(value));}
      if (expression.type === 'date' && output === 'timestamp_ntz' && typeof value === 'string') {return coerceValue(value + ' 00:00:00', output);}
      return coerceValue(value, output);
    } };
  }

  // In a join only target columns can produce file and row pruning predicates.
  #column(names: readonly string[]): Pick<Expression, 'column' | 'sourceColumn'> {
    if (this.#scope === 'row') {return names.length === 1 ? { column: requireDefined(names[0]) } : {};}
    if (names.length !== 2) {return {};}
    if (names[0] === 'target') {return { column: requireDefined(names[1]) };}
    if (names[0] === 'source') {return { sourceColumn: requireDefined(names[1]) };}
    return {};
  }

  #field(path: readonly string[]): Expression {
    let type: DeltaType = this.#schema;
    const names: string[] = [];
    for (const name of path) {
      if (typeof type === 'string' || type.type !== 'struct') {throw new DeltaError('INVALID_ARGUMENT', 'SQL references must resolve to a struct field');}
      const field: DeltaField | undefined = type.fields.find((candidate) => candidate.name.toLowerCase() === name.toLowerCase());
      if (!field) {throw new DeltaError('INVALID_ARGUMENT', `Unknown SQL column: ${path.join('.')}`);}
      if (Object.keys(field.metadata).some((key) => key.toLowerCase().includes('collation'))) {
        throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported SQL collation on column ${path.join('.')}`);
      }
      type = field.type;
      names.push(field.name);
    }
    if (typeof type !== 'string' || type === 'binary') {throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported SQL type on column ${path.join('.')}`);}
    this.references.add(requireDefined(names[0]));
    const rawValue = (row: Readonly<Row>): unknown => {
      let value: unknown = row;
      for (const name of names) {value = own(value, name);}
      return value;
    };
    return {
      type: type === 'void' ? 'null' : type,
      ...this.#column(names),
      isNull: (row) => {
        const value = rawValue(row);
        return value === null || value === undefined;
      },
      read: (row) => sqlValue(rawValue(row) ?? null),
    };
  }
}

export function compile(
  sql: unknown, schema: DeltaSchema, context: string, timeZone: string | null = 'UTC', scope: Scope = 'row',
) {
  try {
    if (typeof sql !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a persisted SQL expression string');}
    if (timeZone !== null) {validateTimeZone(timeZone);}
    const parser = new Parser(sql, schema, timeZone, scope);
    const expression = parser.parse();
    return {
      expression,
      references: parser.references,
      predicate: expression.predicate,
      pruningPredicate: expression.pruningPredicate ?? expression.predicate,
    };
  } catch (error) {
    throw new DeltaError('INVALID_ARGUMENT', `Unsupported SQL for ${context}: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
  }
}

export function checkConstraint(sql: unknown, schema: DeltaSchema, name: string, timeZone?: string): (row: Row) => void {
  const { expression } = compile(sql, schema, `CHECK constraint ${name}`, timeZone);
  requireBoolean(expression);
  return (row) => {
    if (expression.read(row) !== true) {throw new DeltaError('INVALID_ARGUMENT', `Delta CHECK constraint failed: ${name}`);}
  };
}

export function validateAssignment(expression: Expression, target: string): void {
  if (target.startsWith('timestamp') && expression.type !== target && expression.type !== 'null') {
    throw new DeltaError('INVALID_ARGUMENT', `SQL assignment to ${target} requires an explicitly typed timestamp expression`);
  }
}

