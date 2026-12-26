import { tokens, type Token } from './expression-tokens.js';
import { compile } from './expression-parser.js';
import { requireDefined } from './errors.js';
import { utf8Value } from './byte-order.js';
import type { Predicate } from './predicate.js';
import { own, type DeltaField, type DeltaSchema, type Row } from './schema.js';

interface JoinKey {
  source: string;
  target: string;
  nullSafe: boolean;
}

type SourceEntry = readonly [number, Row];

function fieldName(token: Token | undefined): string | undefined {
  return token?.kind === 'word' || token?.kind === 'name' ? token.text : undefined;
}

interface Column {
  side: 'source' | 'target';
  field: DeltaField;
}

interface JoinTerm {
  key?: JoinKey;
  predicate?: Predicate;
}

function column(parts: readonly Token[], offset: number, source: DeltaSchema, target: DeltaSchema): Column | undefined {
  const side = fieldName(parts[offset])?.toLowerCase();
  const dot = parts[offset + 1];
  const name = fieldName(parts[offset + 2])?.toLowerCase();
  if ((side !== 'source' && side !== 'target') || dot?.kind !== 'symbol' || dot.text !== '.' || !name) {return;}
  const schema = side === 'source' ? source : target;
  const field = schema.fields.find((item) => item.name.toLowerCase() === name);
  if (field) {return { side, field };}
}

function comparison(token: Token | undefined): string | undefined {
  if (token?.kind === 'symbol' && ['=', '==', '<=>', '!=', '<>', '<', '<=', '>', '>='].includes(token.text)) {
    return token.text;
  }
}

// Only same-type equalities across the two sides can supply an index key.
// Other direct comparisons still run as part of the full ON expression.
function columnComparison(parts: readonly Token[], source: DeltaSchema, target: DeltaSchema): JoinTerm | undefined {
  const left = column(parts, 0, source, target);
  const right = column(parts, 4, source, target);
  const operator = comparison(parts[3]);
  if (!left || !right || !operator) {return;}
  if (left.side === right.side || !['=', '==', '<=>'].includes(operator)) {return {};}
  const type = left.field.type;
  if (typeof type !== 'string' || type !== right.field.type || ['binary', 'variant', 'void'].includes(type)) {return;}
  const [from, to] = left.side === 'source' ? [left, right] : [right, left];
  return { key: { source: from.field.name, target: to.field.name, nullSafe: operator === '<=>' } };
}

function literalSql(token: Token | undefined): string | undefined {
  if (token?.kind === 'string') {return `'${token.text.replaceAll('\\', '\\\\').replaceAll("'", "''")}'`;}
  if (token?.kind === 'number' || token?.kind === 'word' && ['true', 'false', 'null'].includes(token.text.toLowerCase())) {
    return token.text;
  }
}

function columnFilter(parts: readonly Token[], source: DeltaSchema, target: DeltaSchema): JoinTerm | undefined {
  if (parts.length !== 5 && parts.length !== 6) {return;}
  const forward = column(parts, 0, source, target);
  const ref = forward ?? column(parts, 2, source, target);
  if (!ref) {return;}
  const { field } = ref;
  if (forward && parts[3]?.kind === 'word' && parts[3].text.toLowerCase() === 'is') {
    const suffix = parts.slice(4);
    if (!suffix.every(token => token.kind === 'word')) {return;}
    const check = suffix.map(token => token.text.toLowerCase()).join(' ');
    if (check !== 'null' && check !== 'not null') {return;}
    if (ref.side === 'source') {return {};}
    return { predicate: { op: check === 'null' ? 'is-null' : 'not-null', column: field.name } };
  }
  if (parts.length !== 5) {return;}
  const operator = comparison(parts[forward ? 3 : 1]);
  const literal = literalSql(parts[forward ? 4 : 0]);
  if (!operator || literal === undefined) {return;}
  // Source filters must never exclude rows from WHEN NOT MATCHED inserts.
  if (ref.side === 'source') {return {};}
  const reference = `\`${field.name.replaceAll('`', '``')}\``;
  try {
    const sql = forward ? `${reference} ${operator} ${literal}` : `${literal} ${operator} ${reference}`;
    const { pruningPredicate } = compile(sql, target, 'merge condition');
    return pruningPredicate ? { predicate: pruningPredicate } : {};
  } catch {return;}
}

// Only unwrap groups around whole AND terms. Parentheses inside a comparison
// can change its meaning, so leave those expressions to the SQL evaluator.
function joinTerms(sql: string): Token[][] | undefined {
  const terms: Token[][] = [];
  let term: Token[] = [];
  let depth = 0;
  let closed = false;
  for (const part of tokens(sql)) {
    if (part.kind === 'symbol' && part.text === '(') {
      if (term.length) {return;}
      depth++;
    } else if (part.kind === 'symbol' && part.text === ')') {
      if (!term.length || !depth) {return;}
      depth--;
      closed = true;
    } else if (part.kind === 'word' && part.text.toLowerCase() === 'and') {
      terms.push(term);
      term = [];
      closed = false;
    } else {
      if (closed) {return;}
      term.push(part);
    }
  }
  if (depth) {return;}
  terms.push(term);
  return terms;
}

function joinPlan(sql: string, source: DeltaSchema, target: DeltaSchema): { keys: JoinKey[]; predicates: Predicate[] } | undefined {
  const terms = joinTerms(sql);
  if (!terms) {return;}
  const keys: JoinKey[] = [];
  const predicates: Predicate[] = [];
  for (const term of terms) {
    const part = term.length === 7 ? columnComparison(term, source, target) : columnFilter(term, source, target);
    if (!part) {return;}
    if (part.key) {keys.push(part.key);}
    if (part.predicate) {predicates.push(part.predicate);}
  }
  return keys.length ? { keys, predicates } : undefined;
}

function keyFor(row: Row, keys: readonly JoinKey[], side: 'source' | 'target'): string | null | undefined {
  const values: string[] = [];
  for (const key of keys) {
    const value = own(row, key[side]);
    if (value == null) {
      if (!key.nullSafe) {return;}
      values.push('null');
    } else if (typeof value === 'string') {
      values.push(`s${utf8Value(value)}`);
    } else if (typeof value === 'number') {values.push(`n${value}`);}
    else if (typeof value === 'bigint') {values.push(`b${value}`);}
    else if (typeof value === 'boolean') {values.push(`v${value}`);}
    else {return null;}
  }
  return JSON.stringify(values);
}

export function mergeFilePredicate(
  sql: string, sourceSchema: DeltaSchema, targetSchema: DeltaSchema, source: readonly Row[],
): Predicate | undefined {
  const plan = joinPlan(sql, sourceSchema, targetSchema);
  if (!plan) {return;}
  const { keys } = plan;
  const values = keys.map(() => new Set<unknown>());
  const nulls = new Set<number>();
  for (const row of source) {
    const components = keys.map((key) => own(row, key.source));
    // Defaults and other non-scalar values need normal expression evaluation.
    if (components.some((value) => value != null && !['string', 'number', 'bigint', 'boolean'].includes(typeof value))) {return;}
    if (components.some((value, index) => value == null && !requireDefined(keys[index]).nullSafe)) {continue;}
    for (const [index, value] of components.entries()) {
      if (value == null) {nulls.add(index);}
      else {values[index]?.add(value);}
    }
  }
  const predicates = keys.map(({ target }, index): Predicate => {
    const membership: Predicate = { op: 'in', column: target, values: [...(values[index] ?? [])] };
    return nulls.has(index) ? { op: 'or', predicates: [membership, { op: 'is-null', column: target }] } : membership;
  });
  return { op: 'and', predicates: [...predicates, ...plan.predicates] };
}

export function mergeCandidates(sql: string, sourceSchema: DeltaSchema, targetSchema: DeltaSchema, source: readonly Row[]) {
  const entries = source.map((row, index): SourceEntry => [index, row]);
  const keys = joinPlan(sql, sourceSchema, targetSchema)?.keys;
  if (!keys) {return (_target: Row): readonly SourceEntry[] => entries;}
  const index = new Map<string, SourceEntry[]>();
  for (const entry of entries) {
    const key = keyFor(entry[1], keys, 'source');
    if (key === null) {return (_target: Row): readonly SourceEntry[] => entries;}
    if (key === undefined) {continue;}
    const group = index.get(key);
    if (group) {group.push(entry);}
    else {index.set(key, [entry]);}
  }
  return (target: Row): readonly SourceEntry[] => {
    const key = keyFor(target, keys, 'target');
    if (key === null) {return entries;}
    return key === undefined ? [] : index.get(key) ?? [];
  };
}
