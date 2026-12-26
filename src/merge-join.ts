import { tokens, type Token } from './expression-tokens.js';
import { compile } from './expression-parser.js';
import { requireDefined } from './errors.js';
import { utf8Value } from './byte-order.js';
import type { Predicate } from './predicate.js';
import { own, type DeltaSchema, type Row } from './schema.js';

interface JoinKey {
  source: string;
  target: string;
  nullSafe: boolean;
}

type SourceEntry = readonly [number, Row];

function fieldName(token: Token | undefined): string | undefined {
  return token?.kind === 'word' || token?.kind === 'name' ? token.text : undefined;
}

function joinKey(parts: readonly Token[], offset: number, source: DeltaSchema, target: DeltaSchema): JoinKey | undefined {
  const left = fieldName(parts[offset])?.toLowerCase();
  const right = fieldName(parts[offset + 4])?.toLowerCase();
  const leftName = fieldName(parts[offset + 2]);
  const rightName = fieldName(parts[offset + 6]);
  const operator = parts[offset + 3];
  if (!leftName || !rightName || !operator || !joinSyntax(parts, offset, left, right, operator)) {return;}
  const sourceName = left === 'source' ? leftName : rightName;
  const targetName = left === 'target' ? leftName : rightName;
  const sourceField = source.fields.find(({ name }) => name.toLowerCase() === sourceName.toLowerCase());
  const targetField = target.fields.find(({ name }) => name.toLowerCase() === targetName.toLowerCase());
  if (!sourceField || !targetField || typeof sourceField.type !== 'string' || sourceField.type !== targetField.type
    || ['binary', 'variant', 'void'].includes(sourceField.type)) {return;}
  return { source: sourceField.name, target: targetField.name, nullSafe: operator.text === '<=>' };
}

function joinSyntax(parts: readonly Token[], offset: number, left: string | undefined, right: string | undefined, operator: Token): boolean {
  const aliases = left === 'source' && right === 'target' || left === 'target' && right === 'source';
  const conjunction = offset === 0 || parts[offset - 1]?.kind === 'word' && parts[offset - 1]?.text.toLowerCase() === 'and';
  return aliases && conjunction && parts[offset + 1]?.text === '.' && parts[offset + 5]?.text === '.'
    && operator.kind === 'symbol' && ['=', '==', '<=>'].includes(operator.text);
}

function literalSql(token: Token | undefined): string | undefined {
  if (token?.kind === 'string') {return `'${token.text.replaceAll('\\', '\\\\').replaceAll("'", "''")}'`;}
  if (token?.kind === 'number' || token?.kind === 'word' && ['true', 'false', 'null'].includes(token.text.toLowerCase())) {
    return token.text;
  }
}

function targetConstant(parts: readonly Token[], target: DeltaSchema): { predicate?: Predicate } | undefined {
  if (parts.length !== 5) {return;}
  const forward = parts[0]?.kind === 'word' && parts[0].text.toLowerCase() === 'target' && parts[1]?.text === '.';
  const reverse = parts[2]?.kind === 'word' && parts[2].text.toLowerCase() === 'target' && parts[3]?.text === '.';
  if (!forward && !reverse) {return;}
  const name = fieldName(parts[forward ? 2 : 4]);
  const operator = parts[forward ? 3 : 1];
  const literal = literalSql(parts[forward ? 4 : 0]);
  if (!name || operator?.kind !== 'symbol' || !['=', '==', '<=>', '!=', '<>', '<', '<=', '>', '>='].includes(operator.text)
    || literal === undefined) {return;}
  const field = target.fields.find((item) => item.name.toLowerCase() === name.toLowerCase());
  if (!field) {return;}
  const reference = `\`${field.name.replaceAll('`', '``')}\``;
  try {
    const sql = forward ? `${reference} ${operator.text} ${literal}` : `${literal} ${operator.text} ${reference}`;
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
    const key = term.length === 7 ? joinKey(term, 0, source, target) : undefined;
    if (key) {keys.push(key); continue;}
    const constant = targetConstant(term, target);
    if (!constant) {return;}
    if (constant.predicate) {predicates.push(constant.predicate);}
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
