import { utf8Value } from './byte-order.js';
import { requireBoolean, type JoinKey } from './expression-operators.js';
import { compile } from './expression-parser.js';
import type { Predicate } from './predicate.js';
import { isNumberOrBigint, own, type DeltaField, type DeltaSchema, type Row } from './schema.js';

type SourceEntry = readonly [number, Row];

export function scopeSchema(source?: DeltaSchema, target?: DeltaSchema): DeltaSchema {
  const fields: DeltaField[] = [];
  if (source) {fields.push({ name: 'source', type: source, nullable: false, metadata: {} });}
  if (target) {fields.push({ name: 'target', type: target, nullable: false, metadata: {} });}
  return { type: 'struct', fields };
}

export function planMergeJoin(
  sql: string, sourceSchema: DeltaSchema, targetSchema: DeltaSchema, source: readonly Row[],
  { timeZone = 'UTC', prune = true } = {},
) {
  const scope = scopeSchema(sourceSchema, targetSchema);
  const { expression, pruningPredicate } = compile(sql, scope, 'merge condition', timeZone, 'merge');
  requireBoolean(expression);
  return {
    scope,
    matches: (row: Row) => expression.read(row) === true,
    ...indexSource(source, expression.joinKeys, prune, pruningPredicate),
  };
}

const unsupported = Symbol('unsupported merge key');
type Scalar = string | number | bigint | boolean | null;

// Null-safe equality indexes null. Ordinary equality skips null, while a
// non-scalar (such as DEFAULT) requires the full expression evaluator.
function keyFor(
  row: Row, keys: readonly JoinKey[], side: 'source' | 'target', columns?: readonly Set<Scalar>[],
): Scalar | undefined | typeof unsupported {
  const parts: Scalar[] | undefined = keys.length > 1 ? [] : undefined;
  for (const key of keys) {
    const raw = own(row, key[side]);
    let value: Scalar;
    if (raw == null) {
      if (!key.nullSafe) {return;}
      value = null;
    } else if (side === 'source' && key.convertSource) {
      if (!isNumberOrBigint(raw)) {return unsupported;}
      const converted = key.convertSource(raw);
      if (converted === undefined) {return;}
      value = converted;
    } else if (typeof raw === 'string') {value = utf8Value(raw);}
    else if (isNumberOrBigint(raw) || typeof raw === 'boolean') {value = raw;}
    else {return unsupported;}
    if (!parts) {return value;}
    parts.push(value);
  }
  // Collect target-typed pruning values only after the entire key can match.
  // Stringify non-null components so JSON preserves bigints and non-finite floats.
  if (!parts) {return;}
  for (const [i, value] of parts.entries()) {
    columns?.[i]?.add(value);
    if (value !== null) {parts[i] = String(value);}
  }
  return JSON.stringify(parts);
}

export function membership(column: string, values: Iterable<unknown, void, unknown>): Predicate {
  let nullSafe = false;
  const members: unknown[] = [];
  for (const value of values) {
    if (value == null) {nullSafe = true;}
    else {members.push(value);}
  }
  const predicate: Predicate = { op: 'in', column, values: members };
  return nullSafe ? { op: 'or', predicates: [predicate, { op: 'is-null', column }] } : predicate;
}

function indexSource(
  source: readonly Row[], keys: readonly JoinKey[] | undefined, prune: boolean, targetFilter: Predicate | undefined,
) {
  let entries: SourceEntry[] | undefined;
  const scan = () => entries ??= source.map((row, index): SourceEntry => [index, row]);
  if (!keys) {return { candidates: scan, filePredicate: undefined };}
  const index = new Map<Scalar, SourceEntry[]>();
  // For a single column the index itself already contains the distinct values.
  const columns = prune && keys.length > 1 ? keys.map(() => new Set<Scalar>()) : undefined;
  for (const [position, row] of source.entries()) {
    const key = keyFor(row, keys, 'source', columns);
    if (key === unsupported) {return { candidates: scan, filePredicate: undefined };}
    if (key === undefined) {continue;}
    const entry: SourceEntry = [position, row];
    const group = index.get(key);
    if (group) {group.push(entry);}
    else {index.set(key, [entry]);}
  }
  const candidates = (target: Row): readonly SourceEntry[] => {
    const key = keyFor(target, keys, 'target');
    if (key === unsupported) {return scan();}
    return key === undefined ? [] : index.get(key) ?? [];
  };
  if (!prune) {return { candidates, filePredicate: undefined };}
  const predicates = keys.map(({ target }, i) => membership(target, (columns?.[i] ?? index).keys()));
  if (targetFilter) {predicates.push(targetFilter);}
  const filePredicate: Predicate = { op: 'and', predicates };
  return { candidates, filePredicate };
}
