import { DeltaError, requireDefined } from './errors.js';
import { compile, coerceValue, validateAssignment } from './expression-parser.js';
import { requireBoolean } from './expression-operators.js';
import { tokens } from './expression-tokens.js';
import { DEFAULT, type WriteExpressions } from './expressions.js';
import { planMergeJoin, scopeSchema } from './merge-join.js';
import type { Predicate } from './predicate.js';
import { checkRow, normalizeField, own, rowNormalizer, setRowValue, validateSchema, type DeltaField, type DeltaSchema, type DeltaType, type Row } from './schema.js';
import type { planSourceSchema } from './schema-evolution.js';
import type { ExpressionMergeOptions, MergeAssignments, MergeMatchedClause } from './table.js';
import { canRebaseSchema } from './schema-compatibility.js';

type Evolution = ReturnType<typeof planSourceSchema>;
type Scope = { source?: Row; target?: Row };
type BoundClause = { condition: (scope: Scope) => boolean; action: 'update' | 'delete' | 'insert'; values?: (scope: Scope) => Row };

export interface MergePlan {
  readonly filePredicate: Predicate | undefined;
  readonly hasBySource: boolean;
  readonly modifiesTarget: boolean;
  transform(row: Row): Row | null | undefined;
  inserts(): Row[];
}

function isArray(value: unknown): boolean {
  return Array.isArray(value);
}

function condition(sql: string | undefined, schema: DeltaSchema, timeZone: string): (scope: Scope) => boolean {
  if (sql === undefined) {return () => true;}
  const { expression } = compile(sql, schema, 'merge condition', timeZone);
  requireBoolean(expression);
  return (scope) => expression.read(scope) === true;
}

function directReference(sql: string, schema: DeltaSchema): { type: DeltaType; read: (scope: Scope) => unknown } | undefined {
  let parts: ReturnType<typeof tokens>;
  try {parts = tokens(sql);} catch {return;}
  if (parts.length < 3 || parts.length % 2 === 0
    || parts.some((part, index) => index % 2 ? part.kind !== 'symbol' || part.text !== '.' : part.kind !== 'word' && part.kind !== 'name')) {return;}
  let type: DeltaType = schema;
  const names: string[] = [];
  for (let index = 0; index < parts.length; index += 2) {
    const name = requireDefined(parts[index]).text.toLowerCase();
    if (typeof type === 'string' || type.type !== 'struct') {return;}
    const field: DeltaField | undefined = type.fields.find((item) => item.name.toLowerCase() === name);
    if (!field) {return;}
    names.push(field.name);
    type = field.type;
  }
  return { type, read: (scope) => names.reduce<unknown>((value, name) => own(value, name), scope) ?? null };
}

function assignments(values: MergeAssignments, scope: DeltaSchema, target: DeltaSchema, timeZone: string): (input: Scope) => Row {
  if (values === null || typeof values !== 'object' || Array.isArray(values)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta merge assignments');
  }
  const bound = Object.entries(values).map(([name, sql]) => {
    const field = target.fields.find((item) => item.name === name);
    if (!field) {throw new DeltaError('INVALID_ARGUMENT', `Unknown Delta merge column: ${name}`);}
    if (typeof sql !== 'string') {throw new DeltaError('INVALID_ARGUMENT', `Expected a SQL expression for merge column ${name}`);}
    const direct = directReference(sql, scope);
    const type = field.type;
    if (typeof type !== 'string' || type === 'binary' || type === 'variant') {
      if (direct) {
        const wrap = (type: DeltaType): DeltaSchema => ({ type: 'struct', fields: [{ name: 'value', type, nullable: true, metadata: {} }] });
        if (!canRebaseSchema(wrap(type), wrap(direct.type))) {
          throw new DeltaError('INVALID_ARGUMENT', `Incompatible Delta merge assignment for ${name}`);
        }
        return { name, read: direct.read };
      }
      const { expression } = compile(sql, scope, `merge assignment ${name}`, timeZone);
      if (expression.type !== 'null') {throw new DeltaError('INVALID_ARGUMENT', `Merge column ${name} requires a field reference or NULL`);}
      return { name, read: () => null };
    }
    const { expression } = compile(sql, scope, `merge assignment ${name}`, timeZone);
    validateAssignment(expression, type);
    return { name, read: (input: Scope) => coerceValue(expression.read(input), type) };
  });
  return (input) => Object.fromEntries(bound.map(({ name, read }) => [name, read(input)]));
}

function bindClauses(
  clauses: readonly (MergeMatchedClause | { readonly action: 'insert'; readonly condition?: string; readonly values?: MergeAssignments })[],
  scope: DeltaSchema, target: DeltaSchema, timeZone: string, kind: 'matched' | 'insert' | 'by source',
  defaultValues: (scope: Scope) => Row,
): BoundClause[] {
  if (!isArray(clauses)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected an array of Delta merge clauses');}
  return clauses.map((clause, index) => {
    if (!clause || typeof clause !== 'object') {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta merge clause');}
    if (clause.condition === undefined && index !== clauses.length - 1) {
      throw new DeltaError('INVALID_ARGUMENT', 'Only the last Delta merge clause may omit its condition');
    }
    const test = condition(clause.condition, scope, timeZone);
    if (clause.action === 'delete' && kind !== 'insert') {return { action: 'delete', condition: test };}
    if (clause.action === 'update' && kind !== 'insert') {
      if (kind === 'by source' && clause.set === undefined) {
        throw new DeltaError('INVALID_ARGUMENT', 'A Delta merge update by source requires assignments');
      }
      return { action: 'update', condition: test, values: clause.set === undefined ? defaultValues : assignments(clause.set, scope, target, timeZone) };
    }
    if (clause.action === 'insert' && kind === 'insert') {
      return { action: 'insert', condition: test, values: clause.values === undefined ? defaultValues : assignments(clause.values, scope, target, timeZone) };
    }
    throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta merge action for ${kind}`);
  });
}

function firstClause(clauses: readonly BoundClause[], scope: Scope): BoundClause | undefined {
  return clauses.find((clause) => clause.condition(scope));
}

export function expressionMerge(
  input: readonly Row[], options: ExpressionMergeOptions, schema: DeltaSchema, target: DeltaSchema,
  evolution: Evolution | undefined, expressions: WriteExpressions | undefined,
): MergePlan {
  if (typeof options.on !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a SQL expression for the Delta merge condition');}
  const sourceSchema = options.sourceSchema ?? schema;
  validateSchema(sourceSchema);
  const sourceNames = new Set(sourceSchema.fields.map(({ name }) => name));
  const source = input.map((row) => {
    if (evolution) {return evolution.normalize(row);}
    checkRow(row, sourceNames);
    const normalized: Row = {};
    for (const field of sourceSchema.fields) {
      const value = own(row, field.name);
      if (value !== undefined) {setRowValue(normalized, field.name, value === DEFAULT ? value : normalizeField(row, field));}
    }
    return normalized;
  });
  const targetNames = new Map(target.fields.map(({ name }) => [name.toLowerCase(), name]));
  const copySource = ({ source: row }: Scope): Row => {
    const input = requireDefined(row);
    if (evolution) {return evolution.project(input);}
    return Object.fromEntries(Object.entries(input).flatMap(([name, value]) => {
      const targetName = targetNames.get(name.toLowerCase());
      return targetName === undefined ? [] : [[targetName, value]];
    }));
  };
  const timeZone = options.timeZone ?? 'UTC';
  const { scope: both, matches, candidates, filePredicate } = planMergeJoin(options.on, sourceSchema, target, source, {
    timeZone, prune: target === schema && !options.whenNotMatchedBySource?.length,
  });
  const sourceOnly = scopeSchema(sourceSchema);
  const targetOnly = scopeSchema(undefined, target);
  const copyMatched = (scope: Scope): Row => evolution
    ? evolution.merge(requireDefined(scope.target), requireDefined(scope.source)) : copySource(scope);
  const matched = bindClauses(options.whenMatched ?? [], both, target, timeZone, 'matched', copyMatched);
  const inserts = bindClauses(options.whenNotMatched ?? [], sourceOnly, target, timeZone, 'insert', copySource);
  const bySource = bindClauses(options.whenNotMatchedBySource ?? [], targetOnly, target, timeZone, 'by source', copySource);
  const seen = new Set<number>();
  const normalize = rowNormalizer(target);
  const update = (row: Row, patch: Row) => expressions ? expressions.update(row, patch) : normalize({ ...row, ...patch });
  const insert = (row: Row) => expressions ? expressions.insert(row) : normalize(row);
  const apply = (clause: BoundClause | undefined, scope: Scope, row: Row): Row | null | undefined => {
    if (!clause) {return;}
    if (clause.action === 'delete') {return null;}
    return update(row, requireDefined(clause.values)(scope));
  };

  return {
    filePredicate,
    hasBySource: bySource.length > 0,
    modifiesTarget: matched.length > 0 || bySource.length > 0,
    transform(row: Row): Row | null | undefined {
      let found = false;
      let selected: { clause: BoundClause; scope: Scope } | undefined;
      for (const [index, candidate] of candidates(row)) {
        const scope = { target: row, source: candidate };
        if (!matches(scope)) {continue;}
        found = true;
        seen.add(index);
        const clause = firstClause(matched, scope);
        if (!clause) {continue;}
        if (selected && (selected.clause.action !== 'delete' || clause.action !== 'delete')) {
          throw new DeltaError('INVALID_OPERATION', 'Delta merge has multiple source rows modifying the same target row');
        }
        selected = { clause, scope };
      }
      if (selected) {return apply(selected.clause, selected.scope, row);}
      if (!found) {return apply(firstClause(bySource, { target: row }), { target: row }, row);}
    },
    inserts(): Row[] {
      return source.flatMap((row, index) => {
        if (seen.has(index)) {return [];}
        const scope = { source: row };
        const clause = firstClause(inserts, scope);
        return clause ? [insert(requireDefined(clause.values)(scope))] : [];
      });
    },
  };
}

export function boundMerge(
  schema: DeltaSchema, expressions: WriteExpressions | undefined, plan: MergePlan,
): MergePlan {
  const normalize = rowNormalizer(schema);
  return {
    filePredicate: plan.filePredicate,
    hasBySource: plan.hasBySource,
    modifiesTarget: plan.modifiesTarget,
    transform(row: Row) {
      const patch = plan.transform(row);
      if (patch == null) {return patch;}
      return expressions ? expressions.update(row, patch) : normalize({ ...row, ...patch });
    },
    inserts: () => plan.inserts().map(expressions?.insert ?? normalize),
  };
}
