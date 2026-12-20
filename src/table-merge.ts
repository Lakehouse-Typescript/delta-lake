import { DeltaError, requireDefined } from './errors.js';
import { requireColumns } from './column-projection.js';
import { DEFAULT } from './expressions.js';
import type { WriteExpressions } from './expressions.js';
import type { SnapshotState } from './log.js';
import { bindPredicate } from './predicate.js';
import { columnMapping, type Action, type AddFile, type Metadata, type Protocol } from './protocol.js';
import { checkRow, normalizeField, own, setRowValue, type DeltaField, type DeltaSchema, type Row } from './schema.js';
import type { planSourceSchema } from './schema-evolution.js';
import type { KeyMergeOptions } from './table.js';
import { isChangeType, changed, mergeKey } from './table-support.js';

type MergeEvolution = ReturnType<typeof planSourceSchema>;
type MergeSchemaChange = { schema: DeltaSchema; protocol: Protocol; metadata: Metadata; actions: Action[] };

export interface MergeSetup {
  readonly schema: DeltaSchema;
  readonly nextSchema: DeltaSchema;
  readonly metadata: Metadata;
  readonly protocol: Protocol;
  readonly fields: readonly DeltaField[];
  readonly matched: NonNullable<KeyMergeOptions['whenMatched']>;
  readonly unmatched: NonNullable<KeyMergeOptions['whenNotMatched']>;
  readonly evolution: MergeEvolution | undefined;
  readonly extra: MergeSchemaChange | undefined;
  readonly expressions: WriteExpressions | undefined;
  readonly sourceByKey: Map<unknown, Row>;
  readonly withoutKeys: Row[];
  readonly normalizeOutput: (row: Row) => Row;
  readonly files: Iterable<AddFile, void, unknown>;
}

export function validateMergePolicy<RowType extends object>(options: KeyMergeOptions<RowType>): { matched: MergeSetup['matched']; unmatched: MergeSetup['unmatched'] } {
  if (!options.keys.length) {throw new DeltaError('INVALID_OPERATION', 'Delta merge requires at least one key column');}
  const matched = options.whenMatched ?? 'update';
  const unmatched = options.whenNotMatched ?? 'insert';
  if (!['update', 'delete', 'keep'].includes(matched) || !['insert', 'ignore'].includes(unmatched)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta merge policy');
  }
  return { matched, unmatched };
}

export function validateMergeFields(schema: DeltaSchema, keys: readonly string[]): DeltaField[] {
  const fields = requireColumns(schema, keys);
  if (fields.some((field) => typeof field.type !== 'string' || field.type === 'binary'
    || field.type === 'variant' || field.type === 'void')) {
    throw new DeltaError('INVALID_OPERATION', 'Delta merge keys must be scalar, comparable columns');
  }
  return [...fields];
}

export function validateEvolutionKeys(evolution: MergeEvolution | undefined, keys: readonly string[]): void {
  if (!evolution) {return;}
  const sourceNames = new Set(evolution.sourceColumns.values());
  const missing = keys.find((name) => !sourceNames.has(name));
  if (missing !== undefined) {throw new DeltaError('INVALID_OPERATION', `Missing Delta merge key in source schema: ${missing}`);}
}

export function sourceNormalizer(
  schema: DeltaSchema, evolution: MergeEvolution | undefined, expressions: WriteExpressions | undefined,
): (row: Row) => Row {
  if (evolution) {return evolution.normalize;}
  const sourceColumns = new Set(schema.fields.map(({ name }) => name));
  if (expressions) {return (row) => {checkRow(row, sourceColumns); return row;};}
  return (row) => {
    checkRow(row, sourceColumns);
    const normalized: Row = {};
    for (const field of schema.fields) {
      if (Object.hasOwn(row, field.name)) {setRowValue(normalized, field.name, normalizeField(row, field));}
    }
    return normalized;
  };
}

function mergeSourceKey(
  row: Row, fields: readonly DeltaField[], keys: readonly string[], expressions: WriteExpressions | undefined,
): unknown {
  const values = expressions ? Object.fromEntries(fields.map((field) => {
    const value = own(row, field.name);
    return [field.name, value == null || value === DEFAULT ? null : normalizeField(row, field)];
  })) : row;
  return mergeKey(values, keys);
}

export function collectMergeSourceRows(
  source: readonly Row[], keys: readonly string[], fields: readonly DeltaField[],
  evolution: MergeEvolution | undefined, normalize: (row: Row) => Row, expressions: WriteExpressions | undefined,
): { sourceByKey: Map<unknown, Row>; withoutKeys: Row[] } {
  const sourceByKey = new Map<unknown, Row>();
  const withoutKeys: Row[] = [];
  for (const input of source) {
    const row = normalize(input);
    const projected = evolution ? evolution.project(row) : row;
    const key = mergeSourceKey(projected, fields, keys, expressions);
    if (key === undefined) {withoutKeys.push(row); continue;}
    if (sourceByKey.has(key)) {throw new DeltaError('INVALID_OPERATION', 'Delta merge has multiple source rows for a key');}
    sourceByKey.set(key, row);
  }
  return { sourceByKey, withoutKeys };
}

export function mergeSourceFiles(
  sourceByKey: ReadonlyMap<unknown, Row>, keys: readonly string[], schema: DeltaSchema,
  active: SnapshotState['active'], metadata: Metadata, protocol: Protocol,
): Iterable<AddFile, void, unknown> {
  if (!sourceByKey.size) {return [];}
  if (keys.length !== 1 || sourceByKey.size > 4096) {return active.values();}
  const membership = bindPredicate({ op: 'in', column: requireDefined(keys[0]), values: [...sourceByKey.keys()] }, schema);
  const partitions = new Set(metadata.partitionColumns);
  const mapping = columnMapping(protocol, metadata);
  return [...active.values()].filter((file) => membership.forFile(file, partitions, mapping) !== false);
}

export function mergeTransform(setup: MergeSetup, seen: Set<unknown>): (row: Row) => Row | null | undefined {
  return (row) => {
    const key = mergeKey(row, setup.fields.map(({ name }) => name));
    const match = key === undefined ? undefined : setup.sourceByKey.get(key);
    if (!match) {return;}
    seen.add(requireDefined(key));
    if (setup.matched === 'keep') {return;}
    if (setup.matched === 'delete') {return null;}
    const patch = setup.evolution ? setup.evolution.merge(row, match) : match;
    if (setup.expressions) {return setup.expressions.update(row, patch);}
    return setup.normalizeOutput({ ...row, ...patch });
  };
}

export function mergeInserts(setup: MergeSetup, seen: ReadonlySet<unknown>): Row[] {
  if (setup.unmatched !== 'insert') {return [];}
  const remaining = [...setup.sourceByKey].filter(([key]) => !seen.has(key)).map(([, row]) => row);
  const inserts = [...setup.withoutKeys, ...remaining];
  if (!setup.evolution && !setup.expressions) {return inserts;}
  return inserts.map((row) => setup.normalizeOutput(setup.evolution ? setup.evolution.project(row) : row));
}

export function normalizeMergeChanges(changes: Row[], setup: Pick<MergeSetup, 'schema' | 'nextSchema' | 'normalizeOutput' | 'expressions'>): void {
  if (setup.nextSchema === setup.schema) {return;}
  for (let index = 0; index < changes.length; index++) {
    const { _change_type, ...row } = requireDefined(changes[index]);
    if (!isChangeType(_change_type)) {throw new DeltaError('INVALID_METADATA', 'Invalid Delta change type');}
    changes[index] = changed((setup.expressions?.preserve ?? setup.normalizeOutput)(row), _change_type);
  }
}
