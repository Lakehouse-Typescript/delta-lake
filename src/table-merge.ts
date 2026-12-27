import { DeltaError, requireDefined } from './errors.js';
import { requireColumns } from './column-projection.js';
import { DEFAULT } from './expressions.js';
import type { WriteExpressions } from './expressions.js';
import type { SnapshotState } from './log.js';
import { readColumnRanges, readDataBatches } from './parquet.js';
import { throwIfAborted } from './progress.js';
import type { DeltaStorage } from './storage.js';
import { bindPredicate, type Predicate } from './predicate.js';
import { columnMapping, type Action, type AddFile, type Metadata, type Protocol } from './protocol.js';
import { checkRow, normalizeField, own, setRowValue, type DeltaField, type DeltaSchema, type Row } from './schema.js';
import { getRowTrackingValues, preserveRowTracking } from './writer-row-tracking.js';
import type { planSourceSchema } from './schema-evolution.js';
import type { KeyMergeOptions } from './table.js';
import { isChangeType, changed, mergeKey, compositeMergeKey } from './table-support.js';

type MergeEvolution = ReturnType<typeof planSourceSchema>;
type MergeSchemaChange = { schema: DeltaSchema; protocol: Protocol; metadata: Metadata; actions: Action[] };

interface MergeScan {
  readonly files: Iterable<AddFile, void, unknown>;
  readonly candidates?: ReturnType<typeof bindPredicate>;
}

export interface MergeSetup extends MergeScan {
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

function mergeSourceValues(row: Row, fields: readonly DeltaField[], expressions: WriteExpressions | undefined): Row {
  return expressions ? Object.fromEntries(fields.map((field) => {
    const value = own(row, field.name);
    return [field.name, value == null || value === DEFAULT ? null : normalizeField(row, field)];
  })) : row;
}

export function collectMergeSourceRows(
  source: readonly Row[], keys: readonly string[], fields: readonly DeltaField[],
  evolution: MergeEvolution | undefined, normalize: (row: Row) => Row, expressions: WriteExpressions | undefined,
): { sourceByKey: Map<unknown, Row>; withoutKeys: Row[]; valuesByColumn: Array<Set<unknown>> } {
  const sourceByKey = new Map<unknown, Row>();
  const withoutKeys: Row[] = [];
  const valuesByColumn = keys.length > 1 ? keys.map(() => new Set<unknown>()) : [];
  for (const input of source) {
    const row = normalize(input);
    const projected = evolution ? evolution.project(row) : row;
    const values = mergeSourceValues(projected, fields, expressions);
    const key = mergeKey(values, keys);
    if (key === undefined) {withoutKeys.push(row); continue;}
    if (sourceByKey.has(key)) {throw new DeltaError('INVALID_OPERATION', 'Delta merge has multiple source rows for a key');}
    sourceByKey.set(key, row);
    for (let i = 0; i < valuesByColumn.length; i++) {valuesByColumn[i]?.add(own(values, requireDefined(keys[i])));}
  }
  return { sourceByKey, withoutKeys, valuesByColumn };
}

export function mergeSourceFiles(
  sourceByKey: ReadonlyMap<unknown, Row>, valuesByColumn: ReadonlyArray<ReadonlySet<unknown>>, keys: readonly string[], schema: DeltaSchema,
  active: SnapshotState['active'], metadata: Metadata, protocol: Protocol,
): MergeScan {
  if (!sourceByKey.size) {return { files: [] };}
  const predicates = keys.map((column, index): Predicate => ({
    op: 'in', column, values: [...(keys.length === 1 ? sourceByKey.keys() : requireDefined(valuesByColumn[index]))],
  }));
  // Each column is checked independently. This can retain extra files for composite keys.
  return pruneMergeFiles({ op: 'and', predicates }, schema, active, metadata, protocol);
}

export function pruneMergeFiles(
  predicate: Predicate, schema: DeltaSchema, active: SnapshotState['active'], metadata: Metadata, protocol: Protocol,
): MergeScan {
  const membership = bindPredicate(predicate, schema);
  const partitions = new Set(metadata.partitionColumns);
  const mapping = columnMapping(protocol, metadata);
  const files = (function* () {
    for (const file of active.values()) {
      if (membership.forFile(file, partitions, mapping) !== false) {yield file;}
    }
  })();
  return { files, candidates: membership };
}

// Insert-only ON clauses still need the full join condition, but never rewrite a target file.
export async function findMergeMatches(
  storage: DeltaStorage, { schema, metadata, protocol }: SnapshotState, { files, candidates }: MergeScan,
  match: (row: Row) => void, signal?: AbortSignal,
): Promise<void> {
  const mapping = columnMapping(protocol, metadata);
  const filter = candidates && {
    projection: new Set(schema.fields), nullOnly: new Set<DeltaField>(),
    bindColumns: candidates.bindColumns, mayMatch: candidates.mayMatch,
  };
  for (const file of files) {
    throwIfAborted(signal);
    const batches = readDataBatches(storage, file, schema.fields, metadata.partitionColumns, mapping, undefined, { signal, filter });
    for await (const batch of batches) {
      throwIfAborted(signal);
      for (const row of batch) {match(row);}
    }
  }
}

// Insert-only merges need to know which source keys already exist. Never stage target rows.
export async function findExistingKeys(
  storage: DeltaStorage, setup: MergeSetup, seen: Set<unknown>, signal?: AbortSignal,
): Promise<void> {
  if (setup.unmatched === 'ignore') {return;}
  const mapping = columnMapping(setup.protocol, setup.metadata);
  for (const file of setup.files) {
    throwIfAborted(signal);
    const ranges = readColumnRanges(storage, file, setup.fields, setup.metadata.partitionColumns, mapping, {
      signal, groupFilter: setup.candidates?.mayMatch,
    });
    for await (const { columns, start, length, indices } of ranges) {
      throwIfAborted(signal);
      const first = requireDefined(columns[0]).get;
      for (let offset = 0; offset < length; offset++) {
        const index = indices ? requireDefined(indices[offset]) : start + offset;
        const key = columns.length === 1 ? first(index) : compositeMergeKey(columns.map(({ get }) => get(index)));
        if (!setup.sourceByKey.has(key)) {continue;}
        seen.add(key);
        if (seen.size === setup.sourceByKey.size) {return;}
      }
    }
  }
}

export function mergeTransform(setup: MergeSetup, seen: Set<unknown>): (row: Row) => Row | null | undefined {
  const keys = setup.fields.map(({ name }) => name);
  return (row) => {
    const key = mergeKey(row, keys);
    const match = key === undefined ? undefined : setup.sourceByKey.get(key);
    if (!match) {return;}
    seen.add(requireDefined(key));
    if (setup.matched === 'delete') {return null;}
    const patch = setup.evolution ? setup.evolution.merge(row, match) : match;
    if (setup.expressions) {return setup.expressions.update(row, patch);}
    return setup.normalizeOutput({ ...row, ...patch });
  };
}

export function mergeInserts(setup: MergeSetup, seen: ReadonlySet<unknown>): Row[] {
  if (setup.unmatched !== 'insert') {return [];}
  const normalize = (row: Row) => setup.normalizeOutput(setup.evolution ? setup.evolution.project(row) : row);
  const inserts = setup.withoutKeys.map(normalize);
  for (const [key, row] of setup.sourceByKey) {
    if (!seen.has(key)) {inserts.push(normalize(row));}
  }
  return inserts;
}

export function normalizeMergeRows(rows: readonly Row[], normalize: (row: Row) => Row): Row[] {
  return rows.map((row) => {
    const result = normalize(row);
    const tracking = getRowTrackingValues(row);
    if (tracking) {preserveRowTracking(result, tracking);}
    return result;
  });
}

export function normalizeMergeChanges(changes: readonly Row[], normalize: (row: Row) => Row): Row[] {
  return changes.map(({ _change_type, ...row }) => {
    if (!isChangeType(_change_type)) {throw new DeltaError('INVALID_METADATA', 'Invalid Delta change type');}
    return changed(normalize(row), _change_type);
  });
}
