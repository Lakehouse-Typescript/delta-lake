import { DeltaError, requireDefined } from './errors.js';
import { deletionMask } from './deletion-vector.js';
import type { RowMask } from './deletion-vector.js';
import { dataFooter, parquetFile, projectedFooter } from './parquet-file.js';
import { readGroupColumnChunks } from './parquet-engine.js';
import type { ColumnData, FileMetaData, SchemaElement, SchemaTree } from './parquet-engine.js';
import { bindReadValue, physicalMatches, resolveField } from './parquet-read-schema.js';
import { physicalName } from './protocol.js';
import type { AddFile, ColumnMappingMode } from './protocol.js';
import { projectRows } from './row-projection.js';
import { parsePartition } from './schema.js';
import type { DeltaField, Row } from './schema.js';
import type { DeltaStorage } from './storage.js';
import { normalizeParquetError, parquetRowCount } from './parquet-limits.js';
import { decodedValues } from './parquet-values.js';
import { parquetGroupStatistics } from './parquet-statistics.js';
import type { RowScanFilter } from './row-filter.js';

function isBigInt64Array(value: unknown): value is BigInt64Array {
  return value instanceof BigInt64Array;
}

function safeColumnValues(value: unknown): ArrayLike<unknown> {
  return decodedValues(value, 'Invalid Parquet column values');
}

export function columnValues(chunks: readonly ColumnData[] | undefined, start: number, end: number): ArrayLike<unknown> {
  if (!chunks?.length) {return [];}
  const [first] = chunks;
  if (chunks.length === 1 && requireDefined(first).rowStart === start && requireDefined(first).rowEnd === end) {
    return safeColumnValues(requireDefined(first).columnData);
  }
  const firstColumnData = safeColumnValues(requireDefined(first).columnData);
  if (isBigInt64Array(firstColumnData)) {
    const initial = firstColumnData;
    let next = start;
    let shared = true;
    const complete = chunks.every((chunk) => {
      const { rowStart, rowEnd } = chunk;
      const columnData = safeColumnValues(chunk.columnData);
      if (!isBigInt64Array(columnData) || rowStart !== next || rowEnd > end
        || rowEnd - rowStart !== columnData.length) {return false;}
      next = rowEnd;
      shared &&= columnData.buffer === initial.buffer && columnData.byteOffset === initial.byteOffset + (rowStart - start) * 8;
      return true;
    });
    if (complete && next === end) {
      if (shared) {return new BigInt64Array(initial.buffer, initial.byteOffset, end - start);}
      const values = new BigInt64Array(end - start);
      for (const chunk of chunks) {
        const { rowStart } = chunk;
        const columnData = safeColumnValues(chunk.columnData);
        if (!isBigInt64Array(columnData)) {throw new DeltaError('INTERNAL_ERROR', 'Expected BigInt64Array Parquet column data');}
        values.set(columnData, rowStart - start);
      }
      return values;
    }
  }
  const values: unknown[] = Array(end - start);
  for (const chunk of chunks) {
    const { rowStart, rowEnd } = chunk;
    const columnData = safeColumnValues(chunk.columnData);
    for (let row = Math.max(start, rowStart); row < Math.min(end, rowEnd); row++) {
      values[row - start] = columnData[row - rowStart];
    }
  }
  return values;
}

export async function openFlatColumns(
  storage: DeltaStorage, { path, size }: Pick<AddFile, 'path' | 'size'>, fields: readonly DeltaField[],
  signal?: AbortSignal,
): Promise<AsyncGenerator<ArrayLike<unknown>[] | undefined, void, unknown> | undefined> {
  try {
    const file = await parquetFile(storage, path, size, signal);
    const footer = await dataFooter(file, storage, path);
    const { metadata, tree } = footer;
    const names = fields.map(({ name }) => name);
    if (names.some((name) => {
      const node = tree.children.find(({ element }) => element.name === name);
      return !node?.element.type || node.children.length > 0 || node.element.repetition_type === 'REPEATED';
    }) || fields.some((field) => !physicalMatches(field.type, resolveField(field, tree.children, 'none')))) {return;}
    const expected = Number(metadata.num_rows);
    if (!Number.isSafeInteger(expected) || expected < 0) {return;}
    const readMetadata = projectedFooter(footer).metadata;
    let offset = 0;
    for (const group of metadata.row_groups) {
      const count = Number(group.num_rows);
      if (!Number.isSafeInteger(count) || count < 0) {return;}
      if (offset + count > expected) {return;}
      offset += count;
    }
    if (offset !== expected) {return;}
    return (async function* () {
      let start = 0;
      try {
        for (const [groupIndex, group] of metadata.row_groups.entries()) {
          const count = Number(group.num_rows);
          if (!count) {continue;}
          const end = start + count;
          const chunks = await readGroupColumnChunks(file, readMetadata, groupIndex, names, signal);
          const columns = names.map((name) => columnValues(chunks.get(name), start, end));
          if (columns.some((values) => values.length !== count)) {yield undefined; return;}
          yield columns;
          start = end;
        }
      } catch (error) {throw normalizeParquetError(error);}
    })();
  } catch (error) {
    throw normalizeParquetError(error);
  }
}

export async function readFlatColumns(
  storage: DeltaStorage, file: Pick<AddFile, 'path' | 'size'>, fields: readonly DeltaField[], signal?: AbortSignal,
): Promise<ArrayLike<unknown>[][] | undefined> {
  const reader = await openFlatColumns(storage, file, fields, signal);
  if (!reader) {return;}
  const groups: ArrayLike<unknown>[][] = [];
  for await (const group of reader) {
    if (!group) {return;}
    groups.push(group);
  }
  return groups;
}

interface RowSelection {
  readonly signal?: AbortSignal | undefined;
  readonly limit?: number | undefined;
  readonly physicalFilter?: ((index: number) => boolean) | undefined;
  readonly onRowCount?: (count: bigint) => void;
  readonly onPhysicalRow?: ((index: number) => void) | undefined;
  readonly onMaskedRow?: ((index: number) => void) | undefined;
  readonly unmappedFields?: ReadonlySet<DeltaField> | undefined;
  /** Skip groups by statistics when the caller does its own row matching. */
  readonly groupFilter?: RowScanFilter['mayMatch'];
  readonly filter?: {
    readonly fileOnly?: boolean;
    readonly projection: ReadonlySet<DeltaField>;
    readonly nullOnly: ReadonlySet<DeltaField>;
    readonly nullColumn?: string | undefined;
    bindColumns(readers: (field: DeltaField) => (index: number) => unknown): (index: number) => boolean | null;
    readonly mayMatch?: RowScanFilter['mayMatch'];
  } | undefined;
}

type ColumnBind = (values: ArrayLike<unknown>) => (index: number) => unknown;

interface BoundColumn {
  readonly field: DeltaField;
  readonly name?: string;
  readonly bind: ColumnBind;
}

interface BatchReadContext {
  readonly file: Awaited<ReturnType<typeof parquetFile>>;
  readonly metadata: FileMetaData;
  readonly mask?: RowMask;
  readonly projection: BoundColumn[];
  readonly columns: string[];
  readonly readMetadata?: Awaited<ReturnType<typeof projectedFooter>>['metadata'];
  readonly groupSizes: number[];
  readonly nodes: ReadonlyMap<DeltaField, SchemaTree>;
  readonly orderedFields: ReadonlySet<SchemaElement>;
  readonly groupFilter: RowScanFilter['mayMatch'];
  readonly filter?: RowSelection['filter'];
  readonly physicalFilter?: RowSelection['physicalFilter'];
  readonly onPhysicalRow?: RowSelection['onPhysicalRow'];
  readonly onMaskedRow?: RowSelection['onMaskedRow'];
  readonly signal?: RowSelection['signal'];
}

interface RowCursor {
  remaining: number;
  done: boolean;
}

function bindProjection(
  fields: readonly DeltaField[], partitions: readonly string[], mode: ColumnMappingMode,
  tree: Awaited<ReturnType<typeof dataFooter>>['tree'], partitionValues: AddFile['partitionValues'],
  unmapped: DeltaField | undefined, unmappedFields: ReadonlySet<DeltaField> | undefined,
): BoundColumn[] {
  return fields.map((field) => {
    if (partitions.includes(field.name)) {
      const name = physicalName(field, mode);
      const partitionValue = partitionValues[name];
      if (!Object.hasOwn(partitionValues, name) || partitionValue === undefined) {
        throw new DeltaError('CORRUPT_DATA', `Missing Delta partition value for ${field.name}`);
      }
      const value = parsePartition(partitionValue, field);
      return { field, bind: () => () => value };
    }
    const node = resolveField(field, tree.children, field === unmapped || unmappedFields?.has(field) ? 'none' : mode);
    if (!node) {return { field, bind: () => () => null };}
    const name = node.element.name;
    const read = bindReadValue(field.type, node, mode);
    return { field, name, bind: (values) => (index) => read(values[index]) };
  });
}

function batchColumns(projection: readonly BoundColumn[]): string[] {
  return [...new Set(projection.flatMap(({ name }) => name === undefined ? [] : [name]))];
}

async function prepareBatchRead(
  storage: DeltaStorage, fileAction: Pick<AddFile, 'path' | 'partitionValues' | 'size' | 'deletionVector'>,
  fields: readonly DeltaField[], partitions: readonly string[], mode: ColumnMappingMode, unmapped: DeltaField | undefined,
  selection: RowSelection,
): Promise<BatchReadContext> {
  const { path, size, partitionValues, deletionVector } = fileAction;
  const file = await parquetFile(storage, path, size, selection.signal);
  const footer = await dataFooter(file, storage, path, Boolean(selection.groupFilter || selection.filter?.mayMatch));
  const mask = deletionVector ? await deletionMask(storage, deletionVector, selection.signal) : undefined;
  const count = parquetRowCount(footer.metadata);
  mask?.assertFits(footer.metadata.num_rows);
  const projection = bindProjection(fields, partitions, mode, footer.tree, partitionValues, unmapped, selection.unmappedFields);
  const columns = batchColumns(projection);
  const projected = columns.length ? projectedFooter(footer) : undefined;
  const groupSizes = projected ? footer.metadata.row_groups.map((group) => Number(group.num_rows)) : [count];
  if (groupSizes.some((size) => !Number.isSafeInteger(size) || size < 0)) {
    throw new DeltaError('CORRUPT_DATA', 'Parquet row group size exceeds the supported range');
  }
  // A single decoded group can disprove a match for the whole file. With multiple
  // groups we must keep earlier rows in case a later group needs a rewrite.
  const filter = selection.filter?.fileOnly && groupSizes.length !== 1 ? undefined : selection.filter;
  const groupFilter = selection.groupFilter ?? filter?.mayMatch;
  const nodes = new Map<DeltaField, SchemaTree>();
  if (groupFilter) {
    for (const { field, name } of projection) {
      const node = name === undefined ? undefined : footer.tree.children.find(({ element }) => element.name === name);
      if (node) {nodes.set(field, node);}
    }
  }
  return {
    file, metadata: footer.metadata, ...(mask ? { mask } : {}), projection, columns,
    ...(projected ? { readMetadata: projected.metadata } : {}),
    groupSizes, nodes, orderedFields: footer.orderedFields ?? new Set(), groupFilter,
    ...(filter ? { filter } : {}),
    ...(selection.physicalFilter ? { physicalFilter: selection.physicalFilter } : {}),
    ...(selection.onPhysicalRow ? { onPhysicalRow: selection.onPhysicalRow } : {}),
    ...(selection.onMaskedRow ? { onMaskedRow: selection.onMaskedRow } : {}),
    ...(selection.signal ? { signal: selection.signal } : {}),
  };
}

async function readGroupChunks(
  context: BatchReadContext, groupIndex: number, groupSize: number,
): Promise<Map<string, ColumnData[]>> {
  if (!groupSize || !context.readMetadata || !context.columns.length) {
    return new Map();
  }
  return readGroupColumnChunks(
    context.file,
    context.readMetadata,
    groupIndex,
    context.columns,
    context.signal,
  );
}

interface GroupProjection {
  readonly columns: readonly { name: string; get: (index: number) => unknown }[];
  readonly select?: (index: number) => boolean | null;
}

async function projectGroup(
  context: BatchReadContext, groupIndex: number, physicalRow: number, groupSize: number,
): Promise<GroupProjection | undefined> {
  const group = context.metadata.row_groups[groupIndex];
  if (group && context.groupFilter && !context.groupFilter((field) => {
    const node = context.nodes.get(field);
    return parquetGroupStatistics(field, node, group, node !== undefined && context.orderedFields.has(node.element));
  })) {
    // A replacement vector must carry forward deletes even in groups skipped by the predicate.
    if (context.mask && context.onMaskedRow) {
      for (let position = physicalRow; position < physicalRow + groupSize; position++) {
        if (context.mask.has(position)) {context.onMaskedRow(position);}
      }
    }
    return;
  }
  const chunks = await readGroupChunks(context, groupIndex, groupSize);
  const rowEnd = physicalRow + groupSize;
  const accessors = context.projection.map(({ field, name, bind }) => ({
    field, get: bind(name === undefined ? [] : columnValues(chunks.get(name), physicalRow, rowEnd)),
  }));
  const output = context.filter ? accessors.filter(({ field }) => context.filter?.projection.has(field)) : accessors;
  const columns = output.map(({ field, get }) => ({ name: field.name, get }));
  const byField = context.filter && new Map(accessors.map(({ field, get }) => [field, get]));
  const select = context.filter?.bindColumns((field) => requireDefined(requireDefined(byField).get(field)));
  if (select && context.filter?.fileOnly) {
    for (let index = 0; index < groupSize; index++) {
      if (!context.mask?.has(physicalRow + index) && select(index) === true) {return { columns };}
    }
    return;
  }
  return { columns, ...(select ? { select } : {}) };
}

function appendCandidate(
  batch: Row[], index: number, physicalRow: number, project: (index: number) => Row,
  context: BatchReadContext, cursor: RowCursor, select?: (index: number) => boolean | null,
): boolean {
  const position = physicalRow + index;
  if (context.mask?.has(position)) {context.onMaskedRow?.(position); return false;}
  if (context.physicalFilter && !context.physicalFilter(position)) {return false;}
  if (select && select(index) !== true) {return false;}
  context.onPhysicalRow?.(position);
  batch.push(project(index));
  cursor.remaining--;
  cursor.done = cursor.remaining === 0;
  return cursor.done;
}

async function* groupBatches(
  context: BatchReadContext, groupIndex: number, physicalRow: number, groupSize: number, cursor: RowCursor,
): AsyncGenerator<Row[], void, unknown> {
  const projection = await projectGroup(context, groupIndex, physicalRow, groupSize);
  if (!projection) {return;}
  const project = projectRows(projection.columns);
  for (let start = 0; start < groupSize; start += 4096) {
    const batch: Row[] = [];
    const end = Math.min(start + 4096, groupSize);
    for (let index = start; index < end; index++) {
      if (appendCandidate(batch, index, physicalRow, project, context, cursor, projection.select)) {break;}
    }
    if (batch.length) {yield batch;}
    if (cursor.done) {return;}
  }
}

export interface ColumnRange {
  readonly columns: GroupProjection['columns'];
  readonly start: number;
  readonly length: number;
  readonly indices?: readonly number[];
}

// Keep selections bounded even when a file contains only partition columns.
function* groupRanges(
  { columns, select }: GroupProjection, mask: RowMask | undefined, physicalRow: number, size: number, remaining: number,
): Generator<ColumnRange, void, unknown> {
  for (let start = 0; start < size && remaining > 0; start += 4096) {
    const end = Math.min(start + 4096, size);
    if (!mask && !select) {
      const length = Math.min(end - start, remaining);
      yield { columns, start, length };
      remaining -= length;
      continue;
    }
    const indices: number[] = [];
    for (let index = start; index < end; index++) {
      if (mask?.has(physicalRow + index) || (select && select(index) !== true)) {continue;}
      indices.push(index);
      if (--remaining === 0) {break;}
    }
    if (indices.length) {yield { columns, start: 0, length: indices.length, indices };}
  }
}

export async function* readColumnRanges(
  storage: DeltaStorage, file: AddFile, fields: readonly DeltaField[], partitions: readonly string[],
  mode: ColumnMappingMode, selection: Pick<RowSelection, 'filter' | 'groupFilter' | 'limit' | 'signal'>,
): AsyncGenerator<ColumnRange, void, unknown> {
  try {
    const context = await prepareBatchRead(storage, file, fields, partitions, mode, undefined, selection);
    let remaining = selection.limit ?? Infinity;
    let physicalRow = 0;
    for (const [groupIndex, size] of context.groupSizes.entries()) {
      const group = await projectGroup(context, groupIndex, physicalRow, size);
      const base = physicalRow;
      physicalRow += size;
      if (!group) {continue;}
      for (const range of groupRanges(group, context.mask, base, size, remaining)) {
        yield range;
        remaining -= range.length;
        if (remaining === 0) {return;}
      }
    }
  } catch (error) {
    throw normalizeParquetError(error);
  }
}

export async function* readDataBatches(
  storage: DeltaStorage,
  fileAction: Pick<AddFile, 'path' | 'partitionValues' | 'size' | 'deletionVector'>,
  fields: readonly DeltaField[],
  partitions: readonly string[],
  mode: ColumnMappingMode,
  unmapped?: DeltaField,
  { onRowCount, ...selection }: RowSelection = {},
): AsyncGenerator<Row[], void, unknown> {
  try {
    const context = await prepareBatchRead(storage, fileAction, fields, partitions, mode, unmapped, selection);
    onRowCount?.(context.metadata.num_rows);
    const cursor: RowCursor = { remaining: selection.limit ?? Infinity, done: false };
    let physicalRow = 0;
    for (const [groupIndex, groupSize] of context.groupSizes.entries()) {
      for await (const batch of groupBatches(context, groupIndex, physicalRow, groupSize, cursor)) {yield batch;}
      if (cursor.done) {return;}
      physicalRow += groupSize;
    }
  } catch (error) {
    throw normalizeParquetError(error);
  }
}

export async function* readDataRows(...args: Parameters<typeof readDataBatches>): AsyncGenerator<Row, void, unknown> {
  for await (const batch of readDataBatches(...args)) {yield* batch;}
}

