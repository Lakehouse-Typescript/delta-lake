import { DeltaError, requireDefined } from './errors.js';
import { types } from 'node:util';
import { flatColumnNormalizer, flatRowNormalizer } from './flat-row-normalizer.js';
import { captureWriteValue, checkWriteColumns } from './write-input.js';
import { ClusteringStatisticsCollector } from './clustering.js';
import type { ClusteringColumn, ClusteringStatistics } from './clustering.js';
import type { EncodedParquet, WriteColumn } from './parquet-write-types.js';
import { prepareDataWriter } from './parquet.js';
import type { ParquetWriteOptions } from './parquet-write-options.js';
import { physicalName } from './protocol.js';
import type { Action, AddFile, ColumnMappingMode } from './protocol.js';
import { serializePartitionForWrite } from './partition.js';
import { isRecord, maxLong, minLong, normalizeValue, VARIANT_NULL } from './schema.js';
import type { DeltaField, DeltaSchema, Row } from './schema.js';
import { defaultMaxStringBytes, validateColumnStrings, writeStringValidator } from './write-strings.js';

export interface ColumnarBatch<RowType extends object = Row> {
  readonly rowCount: number;
  readonly columns: Readonly<Partial<{ readonly [Key in keyof RowType]: ArrayLike<RowType[Key]> }>>;
}

export type CompactionBatch = { readonly rows: readonly Row[] } | { readonly file: PreparedFile } | { readonly columnar: ColumnarBatch };

export type RewriteEvent =
  | { readonly type: 'begin'; readonly file: AddFile }
  | { readonly type: 'rows'; readonly rows: readonly Row[] }
  | { readonly type: 'changes'; readonly rows: readonly Row[] }
  | {
    readonly type: 'finish'; readonly file: AddFile; readonly touched: boolean;
    readonly actions?: readonly Action[]; readonly sidecars?: readonly { readonly key: string; readonly bytes: Uint8Array }[];
  };

export interface PreparedFile {
  values: AddFile['partitionValues'];
  rowCount: number;
  clusteringStatistics?: ClusteringStatistics;
  encode(): EncodedParquet | Promise<EncodedParquet>;
}

const capturedColumnarInputs = new WeakSet<ColumnarBatch>();

// Transpose dense integer rows before the first storage await. Inspect data
// descriptors only, so falling back never consumes a getter or custom iterator.
export function captureIntegralRows(rows: readonly object[], { fields }: DeltaSchema): ColumnarBatch | undefined {
  if (types.isProxy(rows) || rows.length < 256 || Object.getPrototypeOf(rows) !== Array.prototype
    || Object.hasOwn(rows, Symbol.iterator) || !fields.length
    || fields.some(({ type }) => type !== 'integer' && type !== 'long')) {return;}
  const vectors = fields.map(({ type }) => type === 'integer' ? new Int32Array(rows.length) : new BigInt64Array(rows.length));
  for (let index = 0; index < rows.length; index++) {
    const row: unknown = Object.getOwnPropertyDescriptor(rows, index)?.value;
    if (typeof row !== 'object' || !row || types.isProxy(row) || Object.getPrototypeOf(row) !== Object.prototype
      || Object.getOwnPropertyNames(row).length !== fields.length || Object.getOwnPropertySymbols(row).length) {return;}
    for (let column = 0; column < fields.length; column++) {
      const field = requireDefined(fields[column]);
      const value: unknown = Object.getOwnPropertyDescriptor(row, field.name)?.value;
      const vector = requireDefined(vectors[column]);
      // Typed arrays silently wrap out-of-range inputs. Defer those to the
      // regular writer for the original column-specific validation errors.
      if (vector instanceof Int32Array) {
        if (typeof value !== 'number' || (value | 0) !== value) {return;}
        vector[index] = value;
      } else {
        if (typeof value !== 'bigint' || value < minLong || value > maxLong) {return;}
        vector[index] = value;
      }
    }
  }
  const columns = Object.fromEntries(fields.map(({ name }, index) => [name, vectors[index]]));
  const batch: ColumnarBatch = { rowCount: rows.length, columns };
  capturedColumnarInputs.add(batch);
  return batch;
}

export function captureColumnarInput(input: ColumnarBatch): ColumnarBatch {
  if (capturedColumnarInputs.has(input)) {return input;}
  const { rowCount, columns } = columnarInputShape(input);
  const entries: [string, ArrayLike<unknown>][] = [];
  for (const [name, vector] of columnVectors(columns, rowCount)) {
    let values: Int32Array | BigInt64Array | unknown[];
    if (types.isInt32Array(vector)) {values = new Int32Array(vector);}
    else if (types.isBigInt64Array(vector)) {values = new BigInt64Array(vector);}
    else {values = Array.from({ length: rowCount }, (_, index) => captureWriteValue(vector[index]));}
    if (values.length !== rowCount) {throw new DeltaError('INVALID_ARGUMENT', `Column ${name} has an invalid vector length`);}
    entries.push([name, values]);
  }
  checkWriteColumns(entries.map(([, values]) => values));
  const captured: ColumnarBatch = { rowCount, columns: Object.fromEntries(entries) };
  capturedColumnarInputs.add(captured);
  return captured;
}

export function captureColumns(input: ColumnarBatch, schema: DeltaSchema): WriteColumn[] {
  if (!supportsColumnarSchema(schema)) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'The columnar fast path supports integer, long, string and Variant fields');
  }
  const { rowCount, columns, fields } = validateColumnarInput(input, schema);
  const owned = capturedColumnarInputs.has(input);
  return fields.map((field) => captureFieldColumn(field, columns[field.name], rowCount, owned));
}

export function supportsColumnarSchema(schema: DeltaSchema): boolean {
  return schema.fields.every(({ type }) => type === 'integer' || type === 'long' || type === 'string' || type === 'variant');
}

function validateColumnarInput(input: ColumnarBatch, schema: DeltaSchema) {
  const { rowCount, columns } = columnarInputShape(input);
  const fields = schema.fields;
  const names = new Set(fields.map(({ name }) => name));
  for (const key of Object.keys(columns)) {
    if (!names.has(key)) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${key}`);}
  }
  return { rowCount, columns, fields };
}

function columnarInputShape(input: ColumnarBatch) {
  if (input == null || typeof input !== 'object') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta columnar batch');}
  const { rowCount, columns } = input;
  if (!Number.isSafeInteger(rowCount) || rowCount < 0) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta columnar row count');}
  if (!isRecord(columns)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta column vectors by name');}
  return { rowCount, columns };
}

function columnVectors(columns: ColumnarBatch['columns'], rowCount: number): [string, ArrayLike<unknown>][] {
  const vectors: [string, ArrayLike<unknown>][] = [];
  for (const [name, vector] of Object.entries(columns)) {
    if (vector === undefined) {continue;}
    if (vector === null || typeof vector !== 'object' || vector.length !== rowCount) {
      throw new DeltaError('INVALID_ARGUMENT', `Column ${name} has an invalid vector length`);
    }
    vectors.push([name, vector]);
  }
  return vectors;
}

function captureFieldColumn(field: DeltaField, supplied: ArrayLike<unknown> | undefined, rowCount: number, owned: boolean): WriteColumn {
  const vector = owned ? supplied : copyTypedColumn(field, supplied);
  if (vector === null || vector !== undefined && (typeof vector !== 'object' || vector.length !== rowCount)) {
    throw new DeltaError('INVALID_ARGUMENT', `Column ${field.name} has an invalid vector length`);
  }
  if (field.type !== 'string' && (types.isInt32Array(vector) || field.type === 'long' && types.isBigInt64Array(vector))) {
    return vector;
  }
  try {
    return normalizeColumnValues(field, vector, rowCount);
  } catch (error) {
    throw new DeltaError('INVALID_ARGUMENT', `Column ${field.name}: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
  }
}

function copyTypedColumn(field: DeltaField, vector: ArrayLike<unknown> | undefined): ArrayLike<unknown> | undefined {
  if ((field.type === 'integer' || field.type === 'long') && types.isInt32Array(vector)) {return new Int32Array(vector);}
  if (field.type === 'long' && types.isBigInt64Array(vector)) {return new BigInt64Array(vector);}
  return vector;
}

function normalizeColumnValues(field: DeltaField, vector: ArrayLike<unknown> | undefined, rowCount: number): unknown[] {
  return Array.from({ length: rowCount }, (_, index) => {
    const value = vector?.[index];
    switch (field.type) {
      case 'long':
        if (typeof value === 'number' && Number.isSafeInteger(value)
          || typeof value === 'bigint' && value >= minLong && value <= maxLong) {return value;}
        break;
      case 'integer': if (typeof value === 'number' && (value | 0) === value) {return value;} break;
      case 'string': if (typeof value === 'string') {return value;} break;
      case 'variant': {
        const normalized = normalizeValue(value, field.type, field.nullable);
        if (normalized === VARIANT_NULL) {return null;}
        if (normalized === null) {return undefined;}
        return normalized;
      }
      default: throw new DeltaError('UNSUPPORTED_FEATURE', 'Unsupported Delta columnar field type');
    }
    return normalizeValue(value, field.type, field.nullable);
  });
}

export function rowsFromColumns(input: ColumnarBatch, schema: DeltaSchema): Row[] {
  const { rowCount, columns } = validateColumnarInput(input, schema);
  const vectors = columnVectors(columns, rowCount);
  return Array.from({ length: rowCount }, (_, row) => Object.fromEntries(vectors.map(([name, vector]) => [name, vector[row]])));
}

export function prepareColumnarFiles(input: ColumnarBatch, schema: DeltaSchema, fields: readonly DeltaField[],
  partitions: readonly DeltaField[], mapping: ColumnMappingMode, maxRows: number, options: ParquetWriteOptions,
  clusteringColumns: readonly ClusteringColumn[], statisticsColumns: readonly ClusteringColumn[],
): PreparedFile[] {
  const { rowCount } = input;
  const vectors = captureColumns(input, schema);
  for (let index = 0; index < schema.fields.length; index++) {
    validateColumnStrings(requireDefined(schema.fields[index]), requireDefined(vectors[index]), options.maxStringBytes ?? defaultMaxStringBytes);
  }
  const plan = prepareDataWriter(fields, mapping, undefined, options);
  const positions = new Map(schema.fields.map((field, position) => [field, position]));
  const dataColumns = fields.map((field) => requireDefined(vectors[requireDefined(positions.get(field))]));
  const files: PreparedFile[] = [];
  const add = (values: AddFile['partitionValues'], data: WriteColumn[], count: number,
    sourceRows: readonly number[] | undefined, sourceStart: number) => {
    let clusteringStatistics: ClusteringStatistics | undefined;
    if (clusteringColumns.length) {
      if (partitions.length || fields.length !== schema.fields.length) {
        throw new DeltaError('INVALID_OPERATION', 'Delta clustering statistics require every unpartitioned table column');
      }
    }
    if (statisticsColumns.length) {
      const statisticsCollector = new ClusteringStatisticsCollector(statisticsColumns);
      for (let row = 0; row < count; row++) {
        statisticsCollector.addValues(statisticsColumns.map((column) => {
          if (column.path.length !== 1) {
            const name = clusteringColumns.some(({ path }) => path.join('\0') === column.path.join('\0'))
              ? 'clustering' : 'statistics';
            throw new DeltaError('INVALID_OPERATION', `Columnar Delta writes require top-level ${name} columns`);
          }
          const schemaPosition = schema.fields.findIndex((field) => field.name === column.path[0]);
          const dataPosition = schemaPosition < 0 ? -1 : fields.indexOf(requireDefined(schema.fields[schemaPosition]));
          const value = dataPosition < 0 ? null : data[dataPosition]?.[row];
          const sourceRow = sourceRows?.[sourceStart + row] ?? sourceStart + row;
          return column.field.type === 'variant' && input.columns[column.path[0] ?? '']?.[sourceRow] === VARIANT_NULL
            ? VARIANT_NULL : value;
        }));
      }
      clusteringStatistics = statisticsCollector.finish();
    }
    files.push({
      values, rowCount: count,
      ...(clusteringStatistics === undefined ? {} : { clusteringStatistics }),
      encode: () => plan.encode(data, count),
    });
  };
  if (!partitions.length) {
    for (let start = 0; start < rowCount;) {
      const end = Math.min(start + maxRows, rowCount);
      const data = end - start === rowCount ? dataColumns : dataColumns.map((vector) =>
        vector instanceof Int32Array || vector instanceof BigInt64Array ? vector.subarray(start, end) : vector.slice(start, end));
      add({}, data, end - start, undefined, start);
      start = end;
    }
    return files;
  }

  const route = partitions.map((field) => ({ field, name: physicalName(field, mapping), vector: requireDefined(vectors[requireDefined(positions.get(field))]) }));
  const single = route.length === 1 ? route[0] : undefined;
  const groups = new Map<string | null, { values: AddFile['partitionValues']; rows: number[] }>();
  for (let row = 0; row < rowCount; row++) {
    const tuple = single ? undefined : route.map(({ vector, field }) => serializePartitionForWrite(vector[row], field));
    const key = single ? serializePartitionForWrite(single.vector[row], single.field) : JSON.stringify(tuple);
    let group = groups.get(key);
    if (!group) {
      group = { values: single ? { [single.name]: key } : Object.fromEntries(route.map(({ name }, index) => [name, requireDefined(tuple)[index] ?? null])), rows: [] };
      groups.set(key, group);
    }
    group.rows.push(row);
  }
  for (const { values, rows } of groups.values()) {
    for (let start = 0; start < rows.length;) {
      const end = Math.min(start + maxRows, rows.length);
      const data = dataColumns.map((vector): WriteColumn => {
        if (vector instanceof Int32Array) {
          const selected = new Int32Array(end - start);
          for (let index = start; index < end; index++) {selected[index - start] = requireDefined(vector[requireDefined(rows[index])]);}
          return selected;
        }
        if (vector instanceof BigInt64Array) {
          const selected = new BigInt64Array(end - start);
          for (let index = start; index < end; index++) {selected[index - start] = requireDefined(vector[requireDefined(rows[index])]);}
          return selected;
        }
        const selected = new Array<unknown>(end - start);
        for (let index = start; index < end; index++) {selected[index - start] = vector[requireDefined(rows[index])];}
        return selected;
      });
      add(values, data, end - start, rows, start);
      start = end;
    }
  }
  return files;
}

export function prepareFlatFiles(
  rows: readonly Row[], schema: DeltaSchema, fields: readonly DeltaField[], partitions: readonly DeltaField[],
  mapping: ColumnMappingMode, maxRows: number, options: ParquetWriteOptions,
): PreparedFile[] {
  const validate = writeStringValidator(schema.fields, options.maxStringBytes ?? defaultMaxStringBytes);
  const plan = prepareDataWriter(fields, mapping, undefined, options);
  const bind = !partitions.length && flatColumnNormalizer(schema);
  if (bind) {
    const length = rows.length;
    const sizeHint = Number.isSafeInteger(length) ? length : 0;
    const files: PreparedFile[] = [];
    let current: PreparedFile | undefined;
    let append: ((row: Row, at: number) => void) | undefined;
    for (const row of rows) {
      validate(row);
      if (!current || current.rowCount === maxRows) {
        const capacity = Math.min(100_000, maxRows, Math.max(0, sizeHint - files.length * maxRows));
        const columns = fields.map(() => new Array<unknown>(capacity));
        const file: PreparedFile = {
          values: {}, rowCount: 0,
          encode: () => {
            if (requireDefined(columns[0]).length !== file.rowCount) {
              for (const column of columns) {column.length = file.rowCount;}
            }
            return plan.encode(columns, file.rowCount);
          },
        };
        files.push(file);
        current = file;
        append = bind(columns);
      }
      requireDefined(append)(row, current.rowCount);
      current.rowCount++;
    }
    return files;
  }
  const normalize = flatRowNormalizer(schema);
  const positions = new Map(schema.fields.map((field, index) => [field, index]));
  const dataPositions = fields.map((field) => requireDefined(positions.get(field)));
  const partitionColumns: (readonly [number, string, DeltaField])[] = partitions.map((field) => [
    requireDefined(positions.get(field)), physicalName(field, mapping), field,
  ]);
  const singlePartition = partitionColumns.length === 1 ? partitionColumns[0] : undefined;
  const values = new Array<unknown>(schema.fields.length);
  const groups = new Map<string | null, { values: AddFile['partitionValues']; files: PreparedFile[];
    data: unknown[][]; current?: PreparedFile }>();
  for (const row of rows) {
    validate(row);
    normalize(row, values);
    const partitionValues = partitionColumns.length > 1
      ? partitionColumns.map(([index, , field]) => serializePartitionForWrite(values[index], field)) : undefined;
    let key: string | null;
    if (singlePartition) {key = serializePartitionForWrite(values[singlePartition[0]], singlePartition[2]);}
    else if (partitionValues) {key = JSON.stringify(partitionValues);}
    else {key = '';}
    let group = groups.get(key);
    if (!group) {
      let values: AddFile['partitionValues'];
      if (singlePartition) {values = { [singlePartition[1]]: key };}
      else if (partitionValues) {
        values = Object.fromEntries(partitionColumns.map(([, name], index) => [name, partitionValues[index] ?? null]));
      } else {values = {};}
      group = { values, files: [], data: [] };
      groups.set(key, group);
    }
    if (!group.current || group.current.rowCount === maxRows) {
      const data = fields.map((): unknown[] => []);
      const file: PreparedFile = {
        values: group.values, rowCount: 0,
        encode: () => plan.encode(data, file.rowCount),
      };
      group.current = file;
      group.files.push(file);
      group.data = data;
    }
    for (let column = 0; column < dataPositions.length; column++) {
      requireDefined(group.data[column]).push(values[requireDefined(dataPositions[column])]);
    }
    group.current.rowCount++;
  }
  return [...groups.values()].flatMap(({ files }) => files);
}
