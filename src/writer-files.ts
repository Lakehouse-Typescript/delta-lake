import { DeltaError, requireDefined } from './errors.js';
import { types } from 'node:util';
import { flatColumnNormalizer, flatRowNormalizer } from './flat-row-normalizer.js';
import { ClusteringStatisticsCollector } from './clustering.js';
import type { ClusteringColumn, ClusteringStatistics } from './clustering.js';
import type { EncodedParquet, WriteColumn } from './parquet-write-types.js';
import { prepareDataWriter } from './parquet.js';
import type { ParquetWriteOptions } from './parquet-write-options.js';
import { physicalName } from './protocol.js';
import type { AddFile, ColumnMappingMode } from './protocol.js';
import { isRecord, maxLong, minLong, normalizeValue, serializePartition, VARIANT_NULL } from './schema.js';
import type { DeltaField, DeltaSchema, Row } from './schema.js';
import { hasIdleCompressionWorker, prepareCompressionWorkers } from './snappy-workers.js';

export interface ColumnarAppend {
  readonly rowCount: number;
  readonly columns: Readonly<Record<string, ArrayLike<unknown>>>;
}

export type CompactionBatch = { readonly rows: readonly Row[] } | { readonly file: PreparedFile } | { readonly columnar: ColumnarAppend };

export interface PreparedFile {
  values: AddFile['partitionValues'];
  rowCount: number;
  clusteringStatistics?: ClusteringStatistics;
  encode(): EncodedParquet | Promise<EncodedParquet>;
}

const parallelRows = 65_536;

const capturedColumnarInputs = new WeakSet<ColumnarAppend>();

export function captureColumnarInput(input: ColumnarAppend): ColumnarAppend {
  if (capturedColumnarInputs.has(input)) {return input;}
  const { rowCount, columns } = input;
  if (!Number.isSafeInteger(rowCount) || rowCount < 0) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta columnar row count');}
  if (!isRecord(columns)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta column vectors by name');}
  const entries: [string, ArrayLike<unknown>][] = [];
  for (const [name, vector] of Object.entries(columns)) {
    if (vector === undefined) {continue;}
    if (vector === null || typeof vector !== 'object' || vector.length !== rowCount) {
      throw new DeltaError('INVALID_ARGUMENT', `Column ${name} has an invalid vector length`);
    }
    let values: Int32Array | BigInt64Array | unknown[];
    if (types.isInt32Array(vector)) {values = new Int32Array(vector);}
    else if (types.isBigInt64Array(vector)) {values = new BigInt64Array(vector);}
    else {values = Array.from({ length: rowCount }, (_, index) => vector[index]);}
    if (values.length !== rowCount) {throw new DeltaError('INVALID_ARGUMENT', `Column ${name} has an invalid vector length`);}
    entries.push([name, values]);
  }
  const captured: ColumnarAppend = { rowCount, columns: Object.fromEntries(entries) };
  capturedColumnarInputs.add(captured);
  return captured;
}

export function captureColumns(input: ColumnarAppend, schema: DeltaSchema): WriteColumn[] {
  const { rowCount, columns } = input;
  if (!Number.isSafeInteger(rowCount) || rowCount < 0) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta columnar row count');}
  if (!isRecord(columns)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta column vectors by name');}
  const fields = schema.fields;
  if (fields.some(({ type }) => type !== 'integer' && type !== 'long' && type !== 'string' && type !== 'variant')) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'Columnar append currently supports integer, long, string and Variant fields');
  }
  const allowed = new Set(fields.map(({ name }) => name));
  for (const key of Object.keys(columns)) {if (!allowed.has(key)) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${key}`);}}
  const owned = capturedColumnarInputs.has(input);
  return fields.map((field) => captureFieldColumn(field, columns[field.name], rowCount, owned));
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
  switch (field.type) {
    case 'long': return normalizeLongColumn(field, vector, rowCount);
    case 'integer': return normalizeIntegerColumn(field, vector, rowCount);
    case 'string': return normalizeStringColumn(field, vector, rowCount);
    case 'variant': return normalizeVariantColumn(field, vector, rowCount);
    default: throw new DeltaError('UNSUPPORTED_FEATURE', 'Unsupported Delta columnar field type');
  }
}

function normalizeLongColumn(field: DeltaField, vector: ArrayLike<unknown> | undefined, rowCount: number): unknown[] {
  return Array.from({ length: rowCount }, (_, index) => {
    const value = vector?.[index];
    if (typeof value === 'number' && Number.isSafeInteger(value) || typeof value === 'bigint' && value >= minLong && value <= maxLong) {
      return value;
    }
    return normalizeValue(value, 'long', field.nullable);
  });
}

function normalizeIntegerColumn(field: DeltaField, vector: ArrayLike<unknown> | undefined, rowCount: number): unknown[] {
  return Array.from({ length: rowCount }, (_, index) => {
    const value = vector?.[index];
    if (typeof value === 'number' && (value | 0) === value) {return value;}
    return normalizeValue(value, 'integer', field.nullable);
  });
}

function normalizeStringColumn(field: DeltaField, vector: ArrayLike<unknown> | undefined, rowCount: number): unknown[] {
  return Array.from({ length: rowCount }, (_, index) => {
    const value = vector?.[index];
    if (typeof value === 'string') {return value;}
    if (value == null && field.nullable) {return null;}
    return normalizeValue(value, 'string', field.nullable);
  });
}

function normalizeVariantColumn(field: DeltaField, vector: ArrayLike<unknown> | undefined, rowCount: number): unknown[] {
  return Array.from({ length: rowCount }, (_, index) => {
    const normalized = normalizeValue(vector?.[index], 'variant', field.nullable);
    if (normalized === VARIANT_NULL) {return null;}
    if (normalized === null) {return undefined;}
    return normalized;
  });
}

export function rowsFromColumns(input: ColumnarAppend, schema: DeltaSchema): Row[] {
  const { rowCount, columns } = input;
  if (!Number.isSafeInteger(rowCount) || rowCount < 0) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta columnar row count');}
  if (!isRecord(columns)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected Delta column vectors by name');}
  if (schema.fields.some(({ type }) => type !== 'integer' && type !== 'long' && type !== 'string' && type !== 'variant')) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'Columnar append currently supports integer, long, string and Variant fields');
  }
  const vectors: [string, ArrayLike<unknown>][] = [];
  const names = new Set(schema.fields.map((field) => field.name));
  for (const [name, vector] of Object.entries(columns)) {
    if (!names.has(name)) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${name}`);}
    if (vector === undefined) {continue;}
    if (!vector || typeof vector !== 'object' || vector.length !== rowCount) {
      throw new DeltaError('INVALID_ARGUMENT', `Column ${name} has an invalid vector length`);
    }
    vectors.push([name, vector]);
  }
  return Array.from({ length: rowCount }, (_, row) => Object.fromEntries(vectors.map(([name, vector]) => [name, vector[row]])));
}

export function prepareColumnarFiles(input: ColumnarAppend, schema: DeltaSchema, fields: readonly DeltaField[],
  partitions: readonly DeltaField[], mapping: ColumnMappingMode, maxRows: number, options: ParquetWriteOptions,
  clusteringColumns: readonly ClusteringColumn[], statisticsColumns: readonly ClusteringColumn[],
): PreparedFile[] {
  const { rowCount } = input;
  const vectors = captureColumns(input, schema);
  const plan = prepareDataWriter(fields, mapping, undefined, options);
  const positions = new Map(schema.fields.map((field, position) => [field, position]));
  const dataColumns = fields.map((field) => requireDefined(vectors[requireDefined(positions.get(field))]));
  if (Math.min(rowCount, maxRows) >= parallelRows) {prepareCompressionWorkers();}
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
      encode: () => count >= parallelRows && hasIdleCompressionWorker()
        ? plan.encodeParallel(data, count) : plan.encode(data, count),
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
    const tuple = single ? undefined : route.map(({ vector, field }) => serializePartition(vector[row], field));
    const key = single ? serializePartition(single.vector[row], single.field) : JSON.stringify(tuple);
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
  const plan = prepareDataWriter(fields, mapping, undefined, options);
  const bind = !partitions.length && flatColumnNormalizer(schema);
  if (bind) {
    const length = rows.length;
    const sizeHint = Number.isSafeInteger(length) ? length : 0;
    if (Math.min(sizeHint, maxRows) >= parallelRows) {prepareCompressionWorkers();}
    const files: PreparedFile[] = [];
    let current: PreparedFile | undefined;
    let append: ((row: Row, at: number) => void) | undefined;
    for (const row of rows) {
      if (!current || current.rowCount === maxRows) {
        const capacity = Math.min(100_000, maxRows, Math.max(0, sizeHint - files.length * maxRows));
        const columns = fields.map(() => new Array<unknown>(capacity));
        const file: PreparedFile = {
          values: {}, rowCount: 0,
          encode: () => {
            if (requireDefined(columns[0]).length !== file.rowCount) {
              for (const column of columns) {column.length = file.rowCount;}
            }
            return file.rowCount >= parallelRows && hasIdleCompressionWorker()
              ? plan.encodeParallel(columns, file.rowCount) : plan.encode(columns, file.rowCount);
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
    normalize(row, values);
    const partitionValues = partitionColumns.length > 1
      ? partitionColumns.map(([index, , field]) => serializePartition(values[index], field)) : undefined;
    let key: string | null;
    if (singlePartition) {key = serializePartition(values[singlePartition[0]], singlePartition[2]);}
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
