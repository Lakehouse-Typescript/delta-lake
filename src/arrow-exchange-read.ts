import type { DataType, Vector } from 'arrow-typescript';
import { DeltaError } from './errors.js';
import { mapFromPairs } from './map-entries.js';
import { preserveParquetVariant } from './variant.js';
import {
  dateFromEpochDays, decimalString, decimalType, isRecord, setRowValue, VARIANT_NULL,
} from './schema.js';
import type { DeltaSchema, DeltaType, Row } from './schema.js';
import type { ArrowBatch } from './arrow-types.js';
import { variantDecode } from 'parquet-typescript/internal';
import type { StreamingBatch } from './streaming-batches.js';
import type { ColumnarBatch } from './writer.js';

type ArrowVector = Vector<DataType>;

function isArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

function decodeMap(value: unknown, keyType: DeltaType, valueType: DeltaType): Map<unknown, unknown> {
  if (!isArray(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow map');}
  return mapFromPairs(value.map(entry => {
    if (!isArray(entry) || entry.length !== 2) {
      throw new DeltaError('INVALID_ARGUMENT', 'Expected an Arrow map entry with a key and value');
    }
    return [decodeValue(entry[0], keyType), decodeValue(entry[1], valueType)];
  }));
}

function decodeValue(value: unknown, type: DeltaType): unknown {
  if (value == null) {return null;}
  if (typeof type !== 'string') {
    if (type.type === 'array') {
      if (!Array.isArray(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow array');}
      return value.map((item: unknown) => decodeValue(item, type.elementType));
    }
    if (type.type === 'map') {
      return decodeMap(value, type.keyType, type.valueType);
    }
    if (!isRecord(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow struct');}
    return Object.fromEntries(type.fields.map((f) => [f.name, decodeValue(value[f.name], f.type)]));
  }
  const decimal = decimalType(type);
  if (decimal) {
    if (typeof value !== 'bigint') {throw new DeltaError('INVALID_ARGUMENT', 'Expected an unscaled Arrow decimal');}
    return decimalString(value, decimal.scale);
  }
  if (type === 'date') {
    if (typeof value !== 'number' || !Number.isInteger(value)) {
      throw new DeltaError('INVALID_ARGUMENT', 'Expected Arrow date32 days');
    }
    return dateFromEpochDays(value);
  }
  if (type === 'variant') {
    if (!isRecord(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow Variant');}
    const { metadata, value: bytes } = value;
    if (!(metadata instanceof Uint8Array) || !(bytes instanceof Uint8Array)) {
      throw new DeltaError('INVALID_ARGUMENT', 'Arrow Variant requires binary metadata and value fields');
    }
    const encoded = { metadata, value: bytes };
    const decoded = variantDecode.decodeVariant(encoded);
    return preserveParquetVariant(decoded === null ? VARIANT_NULL : decoded, encoded);
  }
  return value;
}

function arrowValue(vector: ArrowVector, index: number, type: DeltaType): unknown {
  return decodeValue(vector.get(index), type);
}

type ArrowSchemaVector = { field: DeltaSchema['fields'][number]; vector: ArrowVector };

function arrowBatchVectors(batch: ArrowBatch, schema: DeltaSchema): { rowCount: number; vectors: ArrowSchemaVector[] } {
  if (!batch || !isArray(batch.columns) || !isArray(batch.schema?.fields)
    || !Number.isSafeInteger(batch.numRows) || batch.numRows < 0 || typeof batch.getChild !== 'function') {
    throw new DeltaError('INVALID_ARGUMENT', 'Expected an Apache Arrow RecordBatch');
  }
  const fields = new Map(schema.fields.map((field) => [field.name, field]));
  const vectors = batch.schema.fields.map((field) => {
    const deltaField = fields.get(field.name);
    const vector = batch.getChild(field.name);
    if (!deltaField || !vector) {
      throw new DeltaError('INVALID_ARGUMENT', `Arrow input contains unknown or duplicate column ${field.name}`);
    }
    assertArrowType(vector.type, deltaField.type, field.name);
    return { field: deltaField, vector };
  });
  if (new Set(batch.schema.fields.map((field) => field.name)).size !== batch.schema.fields.length) {
    throw new DeltaError('INVALID_ARGUMENT', 'Arrow input contains duplicate column names');
  }
  return { rowCount: batch.numRows, vectors };
}

export function arrowBatchToRows<RowType extends object = Row>(batch: ArrowBatch, schema: DeltaSchema): RowType[] {
  const { rowCount, vectors } = arrowBatchVectors(batch, schema);
  return Array.from({ length: rowCount }, (_, rowIndex) => {
    const row: Row = {};
    for (const { field, vector } of vectors) {
      setRowValue(row, field.name, arrowValue(vector, rowIndex, field.type));
    }
    return row;
  }) as RowType[];
}

function invalidArrowType(path: string): never {
  throw new DeltaError('INVALID_ARGUMENT', `Arrow column ${path} does not match its Delta type`);
}

const primitives: Readonly<Record<string, DataType>> = {
  boolean: 'bool', byte: 'int8', short: 'int16', integer: 'int32', long: 'int64',
  float: 'float32', double: 'float64', string: 'utf8', binary: 'binary', date: 'date32',
};

function assertArrowScalar(actual: DataType, type: Extract<DeltaType, string>, path: string): void {
  if (actual === primitives[type]) {return;}
  if (typeof actual === 'string') {return invalidArrowType(path);}
  if (type === 'timestamp' || type === 'timestamp_ntz') {
    if (actual.kind === 'timestamp' && actual.unit === 'us'
      && actual.timezone === (type === 'timestamp' ? 'UTC' : undefined)) {return;}
  }
  if (type === 'variant' && actual.kind === 'struct' && actual.fields.length === 2
    && ['metadata', 'value'].every((name) => actual.fields.some((f) => f.name === name && f.type === 'binary'))) {return;}
  const decimal = decimalType(type);
  if (decimal && actual.kind === 'decimal' && actual.bitWidth === 128
    && actual.precision === decimal.precision && actual.scale === decimal.scale) {return;}
  return invalidArrowType(path);
}

function assertArrowType(actual: DataType, type: DeltaType, path: string): void {
  if (actual === 'null') {return;}
  if (typeof type === 'string') {return assertArrowScalar(actual, type, path);}
  if (typeof actual === 'string') {return invalidArrowType(path);}
  if (type.type === 'struct' && actual.kind === 'struct') {
    if (actual.fields.length !== type.fields.length) {return invalidArrowType(path);}
    for (const field of type.fields) {
      const child = actual.fields.find((f) => f.name === field.name);
      if (!child) {return invalidArrowType(`${path}.${field.name}`);}
      assertArrowType(child.type, field.type, `${path}.${field.name}`);
    }
    return;
  }
  if (type.type === 'array' && actual.kind === 'list') {
    return assertArrowType(actual.child.type, type.elementType, `${path}[]`);
  }
  if (type.type === 'map' && actual.kind === 'map') {
    const entries = actual.child.type;
    if (typeof entries === 'string' || entries.kind !== 'struct') {return invalidArrowType(path);}
    const [key, value] = entries.fields;
    if (entries.fields.length !== 2 || !key || !value) {return invalidArrowType(path);}
    assertArrowType(key.type, type.keyType, `${path}.key`);
    return assertArrowType(value.type, type.valueType, `${path}.value`);
  }
  return invalidArrowType(path);
}

export function arrowBatchToColumnar(batch: ArrowBatch, schema: DeltaSchema): ColumnarBatch {
  const { rowCount, vectors } = arrowBatchVectors(batch, schema);
  const vectorsByName = new Map(vectors.map(({ field, vector }) => [field.name, vector]));
  return {
    rowCount,
    columns: Object.fromEntries(schema.fields.map((field) => {
      const vector = vectorsByName.get(field.name);
      return [field.name, Array.from({ length: rowCount }, (_, index) =>
        vector === undefined ? undefined : arrowValue(vector, index, field.type))];
    })),
  };
}

export async function* arrowBatchesToColumnar(
  batches: AsyncIterable<ArrowBatch, void, unknown> | Iterable<ArrowBatch, void, unknown>,
  schema: DeltaSchema,
): AsyncGenerator<StreamingBatch, void, unknown> {
  for await (const batch of batches) {
    const {rowCount, vectors} = arrowBatchVectors(batch, schema);
    // The coalescer takes ownership one row at a time before we advance the Arrow producer.
    const columns = Object.fromEntries(vectors.map(({field, vector}) => [
      field.name, {length: rowCount, get: (index: number) => arrowValue(vector, index, field.type)},
    ]));
    yield {rowCount, columns};
  }
}
