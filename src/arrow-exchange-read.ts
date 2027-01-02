import type { DataType, Vector } from 'arrow-typescript';
import { DeltaError } from './errors.js';
import { mapFromPairs } from './map-entries.js';
import { preserveParquetVariant } from './variant.js';
import {
  dateFromEpochDays, decimalString, decimalType, isRecord, setRowValue, timestampParsers, VARIANT_NULL,
} from './schema.js';
import type { DeltaSchema, DeltaType, Row } from './schema.js';
import type { ArrowBatch } from './arrow-types.js';
import { decodeVariant as parquetDecodeVariant } from 'parquet-typescript/variant';
import type { StreamingBatch } from './streaming-batches.js';
import type { ColumnarBatch } from './writer.js';

type ArrowVector = Vector<DataType>;

function isArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

type Decoder = (value: unknown) => unknown;

function decodeMap(value: unknown, key: Decoder, item: Decoder): Map<unknown, unknown> {
  if (!isArray(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow map');}
  return mapFromPairs(value.map(entry => {
    if (!isArray(entry) || entry.length !== 2) {
      throw new DeltaError('INVALID_ARGUMENT', 'Expected an Arrow map entry with a key and value');
    }
    return [key(entry[0]), item(entry[1])];
  }));
}

function decodeDate(value: unknown): unknown {
  if (value == null) {return null;}
  if (typeof value !== 'number' || !Number.isInteger(value)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Expected Arrow date32 days');
  }
  return dateFromEpochDays(value);
}

function decodeVariant(value: unknown): unknown {
  if (value == null) {return null;}
  if (!isRecord(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow Variant');}
  const { metadata, value: bytes } = value;
  if (!(metadata instanceof Uint8Array) || !(bytes instanceof Uint8Array)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Arrow Variant requires binary metadata and value fields');
  }
  const encoded = { metadata, value: bytes };
  const decoded = parquetDecodeVariant(encoded);
  return preserveParquetVariant(decoded === null ? VARIANT_NULL : decoded, encoded);
}

type ArrowSchemaVector = { field: DeltaSchema['fields'][number]; vector: ArrowVector; decode: Decoder };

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
    const decode = arrowDecoder(vector.type, deltaField.type, field.name);
    return { field: deltaField, vector, decode };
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
    for (const { field, vector, decode } of vectors) {
      setRowValue(row, field.name, decode(vector.get(rowIndex)));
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

const identity: Decoder = (value) => value ?? null;

function scalarDecoder(actual: DataType, type: Extract<DeltaType, string>, path: string): Decoder {
  if (actual === primitives[type]) {
    return type === 'date' ? decodeDate : identity;
  }
  if (typeof actual === 'string') {return invalidArrowType(path);}
  if (type === 'timestamp' || type === 'timestamp_ntz') {
    // Zoned Arrow values already count from the UTC epoch. The zone only affects display.
    if (actual.kind !== 'timestamp' || Boolean(actual.timezone) !== (type === 'timestamp')) {
      return invalidArrowType(path);
    }
    const unit = actual.unit;
    if (unit === 'us') {return identity;}
    if (unit !== 's' && unit !== 'ms' && unit !== 'ns') {return invalidArrowType(path);}
    return (value) => {
      if (value == null) {return null;}
      if (typeof value !== 'bigint') {return invalidArrowType(path);}
      if (unit === 'ns' && value % 1000n !== 0n) {
        throw new DeltaError('INVALID_ARGUMENT', `Arrow column ${path} exceeds microsecond precision`);
      }
      const micros = unit === 'ns' ? value / 1000n : value * (unit === 's' ? 1000000n : 1000n);
      return timestampParsers.timestampFromMicroseconds(micros);
    };
  }
  if (type === 'variant' && actual.kind === 'struct' && actual.fields.length === 2
    && ['metadata', 'value'].every((name) => actual.fields.some((f) => f.name === name && f.type === 'binary'))) {return decodeVariant;}
  const decimal = decimalType(type);
  if (decimal && actual.kind === 'decimal' && actual.bitWidth === 128
    && actual.precision === decimal.precision && actual.scale === decimal.scale) {
    return (value) => {
      if (value == null) {return null;}
      if (typeof value !== 'bigint') {throw new DeltaError('INVALID_ARGUMENT', 'Expected an unscaled Arrow decimal');}
      return decimalString(value, decimal.scale);
    };
  }
  return invalidArrowType(path);
}

// Resolve nested types once per batch, including independent units for each timestamp.
function arrowDecoder(actual: DataType, type: DeltaType, path: string): Decoder {
  if (actual === 'null') {return identity;}
  if (typeof type === 'string') {return scalarDecoder(actual, type, path);}
  if (typeof actual === 'string') {return invalidArrowType(path);}
  if (type.type === 'struct' && actual.kind === 'struct') {
    if (actual.fields.length !== type.fields.length) {return invalidArrowType(path);}
    const fields = type.fields.map((field) => {
      const child = actual.fields.find((f) => f.name === field.name);
      if (!child) {return invalidArrowType(`${path}.${field.name}`);}
      return { name: field.name, decode: arrowDecoder(child.type, field.type, `${path}.${field.name}`) };
    });
    return (value) => {
      if (value == null) {return null;}
      if (!isRecord(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow struct');}
      return Object.fromEntries(fields.map(({ name, decode }) => [name, decode(value[name])]));
    };
  }
  if (type.type === 'array' && actual.kind === 'list') {
    const decode = arrowDecoder(actual.child.type, type.elementType, `${path}[]`);
    return (value) => {
      if (value == null) {return null;}
      if (!isArray(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow array');}
      return value.map(decode);
    };
  }
  if (type.type === 'map' && actual.kind === 'map') {
    const entries = actual.child.type;
    if (typeof entries === 'string' || entries.kind !== 'struct') {return invalidArrowType(path);}
    const [key, value] = entries.fields;
    if (entries.fields.length !== 2 || !key || !value) {return invalidArrowType(path);}
    const decodeKey = arrowDecoder(key.type, type.keyType, `${path}.key`);
    const decodeItem = arrowDecoder(value.type, type.valueType, `${path}.value`);
    return (input) => input == null ? null : decodeMap(input, decodeKey, decodeItem);
  }
  return invalidArrowType(path);
}

export function arrowBatchToColumnar(batch: ArrowBatch, schema: DeltaSchema): ColumnarBatch {
  const { rowCount, vectors } = arrowBatchVectors(batch, schema);
  const vectorsByName = new Map(vectors.map((entry) => [entry.field.name, entry]));
  return {
    rowCount,
    columns: Object.fromEntries(schema.fields.map((field) => {
      const entry = vectorsByName.get(field.name);
      return [field.name, Array.from({ length: rowCount }, (_, index) =>
        entry === undefined ? undefined : entry.decode(entry.vector.get(index)))];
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
    const columns = Object.fromEntries(vectors.map(({field, vector, decode}) => [
      field.name, {length: rowCount, get: (index: number) => decode(vector.get(index))},
    ]));
    yield {rowCount, columns};
  }
}
