import { makeVector } from 'apache-arrow';
import { Type } from 'apache-arrow/enum';
import { RecordBatch } from 'apache-arrow/recordbatch';
import type { Data } from 'apache-arrow/data';
import type { Vector } from 'apache-arrow/vector';
import { DateDay, Float32, Float64, TimestampMicrosecond } from 'apache-arrow/type';
import type { DataType } from 'apache-arrow/type';
import { DeltaError } from './errors.js';
import {
  dateFromEpochDays, decimalString, decimalType, setRowValue, VARIANT_NULL,
} from './schema.js';
import type { DeltaSchema, DeltaType, Row } from './schema.js';
import type { ArrowBatch } from './arrow-types.js';
import { variantDecode } from 'parquet-typescript/internal';
import type { ColumnarBatch } from './writer.js';

type ArrowVector = Vector<DataType>;

function dataAt(vector: ArrowVector): Data<DataType> {
  const entry = vector.data[0];
  if (!entry) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow column has no data buffer');}
  return entry;
}

function requiredOffset(entry: Data<DataType>, index: number): number {
  const offsets: unknown = entry.valueOffsets;
  if (!(offsets instanceof Int32Array)) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow list has invalid value offsets');}
  const offset = offsets[index];
  if (offset === undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow list has an incomplete value offset');}
  return offset;
}

function decimalAt(vector: ArrowVector, index: number, scale: number): string {
  const entry = dataAt(vector);
  if (!(entry.values instanceof Uint32Array)) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow decimal has invalid data');}
  const words = entry.values;
  const start = index * 4;
  let unscaled = 0n;
  for (let word = 3; word >= 0; word--) {
    const value = words[start + word];
    if (value === undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow decimal has incomplete data');}
    unscaled = (unscaled << 32n) | BigInt(value);
  }
  if ((unscaled & (1n << 127n)) !== 0n) {unscaled -= 1n << 128n;}
  return decimalString(unscaled, scale);
}

function arrowStructValue(vector: ArrowVector, index: number, type: Extract<DeltaType, { type: 'struct' }>): Row {
  const result: Row = {};
  const entry = dataAt(vector);
  for (const field of type.fields) {
    const childIndex = vector.type.children.findIndex((child) => child.name === field.name);
    const childData = entry.children[childIndex];
    if (!childData) {throw new DeltaError('INVALID_ARGUMENT', `Arrow struct is missing field ${field.name}`);}
    setRowValue(result, field.name, arrowValue(makeVector<DataType>(childData), index, field.type));
  }
  return result;
}

function arrowArrayValue(vector: ArrowVector, index: number, type: Extract<DeltaType, { type: 'array' }>): unknown[] {
  const entry = dataAt(vector);
  const childData = entry.children[0];
  if (!childData) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow list has no child data');}
  const childVector = makeVector<DataType>(childData);
  const start = requiredOffset(entry, index);
  const end = requiredOffset(entry, index + 1);
  return Array.from({ length: end - start }, (_, position) => arrowValue(childVector, start + position, type.elementType));
}

function arrowMapValue(vector: ArrowVector, index: number, type: Extract<DeltaType, { type: 'map' }>): Map<unknown, unknown> {
  const entry = dataAt(vector);
  const entryData = entry.children[0];
  const keysData = entryData?.children[0];
  const valuesData = entryData?.children[1];
  if (!entryData || !keysData || !valuesData) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow map has incomplete entry data');}
  const keys = makeVector<DataType>(keysData);
  const values = makeVector<DataType>(valuesData);
  const start = requiredOffset(entry, index);
  const end = requiredOffset(entry, index + 1);
  const result = new Map<unknown, unknown>();
  for (let position = start; position < end; position++) {
    result.set(arrowValue(keys, position, type.keyType), arrowValue(values, position, type.valueType));
  }
  return result;
}

function nestedArrowValue(vector: ArrowVector, index: number, type: Exclude<DeltaType, string>): unknown {
  if (type.type === 'struct') {return arrowStructValue(vector, index, type);}
  if (type.type === 'array') {return arrowArrayValue(vector, index, type);}
  return arrowMapValue(vector, index, type);
}

function primitiveArrowValue(vector: ArrowVector, index: number, type: string): unknown {
  const decimal = decimalType(type);
  if (decimal) {return decimalAt(vector, index, decimal.scale);}
  if (type === 'date') {
    const entry = dataAt(vector);
    if (!(entry.values instanceof Int32Array)) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow date has invalid data');}
    const value = entry.values[index];
    if (value === undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow date has incomplete data');}
    return dateFromEpochDays(value);
  }
  if (type === 'timestamp' || type === 'timestamp_ntz' || type === 'long') {
    const entry = dataAt(vector);
    if (!(entry.values instanceof BigInt64Array)) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow integer has invalid data');}
    const value = entry.values[index];
    if (value === undefined) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow integer has incomplete data');}
    return value;
  }
  if (type === 'variant') {
    const children = vector.type.children;
    const entry = dataAt(vector);
    const metadataIndex = children.findIndex((child) => child.name === 'metadata');
    const valueIndex = children.findIndex((child) => child.name === 'value');
    const metadataData = entry.children[metadataIndex];
    const valueData = entry.children[valueIndex];
    if (!metadataData || !valueData) {throw new DeltaError('INVALID_ARGUMENT', 'Arrow Variant has incomplete data');}
    const metadata: unknown = makeVector<DataType>(metadataData).get(index);
    const value: unknown = makeVector<DataType>(valueData).get(index);
    if (!(metadata instanceof Uint8Array) || !(value instanceof Uint8Array)) {
      throw new DeltaError('INVALID_ARGUMENT', 'Arrow Variant requires binary metadata and value fields');
    }
    const decoded = variantDecode.decodeVariant({ metadata, value });
    return decoded === null ? VARIANT_NULL : decoded;
  }
  const value: unknown = vector.get(index);
  return value;
}

function arrowValue(vector: ArrowVector, index: number, type: DeltaType): unknown {
  if (!vector.isValid(index)) {return null;}
  if (vector.type.typeId === Type.Dictionary) {
    const entry = dataAt(vector);
    const indices: unknown = entry.values;
    if (!(indices instanceof Int8Array || indices instanceof Int16Array || indices instanceof Int32Array
      || indices instanceof Uint8Array || indices instanceof Uint16Array || indices instanceof Uint32Array
      || indices instanceof BigInt64Array || indices instanceof BigUint64Array) || !entry.dictionary) {
      throw new DeltaError('INVALID_ARGUMENT', 'Arrow dictionary has invalid data');
    }
    const key = Number(indices[index]);
    if (!Number.isSafeInteger(key) || key < 0 || key >= entry.dictionary.length) {
      throw new DeltaError('INVALID_ARGUMENT', 'Arrow dictionary index is out of range');
    }
    return entry.dictionary.data.length === 1
      ? arrowValue(entry.dictionary, key, type)
      : arrowValue(entry.dictionary.slice(key, key + 1), 0, type);
  }
  if (typeof type !== 'string') {return nestedArrowValue(vector, index, type);}
  return primitiveArrowValue(vector, index, type);
}

type ArrowSchemaVector = { field: DeltaSchema['fields'][number]; vector: ArrowVector };

function arrowBatchVectors(batch: ArrowBatch, schema: DeltaSchema): { rowCount: number; vectors: ArrowSchemaVector[] } {
  if (!RecordBatch.isRecordBatch(batch)) {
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

function assertNestedArrowType(
  arrowType: DataType,
  deltaType: Exclude<DeltaType, string>,
  path: string,
): void {
  if (deltaType.type === 'struct') {
    if (arrowType.typeId !== Type.Struct) {return invalidArrowType(path);}
    const fields = new Map(arrowType.children.map((field) => [field.name, field]));
    if (fields.size !== deltaType.fields.length) {return invalidArrowType(path);}
    for (const field of deltaType.fields) {
      const child = fields.get(field.name);
      if (!child) {return invalidArrowType(`${path}.${field.name}`);}
      const childType: unknown = child.type;
      if (!isArrowDataType(childType)) {return invalidArrowType(`${path}.${field.name}`);}
      assertArrowType(childType, field.type, `${path}.${field.name}`);
    }
    return;
  }
  if (deltaType.type === 'array') {
    if (!isArrowList(arrowType)) {return invalidArrowType(path);}
    assertArrowType(arrowType.valueType, deltaType.elementType, `${path}[]`);
    return;
  }
  if (!isArrowMap(arrowType)) {return invalidArrowType(path);}
  assertArrowType(arrowType.keyType, deltaType.keyType, `${path}.key`);
  assertArrowType(arrowType.valueType, deltaType.valueType, `${path}.value`);
}

function matchesInteger(arrowType: DataType, width: number): boolean {
  return arrowType.typeId === Type.Int && 'bitWidth' in arrowType && arrowType.bitWidth === width
    && 'isSigned' in arrowType && arrowType.isSigned === true;
}

function matchesTimestamp(arrowType: DataType, timezone: string | undefined): boolean {
  return arrowType.typeId === Type.Timestamp && 'unit' in arrowType
    && arrowType.unit === new TimestampMicrosecond().unit && 'timezone' in arrowType
    && (arrowType.timezone === timezone || (timezone === undefined && arrowType.timezone === null));
}

function isArrowList(arrowType: DataType): arrowType is DataType & { valueType: DataType } {
  return arrowType.typeId === Type.List && 'valueType' in arrowType;
}

function isArrowMap(arrowType: DataType): arrowType is DataType & { keyType: DataType; valueType: DataType } {
  return arrowType.typeId === Type.Map && 'keyType' in arrowType && 'valueType' in arrowType;
}

function isArrowDictionary(arrowType: DataType): arrowType is DataType & { valueType: DataType } {
  return arrowType.typeId === Type.Dictionary && 'valueType' in arrowType;
}

function isArrowDecimal(arrowType: DataType): arrowType is DataType & { precision: number; scale: number; bitWidth: number } {
  return arrowType.typeId === Type.Decimal && 'precision' in arrowType && typeof arrowType.precision === 'number'
    && 'scale' in arrowType && typeof arrowType.scale === 'number'
    && 'bitWidth' in arrowType && typeof arrowType.bitWidth === 'number';
}

function matchesVariant(arrowType: DataType): boolean {
  if (arrowType.typeId !== Type.Struct || arrowType.children.length !== 2) {return false;}
  const metadata = arrowType.children.find((field) => field.name === 'metadata');
  const value = arrowType.children.find((field) => field.name === 'value');
  const metadataType: unknown = metadata?.type;
  const valueType: unknown = value?.type;
  return isArrowDataType(metadataType) && metadataType.typeId === Type.Binary
    && isArrowDataType(valueType) && valueType.typeId === Type.Binary;
}

function isArrowDataType(value: unknown): value is DataType {
  return typeof value === 'object' && value !== null && 'typeId' in value && typeof value.typeId === 'number';
}

function arrowMatchesDeltaPrimitive(arrowType: DataType, deltaType: string): boolean {
  switch (deltaType) {
    case 'boolean': return arrowType.typeId === Type.Bool;
    case 'byte': return matchesInteger(arrowType, 8);
    case 'short': return matchesInteger(arrowType, 16);
    case 'integer': return matchesInteger(arrowType, 32);
    case 'long': return matchesInteger(arrowType, 64);
    case 'float': return arrowType.typeId === Type.Float && 'precision' in arrowType && arrowType.precision === new Float32().precision;
    case 'double': return arrowType.typeId === Type.Float && 'precision' in arrowType && arrowType.precision === new Float64().precision;
    case 'string': return arrowType.typeId === Type.Utf8;
    case 'binary': return arrowType.typeId === Type.Binary;
    case 'date': return arrowType.typeId === Type.Date && 'unit' in arrowType && arrowType.unit === new DateDay().unit;
    case 'timestamp': return matchesTimestamp(arrowType, 'UTC');
    case 'timestamp_ntz': return matchesTimestamp(arrowType, undefined);
    case 'void': return false;
    case 'variant': return matchesVariant(arrowType);
    default: return false;
  }
}

function assertArrowType(arrowType: DataType, deltaType: DeltaType, path: string): void {
  if (arrowType.typeId === Type.Dictionary) {
    if (!isArrowDictionary(arrowType)) {return invalidArrowType(path);}
    assertArrowType(arrowType.valueType, deltaType, path);
    return;
  }
  if (arrowType.typeId === Type.Null) {return;}
  if (typeof deltaType !== 'string') {return assertNestedArrowType(arrowType, deltaType, path);}
  const decimal = decimalType(deltaType);
  if (decimal) {
    if (!isArrowDecimal(arrowType) || arrowType.precision !== decimal.precision || arrowType.scale !== decimal.scale || arrowType.bitWidth !== 128) {return invalidArrowType(path);}
    return;
  }
  if (!arrowMatchesDeltaPrimitive(arrowType, deltaType)) {return invalidArrowType(path);}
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

export async function* arrowBatchesToColumnar<RowType extends object>(
  batches: AsyncIterable<ArrowBatch, void, unknown> | Iterable<ArrowBatch, void, unknown>,
  schema: DeltaSchema,
): AsyncGenerator<ColumnarBatch<RowType>, void, unknown> {
  for await (const batch of batches) {
    yield arrowBatchToColumnar(batch, schema) as ColumnarBatch<RowType>;
  }
}
