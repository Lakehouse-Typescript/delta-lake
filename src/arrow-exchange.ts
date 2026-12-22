import { Data, makeData, type DataProps } from 'apache-arrow/data';
import { Field, Schema } from 'apache-arrow/schema';
import { RecordBatch } from 'apache-arrow/recordbatch';
import type { DataType } from 'apache-arrow/type';
import {
  Binary, Bool, DateDay, Decimal, Float32, Float64, Int8, Int16, Int32,
  Int64, List, Map_, Null, Struct, TimestampMicrosecond, Utf8,
} from 'apache-arrow/type';
import { DeltaError } from './errors.js';
import {
  dateToEpochDays, decimalType, decimalUnscaled, isRecord, normalizeValue,
  type DeltaField, type DeltaType,
} from './schema.js';
import { encodeVariantValue } from './variant-encoding.js';
import type { ArrowBatch } from './arrow-types.js';

export type { ArrowBatch } from './arrow-types.js';

type NullableShape = {
  readonly length: number;
  readonly nullCount: number;
  readonly nullBitmap?: Uint8Array;
};

function shape(values: readonly unknown[]): NullableShape {
  let nullCount = 0;
  const nullBitmap = new Uint8Array(Math.ceil(values.length / 8));
  values.forEach((value, index) => {
    if (value === null || value === undefined) {
      nullCount++;
    } else {
      const position = index >> 3;
      nullBitmap[position] = (nullBitmap[position] ?? 0) | (1 << (index & 7));
    }
  });
  return {
    length: values.length,
    nullCount,
    ...(nullCount > 0 ? { nullBitmap } : {}),
  };
}

function deltaArrowType(type: DeltaType): DataType {
  if (typeof type !== 'string') {
    if (type.type === 'struct') {
      return new Struct(type.fields.map((field) => arrowField(field)));
    }
    if (type.type === 'array') {
      return new List(new Field('item', deltaArrowType(type.elementType), type.containsNull));
    }
    const entry = new Struct([
      new Field('key', deltaArrowType(type.keyType), false),
      new Field('value', deltaArrowType(type.valueType), type.valueContainsNull),
    ]);
    return new Map_(new Field('entries', entry, false));
  }
  const decimal = decimalType(type);
  if (decimal) {return new Decimal(decimal.scale, decimal.precision, 128);}
  switch (type) {
    case 'boolean': return new Bool();
    case 'byte': return new Int8();
    case 'short': return new Int16();
    case 'integer': return new Int32();
    case 'long': return new Int64();
    case 'float': return new Float32();
    case 'double': return new Float64();
    case 'string': return new Utf8();
    case 'binary': return new Binary();
    case 'date': return new DateDay();
    case 'timestamp': return new TimestampMicrosecond('UTC');
    case 'timestamp_ntz': return new TimestampMicrosecond();
    case 'variant':
      return new Struct([
        new Field('metadata', new Binary(), false),
        new Field('value', new Binary(), false),
      ]);
    case 'void': return new Null();
    default: throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported Delta Arrow type: ${type}`);
  }
}

function arrowField(field: DeltaField): Field {
  return new Field(
    field.name,
    deltaArrowType(field.type),
    field.nullable,
    new Map([['delta.type', JSON.stringify(field.type)]]),
  );
}

function data<T extends DataType>(type: T, properties: Omit<DataProps<T>, 'type'>): Data<T> {
  const result: unknown = Reflect.apply(makeData, undefined, [{ type, ...properties }]);
  if (!isDataOfType(result, type)) {throw new DeltaError('INVALID_ARGUMENT', 'Unable to create Arrow column data');}
  return result;
}

function isDataOfType<T extends DataType>(value: unknown, type: T): value is Data<T> {
  return Data.isData(value) && value.type === type;
}

function binaryData(type: 'string' | 'binary', values: readonly unknown[]): Data {
  const offsets = new Int32Array(values.length + 1);
  const parts: Uint8Array<ArrayBufferLike>[] = [];
  let size = 0;
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    let part = new Uint8Array();
    if (value !== null && value !== undefined) {
      if (type === 'string') {
        if (typeof value !== 'string') {
          throw new DeltaError('INVALID_ARGUMENT', 'Arrow string column contains a non-string value');
        }
        part = new TextEncoder().encode(value);
      } else {
        if (!(value instanceof Uint8Array)) {
          throw new DeltaError('INVALID_ARGUMENT', 'Arrow binary column contains a non-byte value');
        }
        part = new Uint8Array(value);
      }
    }
    size += part.byteLength;
    if (size > 2_147_483_647) {
      throw new DeltaError('INVALID_ARGUMENT', 'Arrow binary column exceeds its 32-bit offset range');
    }
    parts.push(part);
    offsets[index + 1] = size;
  }
  const bytes = new Uint8Array(size);
  let position = 0;
  for (const part of parts) {
    bytes.set(part, position);
    position += part.byteLength;
  }
  if (type === 'string') {
    return data(new Utf8(), { ...shape(values), valueOffsets: offsets, data: bytes });
  }
  return data(new Binary(), { ...shape(values), valueOffsets: offsets, data: bytes });
}

function isUnknownArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

function mapEntries(value: unknown, type: Extract<DeltaType, { type: 'map' }>): readonly (readonly [unknown, unknown])[] {
  if (value instanceof Map) {return [...value.entries()];}
  if (isUnknownArray(value)) {
    return value.map((entry): readonly [unknown, unknown] => {
      if (!isUnknownArray(entry) || entry.length !== 2) {
        throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta map entry in Arrow scan');
      }
      return [entry[0], entry[1]];
    });
  }
  if (type.keyType === 'string' && isRecord(value)) {
    return Object.keys(value).map((key) => [key, value[key]]);
  }
  throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta map in Arrow scan');
}

function structArrowData(
  type: Extract<DeltaType, { type: 'struct' }>,
  values: readonly unknown[],
  arrowType: DataType,
  validity: NullableShape,
): Data {
  if (!(arrowType instanceof Struct)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow struct type');}
  const children = type.fields.map((field) => arrowData(field.type, values.map((value) => {
    if (value === null || value === undefined) {return null;}
    if (!isRecord(value)) {return undefined;}
    return value[field.name];
  })));
  return data(arrowType, { ...validity, children });
}

function arrayArrowData(
  type: Extract<DeltaType, { type: 'array' }>,
  values: readonly unknown[],
  arrowType: DataType,
  validity: NullableShape,
): Data {
  if (!(arrowType instanceof List)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow list type');}
  const offsets = new Int32Array(values.length + 1);
  const items: unknown[] = [];
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (value !== null && value !== undefined) {
      if (!isUnknownArray(value)) {
        throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta array in Arrow scan');
      }
      for (const item of value) {items.push(item);}
    }
    offsets[index + 1] = items.length;
  }
  return data(arrowType, {
    ...validity,
    valueOffsets: offsets,
    child: arrowData(type.elementType, items),
  });
}

function variantChildren(values: readonly unknown[]): Data[] {
  const encoded = values.map((value) => value === null || value === undefined
    ? undefined
    : encodeVariantValue(value));
  return [
    binaryData('binary', encoded.map((value) => value?.metadata ?? null)),
    binaryData('binary', encoded.map((value) => value?.value ?? null)),
  ];
}

function mapArrowData(
  type: Extract<DeltaType, { type: 'map' }>,
  values: readonly unknown[],
  arrowType: DataType,
  validity: NullableShape,
): Data {
  const offsets = new Int32Array(values.length + 1);
  const keys: unknown[] = [];
  const items: unknown[] = [];
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (value !== null && value !== undefined) {
      for (const [key, item] of mapEntries(value, type)) {
        keys.push(key);
        items.push(item);
      }
    }
    offsets[index + 1] = keys.length;
  }
  if (!(arrowType instanceof Map_)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow map type');}
  const entryType = arrowType.childType;
  const entryData = data(entryType, {
    length: keys.length,
    children: [arrowData(type.keyType, keys), arrowData(type.valueType, items)],
  });
  return data(arrowType, { ...validity, valueOffsets: offsets, child: entryData });
}

function nestedArrowData(
  type: Exclude<DeltaType, string>,
  values: readonly unknown[],
  arrowType: DataType,
  validity: NullableShape,
): Data {
  if (type.type === 'struct') {return structArrowData(type, values, arrowType, validity);}
  if (type.type === 'array') {return arrayArrowData(type, values, arrowType, validity);}
  return mapArrowData(type, values, arrowType, validity);
}

function numericArrowData(
  type: string,
  values: readonly unknown[],
  arrowType: DataType,
  validity: NullableShape,
): Data {
  const decimal = decimalType(type);
  if (decimal) {
    if (!(arrowType instanceof Decimal)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow decimal type');}
    const words = new Uint32Array(values.length * 4);
    values.forEach((value, index) => {
      if (value === null || value === undefined) {return;}
      let unscaled = BigInt.asUintN(128, decimalUnscaled(value, decimal.precision, decimal.scale));
      for (let word = 0; word < 4; word++) {
        words[index * 4 + word] = Number(unscaled & 0xffff_ffffn);
        unscaled >>= 32n;
      }
    });
    return data(arrowType, { ...validity, data: words });
  }
  if (type === 'variant') {
    if (!(arrowType instanceof Struct)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow Variant type');}
    const children = variantChildren(values);
    return data(arrowType, { ...validity, children });
  }
  if (type === 'date') {
    if (!(arrowType instanceof DateDay)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow date type');}
    return data(arrowType, {
      ...validity,
      data: Int32Array.from(values, (value) => {
        if (value === null || value === undefined) {return 0;}
        if (typeof value !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Delta date value must be a string');}
        return dateToEpochDays(value);
      }),
    });
  }
  if (type === 'timestamp' || type === 'timestamp_ntz') {
    if (!(arrowType instanceof TimestampMicrosecond)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow timestamp type');}
    return data(arrowType, {
      ...validity,
      data: BigInt64Array.from(values, (value) => {
        if (value === null || value === undefined) {return 0n;}
        const normalized = normalizeValue(value, type, false);
        if (typeof normalized !== 'bigint') {throw new DeltaError('INVALID_ARGUMENT', 'Delta timestamp value must be a bigint');}
        return normalized;
      }),
    });
  }
  if (arrowType instanceof Bool) {
    const bytes = new Uint8Array(Math.ceil(values.length / 8));
    values.forEach((value, index) => {
      if (value === true) {
        const position = index >> 3;
        bytes[position] = (bytes[position] ?? 0) | (1 << (index & 7));
      }
    });
    return data(arrowType, { ...validity, data: bytes });
  }
  if (arrowType instanceof Int64) {
    return data(arrowType, {
      ...validity,
      data: BigInt64Array.from(values, (value) => {
        if (value === null || value === undefined) {return 0n;}
        if (typeof value !== 'bigint' && typeof value !== 'number') {throw new DeltaError('INVALID_ARGUMENT', 'Delta integer value must be numeric');}
        return BigInt(value);
      }),
    });
  }
  if (arrowType instanceof Int8) {
    const valuesArray = new arrowType.ArrayType(values.length);
    values.forEach((value, index) => { valuesArray[index] = value === null || value === undefined ? 0 : Number(value); });
    return data(arrowType, { ...validity, data: valuesArray });
  }
  if (arrowType instanceof Int16) {
    const valuesArray = new arrowType.ArrayType(values.length);
    values.forEach((value, index) => { valuesArray[index] = value === null || value === undefined ? 0 : Number(value); });
    return data(arrowType, { ...validity, data: valuesArray });
  }
  if (arrowType instanceof Int32) {
    const valuesArray = new arrowType.ArrayType(values.length);
    values.forEach((value, index) => { valuesArray[index] = value === null || value === undefined ? 0 : Number(value); });
    return data(arrowType, { ...validity, data: valuesArray });
  }
  if (arrowType instanceof Float32) {
    const valuesArray = new arrowType.ArrayType(values.length);
    values.forEach((value, index) => { valuesArray[index] = value === null || value === undefined ? 0 : Number(value); });
    return data(arrowType, { ...validity, data: valuesArray });
  }
  if (arrowType instanceof Float64) {
    const valuesArray = new arrowType.ArrayType(values.length);
    values.forEach((value, index) => { valuesArray[index] = value === null || value === undefined ? 0 : Number(value); });
    return data(arrowType, { ...validity, data: valuesArray });
  }
  throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported Delta Arrow encoding: ${type}`);
}

function primitiveArrowData(
  type: string,
  values: readonly unknown[],
  arrowType: DataType,
  validity: NullableShape,
): Data {
  if (type === 'string') {return binaryData('string', values);}
  if (type === 'binary') {return binaryData('binary', values);}
  if (type === 'variant') {
    if (!(arrowType instanceof Struct)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Arrow Variant type');}
    const children = variantChildren(values);
    return data(arrowType, { ...validity, children });
  }
  return numericArrowData(type, values, arrowType, validity);
}

function arrowData(type: DeltaType, values: readonly unknown[]): Data {
  const arrowType = deltaArrowType(type);
  if (arrowType instanceof Null) {return data(arrowType, { length: values.length });}
  const validity = shape(values);
  if (typeof type !== 'string') {return nestedArrowData(type, values, arrowType, validity);}
  return primitiveArrowData(type, values, arrowType, validity);
}

export function columnarToArrowBatch(
  fields: readonly DeltaField[],
  rowCount: number,
  columns: Readonly<Record<string, readonly unknown[]>>,
): ArrowBatch {
  const arrowFields = fields.map((field) => arrowField(field));
  const children = fields.map((field) => {
    const values = columns[field.name];
    if (!values || values.length !== rowCount) {
      throw new DeltaError('INVALID_ARGUMENT', `Column ${field.name} has an invalid Arrow vector length`);
    }
    return arrowData(field.type, values);
  });
  const struct = new Struct(arrowFields);
  const recordData = data(struct, { length: rowCount, children });
  return new RecordBatch(
    new Schema(arrowFields, new Map([['delta.format', 'Delta Lake']])),
    recordData,
  );
}
