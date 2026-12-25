import {
  decimal as decimal128, field as makeField, schema, struct, timestamp,
  vectorFromArray, RecordBatch, type DataType, type Field,
} from 'arrow-typescript';
import { DeltaError } from './errors.js';
import {
  dateToEpochDays, decimalType, decimalUnscaled, isRecord, normalizeValue,
  type DeltaField, type DeltaType,
} from './schema.js';
import { encodeVariantValue } from './variant-encoding.js';
import type { ArrowBatch } from './arrow-types.js';

export type { ArrowBatch } from './arrow-types.js';

function deltaArrowType(type: DeltaType): DataType {
  if (typeof type !== 'string') {
    if (type.type === 'struct') {
      return struct(type.fields.map((field) => arrowField(field)));
    }
    if (type.type === 'array') {
      return { kind: 'list', child: makeField('item', deltaArrowType(type.elementType), type.containsNull) };
    }
    const entry = struct([
      makeField('key', deltaArrowType(type.keyType), false),
      makeField('value', deltaArrowType(type.valueType), type.valueContainsNull),
    ]);
    return { kind: 'map', child: makeField('entries', entry, false), keysSorted: false };
  }
  const decimal = decimalType(type);
  if (decimal) {return decimal128(decimal.precision, decimal.scale);}
  switch (type) {
    case 'boolean': return 'bool';
    case 'byte': return 'int8';
    case 'short': return 'int16';
    case 'integer': return 'int32';
    case 'long': return 'int64';
    case 'float': return 'float32';
    case 'double': return 'float64';
    case 'string': return 'utf8';
    case 'binary': return 'binary';
    case 'date': return 'date32';
    case 'timestamp': return timestamp('us', 'UTC');
    case 'timestamp_ntz': return timestamp('us');
    case 'variant':
      return struct([
        makeField('metadata', 'binary', false),
        makeField('value', 'binary', false),
      ]);
    case 'void': return 'null';
    default: throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported Delta Arrow type: ${type}`);
  }
}

function arrowField(field: DeltaField): Field {
  return makeField(
    field.name,
    deltaArrowType(field.type),
    field.nullable,
    { 'delta.type': JSON.stringify(field.type) },
  );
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

function encodeValue(value: unknown, type: DeltaType): unknown {
  if (value == null) {return null;}
  if (typeof type !== 'string') {
    if (type.type === 'array') {
      if (!isUnknownArray(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta array in Arrow scan');}
      return value.map((item) => encodeValue(item, type.elementType));
    }
    if (type.type === 'map') {
      return mapEntries(value, type).map(([key, item]) => [encodeValue(key, type.keyType), encodeValue(item, type.valueType)]);
    }
    if (!isRecord(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta struct in Arrow scan');}
    return Object.fromEntries(type.fields.map((f) => [f.name, encodeValue(value[f.name], f.type)]));
  }
  const decimal = decimalType(type);
  if (decimal) {return decimalUnscaled(value, decimal.precision, decimal.scale);}
  if (type === 'date') {
    if (typeof value !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Delta date value must be a string');}
    return dateToEpochDays(value);
  }
  if (type === 'timestamp' || type === 'timestamp_ntz') {return normalizeValue(value, type, false);}
  if (type === 'variant') {return encodeVariantValue(value);}
  if (type === 'long' && typeof value === 'number') {return BigInt(value);}
  return value;
}

export function columnarToArrowBatch(
  fields: readonly DeltaField[],
  rowCount: number,
  columns: Readonly<Record<string, readonly unknown[]>>,
): ArrowBatch {
  const arrowFields = fields.map((field) => arrowField(field));
  const children = fields.map((field, index) => {
    const arrowType = arrowFields[index]?.type;
    const values = columns[field.name];
    if (!arrowType || !values || values.length !== rowCount) {
      throw new DeltaError('INVALID_ARGUMENT', `Column ${field.name} has an invalid Arrow vector length`);
    }
    return vectorFromArray(values.map((v) => encodeValue(v, field.type)), arrowType);
  });
  return new RecordBatch(schema(arrowFields, { 'delta.format': 'Delta Lake' }), children, rowCount);
}
