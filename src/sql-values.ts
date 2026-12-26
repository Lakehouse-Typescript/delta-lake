import { DeltaError } from './errors.js';
import { dateToEpochDays, decimalType, decimalUnscaled, own } from './schema.js';
import type { DeltaField, DeltaType } from './schema.js';
import { encodeVariantValue } from './variant-encoding.js';

export type SqlValue = null | boolean | number | bigint | string
  | { readonly kind: 'date'; readonly day: number }
  | { readonly kind: 'decimal'; readonly coefficient: bigint; readonly scale: number }
  | { readonly kind: 'timestamp'; readonly epochNanoseconds: bigint; readonly withTimeZone: boolean }
  | { readonly kind: 'binary'; readonly bytes: Uint8Array }
  | { readonly kind: 'variant'; readonly metadata: Uint8Array; readonly value: Uint8Array }
  | { readonly kind: 'struct'; readonly fields: Readonly<Record<string, SqlValue>> }
  | { readonly kind: 'list'; readonly elements: readonly SqlValue[] }
  | { readonly kind: 'map'; readonly entries: readonly (readonly [SqlValue, SqlValue])[] };

type SqlType = 'boolean' | 'integer' | 'bigint' | 'double' | 'string' | 'date'
  | 'decimal' | 'timestamp' | 'timestamptz' | 'binary' | 'variant'
  | 'struct' | 'list' | 'map' | 'unknown';

type NestedFieldType =
  | { readonly type: 'struct'; readonly fields: readonly NestedField[] }
  | { readonly type: 'list'; readonly element: FieldType; readonly 'element-required': boolean }
  | { readonly type: 'map'; readonly key: FieldType; readonly value: FieldType; readonly 'value-required': boolean };

type FieldType = string | NestedFieldType;
type NestedField = { readonly name: string; readonly type: FieldType; readonly required: boolean };

// The SQL engines carry declared decimal and nested types in these column fields.
export interface SqlColumn {
  readonly name: string;
  readonly type: SqlType;
  readonly nullable: boolean;
  readonly hasWriteDefault?: boolean;
  readonly icebergType: string;
  readonly icebergFieldType?: NestedFieldType;
}

interface ValueMapping {
  readonly type: SqlType;
  readonly fieldType: FieldType;
  readonly convert: (value: unknown) => SqlValue;
}

function unexpectedValue(type: DeltaType): never {
  const name = typeof type === 'string' ? type : type.type;
  throw new DeltaError('CORRUPT_DATA', `Unexpected value for Delta ${name} column`);
}

function scalarMapping(type: string): ValueMapping {
  const decimal = decimalType(type);
  if (decimal) {
    const { precision, scale } = decimal;
    return {
      type: 'decimal',
      fieldType: `decimal(${precision},${scale})`,
      convert: (value) => ({ kind: 'decimal', coefficient: decimalUnscaled(value, precision, scale), scale }),
    };
  }
  switch (type) {
    case 'timestamp':
    case 'timestamp_ntz': {
      const withTimeZone = type === 'timestamp';
      const fieldType = withTimeZone ? 'timestamptz' : 'timestamp';
      return {
        type: fieldType,
        fieldType,
        convert: (value) => typeof value === 'bigint'
          ? { kind: 'timestamp', epochNanoseconds: value * 1_000n, withTimeZone }
          : unexpectedValue(type),
      };
    }
    case 'date':
      return {
        type, fieldType: type,
        convert: (value) => typeof value === 'string'
          ? { kind: 'date', day: dateToEpochDays(value) }
          : unexpectedValue(type),
      };
    case 'binary':
      return {
        type, fieldType: type,
        convert: (value) => value instanceof Uint8Array
          ? { kind: 'binary', bytes: value }
          : unexpectedValue(type),
      };
    case 'variant':
      return { type, fieldType: type, convert: (value) => ({ kind: 'variant', ...encodeVariantValue(value) }) };
    case 'long':
      return { type: 'bigint', fieldType: type, convert: (value) => typeof value === 'bigint' ? value : unexpectedValue(type) };
    case 'integer':
    case 'short':
    case 'byte':
      return { type: 'integer', fieldType: 'int', convert: (value) => typeof value === 'number' ? value : unexpectedValue(type) };
    case 'float':
    case 'double':
      return { type: 'double', fieldType: type, convert: (value) => typeof value === 'number' ? value : unexpectedValue(type) };
    case 'string':
      return { type, fieldType: type, convert: (value) => typeof value === 'string' ? value : unexpectedValue(type) };
    case 'boolean':
      return { type, fieldType: type, convert: (value) => typeof value === 'boolean' ? value : unexpectedValue(type) };
    case 'void':
      return { type: 'unknown', fieldType: 'unknown', convert: () => unexpectedValue(type) };
    default:
      throw new DeltaError('UNSUPPORTED_FEATURE', `SQL reads do not support Delta type ${type}`);
  }
}

function nestedMapping(type: Exclude<DeltaType, string>): ValueMapping {
  switch (type.type) {
    case 'struct': {
      const fields = type.fields.map(({ name, type, nullable }) => ({
        name, required: !nullable, mapping: valueMapping(type),
      }));
      return {
        type: 'struct',
        fieldType: {
          type: 'struct',
          fields: fields.map(({ name, required, mapping }) => ({ name, required, type: mapping.fieldType })),
        },
        convert: (value) => ({
          kind: 'struct',
          fields: Object.fromEntries(fields.map(({ name, mapping }) => [name, mapping.convert(own(value, name))])),
        }),
      };
    }
    case 'array': {
      const element = valueMapping(type.elementType);
      return {
        type: 'list',
        fieldType: { type: 'list', element: element.fieldType, 'element-required': !type.containsNull },
        convert: (value) => Array.isArray(value)
          ? { kind: 'list', elements: value.map(element.convert) }
          : unexpectedValue(type),
      };
    }
    case 'map': {
      const key = valueMapping(type.keyType);
      const item = valueMapping(type.valueType);
      return {
        type: 'map',
        fieldType: { type: 'map', key: key.fieldType, value: item.fieldType, 'value-required': !type.valueContainsNull },
        convert: (value) => {
          if (!(value instanceof Map)) {return unexpectedValue(type);}
          const entries = Array.from(value,
            ([mapKey, mapValue]: readonly [unknown, unknown]): readonly [SqlValue, SqlValue] => [
              key.convert(mapKey), item.convert(mapValue),
            ]);
          return { kind: 'map', entries };
        },
      };
    }
  }
}

function valueMapping(type: DeltaType): ValueMapping {
  const mapping = typeof type === 'string' ? scalarMapping(type) : nestedMapping(type);
  return {
    ...mapping,
    convert: (value) => value == null ? null : mapping.convert(value),
  };
}

export function sqlColumn({ name, type, nullable, metadata }: DeltaField) {
  const mapping = valueMapping(type);
  const fieldType = mapping.fieldType;
  const column: SqlColumn = {
    name, type: mapping.type, nullable,
    ...(['CURRENT_DEFAULT', 'delta.generationExpression', 'delta.identity.start'].some(key => Object.hasOwn(metadata, key)) &&
      {hasWriteDefault: true}),
    icebergType: typeof fieldType === 'string' ? fieldType : fieldType.type,
    ...(typeof fieldType !== 'string' && { icebergFieldType: fieldType }),
  };
  return { column, convert: mapping.convert };
}
