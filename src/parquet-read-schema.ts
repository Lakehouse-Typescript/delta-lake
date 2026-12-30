import { DeltaError, requireDefined } from './errors.js';
import {
  parquetReadLayout,
  parquetSchema,
  variantDecode,
  variantScalar,
  variantShredded,
} from 'parquet-typescript/internal';
import type { SchemaTree } from './parquet-engine.js';
import { fieldId, physicalName } from './protocol.js';
import type { ColumnMappingMode } from './protocol.js';
import { unscaled } from './parquet-file.js';
import { preserveParquetVariant } from './variant.js';
import {
  containsType, dateFromEpochDays, decimalString, decimalType, isRecord, normalizeValue, own, setRowValue,
  timestampParsers, VARIANT_NULL,
} from './schema.js';
import type { DeltaField, DeltaType, Row } from './schema.js';

const microsPerDay = 86_400_000_000n;

function isParquetDate(node: SchemaTree | undefined): boolean {
  return node?.element.logical_type?.type === 'DATE' || node?.element.converted_type === 'DATE';
}

function parquetDateDays(value: unknown): bigint | undefined {
  if (typeof value === 'bigint') {return value;}
  if (typeof value === 'number' && Number.isInteger(value)) {return BigInt(value);}
}

export function resolveField(field: DeltaField, children: readonly SchemaTree[], mode: ColumnMappingMode): SchemaTree | undefined {
  if (mode === 'id') {return children.find((child) => child.element.field_id === fieldId(field));}
  return children.find((child) => child.element.name === physicalName(field, mode));
}

function physicalVariantChildrenValid(children: readonly SchemaTree[]): boolean {
  const metadata = children.find(({ element }) => element.name === 'metadata')?.element;
  const value = children.find(({ element }) => element.name === 'value')?.element;
  const typedValue = children.find(({ element }) => element.name === 'typed_value')?.element;
  return metadata?.type === 'BYTE_ARRAY' && metadata.repetition_type === 'REQUIRED'
    && !metadata.logical_type && !metadata.converted_type
    && value?.type === 'BYTE_ARRAY' && (value.repetition_type === 'REQUIRED' || value.repetition_type === 'OPTIONAL')
    && !value.logical_type && !value.converted_type
    && (typedValue === undefined || typedValue.repetition_type === 'OPTIONAL')
    && (children.length !== 3 || typedValue !== undefined);
}

function physicalVariantMatches(node: SchemaTree): boolean {
  const { element, children } = node;
  const { logical_type: logical, converted_type: converted } = element;
  const validMarker = !logical && !converted || logical?.type === 'VARIANT' && !converted;
  const validChildCount = children.length === 2 || children.length === 3;
  const uniqueNames = new Set(children.map(({ element }) => element.name)).size === children.length;
  return validMarker && validChildCount && uniqueNames && physicalVariantChildrenValid(children);
}

function physicalScalarMatches(type: string, node: SchemaTree): boolean {
  const { element } = node;
  const { logical_type: logical, converted_type: converted } = element;
  if (type === 'long') {return element.type === 'INT64' && (!logical || logical.type === 'INTEGER' && logical.isSigned)
    && (!converted || converted === 'INT_64');}
  if (type === 'integer') {return element.type === 'INT32' && !logical && !converted;}
  if (type === 'string') {return element.type === 'BYTE_ARRAY' && (logical?.type === 'STRING' || converted === 'UTF8');}
  if (type === 'variant') {return physicalVariantMatches(node);}
  return type === 'binary' && element.type === 'BYTE_ARRAY' && !logical && !converted;
}

function physicalStructMatches(type: Extract<DeltaType, { type: 'struct' }>, node: SchemaTree): boolean {
  return type.fields.length === node.children.length && type.fields.every(({ name, type: fieldType }, index) => {
    const child = node.children[index];
    return child?.element.name === name && name !== '__proto__' && physicalMatches(fieldType, child);
  });
}

function physicalArrayShapeMatches(node: SchemaTree): boolean {
  const { element } = node;
  return (element.logical_type?.type === 'LIST' || element.converted_type === 'LIST')
    && parquetSchema.parquetListElement(node) !== undefined;
}

function physicalArrayMatches(type: Extract<DeltaType, { type: 'array' }>, node: SchemaTree): boolean {
  if (!physicalArrayShapeMatches(node)) {return false;}
  return physicalMatches(type.elementType, parquetSchema.parquetListElement(node));
}

function physicalMapShapeMatches(node: SchemaTree): boolean {
  const { element, children } = node;
  if (element.logical_type?.type !== 'MAP' && element.converted_type !== 'MAP' || children.length !== 1) {return false;}
  const entries = requireDefined(children[0]);
  return entries.element.repetition_type === 'REPEATED' && entries.children.length === 2;
}

export function physicalMatches(type: DeltaType, node: SchemaTree | undefined): boolean {
  if (!node) {return false;}
  if (typeof type === 'string') {return physicalScalarMatches(type, node);}
  if (type.type === 'struct') {return physicalStructMatches(type, node);}
  if (type.type === 'array') {return physicalArrayMatches(type, node);}
  return false;
}

function readStruct(type: Extract<DeltaType, { type: 'struct' }>, node: SchemaTree | undefined, mode: ColumnMappingMode) {
  const fields = type.fields.map((field) => {
    const child = resolveField(field, node?.children ?? [], mode);
    return { key: field.name, physical: child?.element.name, read: bindReadValue(field.type, child, mode) };
  });
  return (value: unknown) => {
    const result: Row = {};
    for (const { key, physical, read } of fields) {
      setRowValue(result, key, physical === undefined ? null : read(own(value, physical)));
    }
    return result;
  };
}

function readArray(type: Extract<DeltaType, { type: 'array' }>, node: SchemaTree | undefined, mode: ColumnMappingMode) {
  const element = node && parquetSchema.parquetListElement(node);
  const item = bindReadValue(type.elementType, element, mode);
  return (value: unknown) => {
    if (!Array.isArray(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Parquet array value');}
    return value.map(item);
  };
}

function readMap(type: Extract<DeltaType, { type: 'map' }>, node: SchemaTree | undefined, mode: ColumnMappingMode) {
  const wrapper = node?.children[0];
  const [keyNode, valueNode] = wrapper?.children ?? [];
  const key = bindReadValue(type.keyType, keyNode, mode);
  const item = bindReadValue(type.valueType, valueNode, mode);
  return (value: unknown) => {
    if (!wrapper) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Parquet map schema');}
    if (!keyNode || !valueNode) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Parquet map entries');}
    const entries = own(value, wrapper.element.name);
    if (!Array.isArray(entries)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Parquet map value');}
    return new Map(entries.map((entry: unknown) => [key(own(entry, keyNode.element.name)), item(own(entry, valueNode.element.name))]));
  };
}

function readVariant(node: SchemaTree | undefined) {
  if (node && !physicalMatches('variant', node)) {throw new DeltaError('UNSUPPORTED_FEATURE', 'Unsupported Parquet Variant physical schema');}
  return (value: unknown) => {
    if (value === null || value === undefined) {return null;}
    if (!isRecord(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Parquet Variant value');}
    if (!(value.metadata instanceof Uint8Array)) {return value;}
    if (!(value.value instanceof Uint8Array) && !node) {
      throw new DeltaError('INVALID_ARGUMENT', 'Invalid Parquet Variant value bytes');
    }
    const variant = node
      ? variantShredded.parquetVariant(node, value, parquetReadLayout.parquetAliases(node))
      : { metadata: value.metadata, value: requireVariantValueBytes(value.value) };
    const decoded = variantDecode.decodeVariant(variant);
    const normalized = decoded === null || decoded === undefined ? VARIANT_NULL : normalizeVariantScalars(decoded);
    return preserveParquetVariant(normalized, variant);
  };
}

function requireVariantValueBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) {
    return value;
  }
  throw new DeltaError('INVALID_ARGUMENT', 'Invalid Parquet Variant value bytes');
}

function normalizeVariantScalars(value: unknown): unknown {
  if (variantScalar.isVariantScalar(value)) {
    switch (value.type) {
      case 'float': return value.value;
      case 'date': case 'decimal': case 'timestamp': case 'timestamptz':
      case 'timestamp_ns': case 'timestamptz_ns': return value;
      case 'uuid': return value.value;
      case 'time': return value.value;
    }
  }
  if (Array.isArray(value)) {return value.map(normalizeVariantScalars);}
  if (isRecord(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, normalizeVariantScalars(item)]));
  }
  return value;
}

function readDecimal(type: string, node: SchemaTree | undefined) {
  const decimal = requireDefined(decimalType(type));
  const stored = node?.element.logical_type;
  const storedPrecision = stored?.type === 'DECIMAL' ? stored.precision : node?.element.precision;
  if (storedPrecision !== undefined && storedPrecision > decimal.precision) {
    throw new DeltaError('CORRUPT_DATA', 'Delta decimal exceeds its precision');
  }
  const scale = stored?.type === 'DECIMAL' ? stored.scale : node?.element.scale ?? 0;
  const factor = Number.isInteger(scale) && scale >= 0 && scale <= decimal.scale
    ? 10n ** BigInt(decimal.scale - scale) : undefined;
  const limit = 10n ** BigInt(decimal.precision);
  const minimum = -limit;
  return (value: unknown) => {
    if (factor === undefined) {throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet decimal scale');}
    const integer = unscaled(value);
    const normalized = factor === 1n ? integer : integer * factor;
    if (normalized <= minimum || normalized >= limit) {throw new DeltaError('CORRUPT_DATA', 'Delta decimal exceeds its precision');}
    return decimalString(normalized, decimal.scale);
  };
}

function timestampInteger(value: unknown): bigint {
  if (typeof value === 'bigint') {return value;}
  if (typeof value === 'number' && Number.isSafeInteger(value)) {return BigInt(value);}
  throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet timestamp value');
}

function readTimestamp(type: 'timestamp' | 'timestamp_ntz', node: SchemaTree | undefined) {
  const { logical_type: logical, converted_type: converted } = node?.element ?? {};
  let unit: 'MILLIS' | 'MICROS' | 'NANOS' | undefined;
  if (node?.element.type === 'INT96') {unit = 'NANOS';}
  else if (logical?.type === 'TIMESTAMP') {unit = logical.unit;}
  else if (converted === 'TIMESTAMP_MILLIS') {unit = 'MILLIS';}
  else if (converted === 'TIMESTAMP_MICROS') {unit = 'MICROS';}
  return (value: unknown) => {
    if (unit === undefined) {
      const stored = typeof value === 'number' ? timestampInteger(value) : value;
      return normalizeValue(stored, type, false);
    }
    const integer = timestampInteger(value);
    if (unit === 'MILLIS') {return timestampParsers.timestampFromMilliseconds(integer);}
    if (unit === 'NANOS') {return timestampParsers.timestampFromNanoseconds(integer);}
    return timestampParsers.timestampFromMicroseconds(integer);
  };
}

function readScalar(type: string, node: SchemaTree | undefined): (value: unknown) => unknown {
  if (type === 'variant') {return readVariant(node);}
  if (decimalType(type)) {return readDecimal(type, node);}
  if (type === 'date' && isParquetDate(node)) {
    return (value) => {
      const days = parquetDateDays(value);
      return days === undefined ? normalizeValue(value, type, false) : dateFromEpochDays(Number(days));
    };
  }
  if (type === 'timestamp' || type === 'timestamp_ntz') {
    const read = readTimestamp(type, node);
    if (type === 'timestamp') {return read;}
    return (value) => {
      const days = isParquetDate(node) ? parquetDateDays(value) : undefined;
      if (days !== undefined) {return normalizeValue(days * microsPerDay, type, false);}
      return read(typeof value === 'string' && !value.includes('T') ? `${value} 00:00:00` : value);
    };
  }
  const logical = node?.element.logical_type;
  const converted = node?.element.converted_type;
  const signedLong = type === 'long' && node?.element.type === 'INT64'
    && (!logical || logical.type === 'INTEGER' && logical.isSigned) && (!converted || converted === 'INT_64');
  return (value) => {
    if (signedLong && typeof value === 'bigint' || type === 'string' && typeof value === 'string'
      || type === 'boolean' && typeof value === 'boolean') {return value;}
    return normalizeValue(value, type, false);
  };
}

function readComplex(type: Exclude<DeltaType, string>, node: SchemaTree | undefined, mode: ColumnMappingMode) {
  if (type.type === 'struct') {return readStruct(type, node, mode);}
  if (type.type === 'array') {return readArray(type, node, mode);}
  return readMap(type, node, mode);
}

// A shared Iceberg file carries UUID annotations. The Parquet reader exposes
// canonical strings, while a Delta binary column exposes the 16 physical bytes.
function readUuidBytes(value: unknown): Uint8Array | null {
  if (value == null) {return null;}
  if (value instanceof Uint8Array && value.byteLength === 16) {return new Uint8Array(value);}
  if (typeof value !== 'string' || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(value)) {
    throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet UUID value');
  }
  const hex = value.replaceAll('-', '');
  const bytes = new Uint8Array(16);
  for (let i = 0; i < bytes.length; i++) {bytes[i] = Number.parseInt(hex.slice(2 * i, 2 * i + 2), 16);}
  return bytes;
}

export function bindReadValue(type: DeltaType, node: SchemaTree | undefined, mode: ColumnMappingMode): (value: unknown) => unknown {
  if (type === 'void') {return () => null;}
  // Parquet dictionaries can reuse one byte view across rows and nested items.
  if (type === 'binary') {
    if (node?.element.logical_type?.type === 'UUID') {
      if (node.element.type !== 'FIXED_LEN_BYTE_ARRAY' || node.element.type_length !== 16) {
        throw new DeltaError('CORRUPT_DATA', 'Parquet UUID requires 16 fixed bytes');
      }
      return readUuidBytes;
    }
    return (value) => value instanceof Uint8Array ? new Uint8Array(value) : normalizeValue(value, type, true);
  }
  if (node && typeof type !== 'string' && type.type === 'array' && !physicalArrayShapeMatches(node)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Parquet array value');
  }
  if (node && typeof type !== 'string' && type.type === 'map' && !physicalMapShapeMatches(node)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Parquet map schema');
  }
  if (typeof type === 'string' && mode === 'none' && !containsType(type, 'variant') && physicalMatches(type, node)) {
    return (value) => value ?? null;
  }
  const read = typeof type === 'string' ? readScalar(type, node) : readComplex(type, node, mode);
  return (value) => value == null ? null : read(value);
}
