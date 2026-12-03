import { DeltaError, requireDefined, UnsupportedDeltaFeatureError } from './errors.js';
import { parquetSchema, parquetWrite, variantEncode, variantScalar, variantShredding } from 'parquet-typescript/internal';
import type { SchemaElement } from './parquet-engine.js';
import type { EncodedParquet, ParquetColumnBounds, WriteColumn } from './parquet-write-types.js';
import type { ParquetWriteOptions } from './parquet-write-options.js';
import { encodeZ85 } from './z85.js';
import { fieldId, physicalName } from './protocol.js';
import type { ColumnMappingMode } from './protocol.js';
import { dateToEpochDays, decimalType, decimalUnscaled, isRecord, own, setRowValue, VARIANT_NULL } from './schema.js';
import type { DeltaField, DeltaType, Row } from './schema.js';

type VariantScalarValue = ReturnType<typeof variantScalar.variantScalar>;
type VariantStatisticValue =
  | string
  | number
  | bigint
  | boolean
  | Date
  | Uint8Array
  | VariantScalarValue;
type BoundValue = string | number | bigint | boolean;
type VariantShredding = NonNullable<ReturnType<typeof variantShredding.planVariantShredding>>;
type VariantInput = Parameters<typeof variantEncode.encodeVariant>[0];

function variantInput(
  value: unknown,
  active = new Set<object>(),
): VariantInput {
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) {
      throw new DeltaError('INVALID_ARGUMENT', 'Invalid date in Delta Variant value');
    }
    return variantScalar.variantScalar({ type: 'timestamp', value: BigInt(value.getTime()) * 1_000n });
  }
  if (
    value === null || typeof value === 'boolean' ||
    typeof value === 'number' || typeof value === 'bigint' ||
    typeof value === 'string' || value instanceof Uint8Array ||
    variantScalar.isVariantScalar(value)
  ) {
    return value;
  }
  if (typeof value !== 'object' || value === null || active.has(value)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta Variant value');
  }
  if (Array.isArray(value)) {
    active.add(value);
    try {
      const items: readonly unknown[] = value;
      return items.map((item: unknown) => variantInput(item, active));
    } finally {
      active.delete(value);
    }
  }
  if (!isRecord(value)) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta Variant value');
  }
  active.add(value);
  try {
    const entries: [string, VariantInput][] = [];
    for (const key of Object.keys(value)) {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (!descriptor || !('value' in descriptor)) {
        throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta Variant value');
      }
      entries.push([key, variantInput(descriptor.value, active)]);
    }
    return Object.fromEntries(entries);
  } finally {
    active.delete(value);
  }
}

function variantStatisticValue(value: unknown): VariantStatisticValue | undefined {
  if (
    variantScalar.isVariantScalar(value) &&
    value.type === 'timestamp'
  ) {
    return value;
  }
  if (typeof value === 'string' || typeof value === 'boolean' || typeof value === 'bigint') {return value;}
  if (typeof value === 'number' && Number.isFinite(value)) {return value;}
  if (value instanceof Date && Number.isFinite(value.getTime())) {return value;}
  if (value instanceof Uint8Array) {return value;}
}

function variantStatisticType(value: VariantStatisticValue): string {
  if (
    variantScalar.isVariantScalar(value) &&
    value.type === 'timestamp'
  ) {return 'timestampNtz';}
  if (typeof value === 'string') {return 'string';}
  if (typeof value === 'boolean') {return 'boolean';}
  if (typeof value === 'bigint') {return 'int64';}
  if (typeof value === 'number') {
    if (Number.isInteger(value)) {
      if (value >= -128 && value <= 127) {return 'int8';}
      if (value >= -32_768 && value <= 32_767) {return 'int16';}
      if (value >= -2_147_483_648 && value <= 2_147_483_647) {return 'int32';}
    }
    return 'double';
  }
  return value instanceof Date ? 'timestampNtz' : 'binary';
}

function compareBytes(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.length, right.length);
  for (let index = 0; index < length; index++) {
    if (left[index] !== right[index]) {
      if (requireDefined(left[index]) < requireDefined(right[index])) {return -1;}
      return 1;
    }
  }
  if (left.length === right.length) {return 0;}
  return left.length < right.length ? -1 : 1;
}

const utf8 = new TextEncoder();

function compareVariantStatistics(left: VariantStatisticValue, right: VariantStatisticValue, type: string): number {
  if (type === 'string' && typeof left === 'string' && typeof right === 'string') {
    return compareBytes(utf8.encode(left), utf8.encode(right));
  }
  if (type === 'boolean' && typeof left === 'boolean' && typeof right === 'boolean') {return Number(left) - Number(right);}
  if (type === 'int64' && typeof left === 'bigint' && typeof right === 'bigint') {
    if (left < right) {return -1;}
    if (left > right) {return 1;}
    return 0;
  }
  if (type === 'timestampNtz') {
    const a = variantTimestampMicros(left);
    const b = variantTimestampMicros(right);
    if (a === undefined || b === undefined) {
      throw new DeltaError('INTERNAL_ERROR', `Mismatched Delta Variant statistic types: ${type}`);
    }
    if (a < b) {return -1;}
    if (a > b) {return 1;}
    return 0;
  }
  if (type === 'binary' && left instanceof Uint8Array && right instanceof Uint8Array) {
    return compareBytes(left, right);
  }
  if (typeof left === 'number' && typeof right === 'number') {
    if (left < right) {return -1;}
    if (left > right) {return 1;}
    return 0;
  }
  throw new DeltaError('INTERNAL_ERROR', `Mismatched Delta Variant statistic types: ${type}`);
}

function variantTimestampMicros(value: VariantStatisticValue): bigint | undefined {
  if (value instanceof Date) {
    return BigInt(value.getTime()) * 1_000n;
  }
  if (variantScalar.isVariantScalar(value) && value.type === 'timestamp') {
    return value.value;
  }
}

function variantPathValue(value: unknown, path: readonly string[]): unknown {
  let current = value;
  for (const name of path) {
    if (!isRecord(current) || !Object.hasOwn(current, name)) {return undefined;}
    current = current[name];
  }
  return current;
}

function encodeVariantStatistic(value: Row): string {
  const encoded = variantEncode.encodeVariant(variantInput(value));
  const bytes = new Uint8Array(encoded.metadata.length + encoded.value.length);
  bytes.set(encoded.metadata);
  bytes.set(encoded.value, encoded.metadata.length);
  return encodeZ85(bytes);
}

function variantPathBounds(
  values: readonly unknown[], shredding: VariantShredding | undefined,
): { minimum: string; maximum: string } | undefined {
  if (!shredding) {return;}
  const minimumValues: Row = {};
  const maximumValues: Row = {};
  for (const path of shredding.paths) {
    if (!path.length || path.some((name) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(name))) {continue;}
    let statisticType: string | undefined;
    let minimum: VariantStatisticValue | undefined;
    let maximum: VariantStatisticValue | undefined;
    let valid = true;
    for (const value of values) {
      const candidate = variantPathValue(value, path);
      if (candidate === null || candidate === undefined) {continue;}
      const scalar = variantStatisticValue(candidate);
      if (scalar === undefined) {
        valid = false;
        break;
      }
      const candidateType = variantStatisticType(scalar);
      if (statisticType !== undefined && candidateType !== statisticType) {
        valid = false;
        break;
      }
      statisticType ??= candidateType;
      if (minimum === undefined || compareVariantStatistics(scalar, minimum, statisticType) < 0) {minimum = scalar;}
      if (maximum === undefined || compareVariantStatistics(scalar, maximum, statisticType) > 0) {maximum = scalar;}
    }
    if (!valid || minimum === undefined || maximum === undefined) {continue;}
    const expression = `$${path.map((name) => `['${name}']`).join('')}`;
    setRowValue(minimumValues, expression, minimum);
    setRowValue(maximumValues, expression, maximum);
  }
  if (!Object.keys(minimumValues).length) {return;}
  return { minimum: encodeVariantStatistic(minimumValues), maximum: encodeVariantStatistic(maximumValues) };
}

function compositeShape(
  type: Exclude<DeltaType, string>, element: SchemaElement, mode: ColumnMappingMode,
): SchemaElement[] {
  if (type.type === 'struct') {
    const children = type.fields.filter((field) => field.type !== 'void');
    if (children.length === 0) {throw new UnsupportedDeltaFeatureError(`Cannot write an empty Parquet struct: ${element.name}`);}
    return [{ ...element, num_children: children.length }, ...children.flatMap((field) => fieldShape(field, mode))];
  }
  if (type.type === 'array') {
    if (type.elementType === 'void') {throw new UnsupportedDeltaFeatureError('Cannot write an array of void in Parquet');}
    return [
      { ...element, num_children: 1, converted_type: 'LIST', logical_type: { type: 'LIST' } },
      { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
      ...shape('element', type.elementType, type.containsNull, mode),
    ];
  }
  if (type.keyType === 'void' || type.valueType === 'void') {throw new UnsupportedDeltaFeatureError('Cannot write a map of void in Parquet');}
  return [
    { ...element, num_children: 1, converted_type: 'MAP', logical_type: { type: 'MAP' } },
    { name: 'key_value', repetition_type: 'REPEATED', num_children: 2 },
    ...shape('key', type.keyType, false, mode),
    ...shape('value', type.valueType, type.valueContainsNull, mode),
  ];
}

function scalarShape(
  type: string, element: SchemaElement, variantPlan?: VariantShredding,
): SchemaElement[] {
  if (type === 'variant') {
    const children: SchemaElement[] = variantPlan?.elements ?? [
      { name: 'value', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED' },
    ];
    return [
      { ...element, num_children: variantPlan ? 3 : 2, logical_type: { type: 'VARIANT', specification_version: 1 } },
      { name: 'metadata', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED' },
      ...children,
    ];
  }

  const decimal = decimalType(type);
  if (decimal) {
    const { scale, precision } = decimal;
    return [{
      ...element, type: 'FIXED_LEN_BYTE_ARRAY', type_length: Math.ceil((Math.log2(10) * precision + 1) / 8),
      converted_type: 'DECIMAL', scale, precision, logical_type: { type: 'DECIMAL', scale, precision },
    }];
  }
  switch (type) {
    case 'byte': return [{ ...element, type: 'INT32', converted_type: 'INT_8' }];
    case 'short': return [{ ...element, type: 'INT32', converted_type: 'INT_16' }];
    case 'integer': return [{ ...element, type: 'INT32' }];
    case 'long': return [{ ...element, type: 'INT64' }];
    case 'boolean': return [{ ...element, type: 'BOOLEAN' }];
    case 'float': return [{ ...element, type: 'FLOAT' }];
    case 'double': return [{ ...element, type: 'DOUBLE' }];
    case 'string': return [{ ...element, type: 'BYTE_ARRAY', converted_type: 'UTF8', logical_type: { type: 'STRING' } }];
    case 'binary': return [{ ...element, type: 'BYTE_ARRAY' }];
    case 'date': return [{ ...element, type: 'INT32', converted_type: 'DATE', logical_type: { type: 'DATE' } }];
    case 'timestamp': case 'timestamp_ntz': return [{
      ...element, type: 'INT64',
      logical_type: { type: 'TIMESTAMP', unit: 'MICROS', isAdjustedToUTC: type === 'timestamp' },
    }];
    default: throw new UnsupportedDeltaFeatureError(`Unsupported Parquet write type: ${type}`);
  }
}

function shape(
  name: string, type: DeltaType, nullable: boolean, mode: ColumnMappingMode, id?: number,
  variantPlan?: VariantShredding,
): SchemaElement[] {
  if (type === 'void') {return [];}
  const element: SchemaElement = { name, repetition_type: nullable ? 'OPTIONAL' : 'REQUIRED' };
  if (id !== undefined) {element.field_id = id;}
  return typeof type === 'string' ? scalarShape(type, element, variantPlan) : compositeShape(type, element, mode);
}

function fieldShape(
  field: DeltaField, mode: ColumnMappingMode, variantPlan?: VariantShredding,
): SchemaElement[] {
  return shape(physicalName(field, mode), field.type, field.nullable, mode, mode === 'none' ? undefined : fieldId(field), variantPlan);
}

function writeValue(value: unknown, type: DeltaType, mode: ColumnMappingMode, topLevel = false): unknown {
  if (type === 'variant') {
    if (topLevel) {
      if (value === VARIANT_NULL) {return null;}
      if (value == null) {return undefined;}
      return value;
    }
    if (value == null) {return value;}
    return value === VARIANT_NULL
      ? null : variantEncode.encodeVariant(variantInput(value));
  }
  if (value === null) {return null;}
  if (typeof type !== 'string') {
    if (type.type === 'struct') {return Object.fromEntries(type.fields.filter((field) => field.type !== 'void').map((field) => [
      physicalName(field, mode), writeValue(own(value, field.name), field.type, mode),
    ]));}
    if (type.type === 'array') {
      if (!Array.isArray(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected an array for a Delta array column');}
      return value.map((item: unknown) => writeValue(item, type.elementType, mode));
    }
    if (!isMap(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a map for a Delta map column');}
    const entries: { key: unknown; value: unknown }[] = [];
    for (const [key, item] of value) {entries.push({ key, value: item });}
    return entries.map(({ key, value: item }) => ({
      key: writeValue(key, type.keyType, mode),
      value: writeValue(item, type.valueType, mode),
    }));
  }
  const decimal = decimalType(type);
  if (decimal) {return decimalUnscaled(value, decimal.precision, decimal.scale);}
  if (type === 'date') {
    if (typeof value !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Expected a string for a Delta date column');}
    return dateToEpochDays(value);
  }
  return value;
}

function isMap(value: unknown): value is Map<unknown, unknown> {
  return value instanceof Map;
}

function parquetProperties(options: ParquetWriteOptions): Record<string, string> {
  const codec = options.codec ?? 'SNAPPY';
  return {
    'write.parquet.compression-codec': codec.toLowerCase(),
    'write.parquet.page-version': options.pageVersion === 1 ? 'v1' : 'v2',
    'write.parquet.page-index-enabled': 'false',
    ...(codec === 'ZSTD' ? { 'write.parquet.compression-level': '-3' } : {}),
  };
}

function statisticValue(value: unknown, isString: boolean): BoundValue | undefined {
  if (isString && value instanceof Uint8Array) {return new TextDecoder().decode(value);}
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'bigint' || typeof value === 'boolean') {
    return value;
  }
}

function compareStatistic(left: BoundValue, right: BoundValue): number {
  if (typeof left === 'string' && typeof right === 'string') {return compareBytes(utf8.encode(left), utf8.encode(right));}
  if (typeof left === 'boolean' && typeof right === 'boolean') {return Number(left) - Number(right);}
  if (typeof left === 'number' || typeof left === 'bigint') {
    if (typeof right === 'number' || typeof right === 'bigint') {
      if (left < right) {
        return -1;
      }
      if (left > right) {
        return 1;
      }
      return 0;
    }
  }
  throw new DeltaError('INTERNAL_ERROR', 'Mismatched Parquet statistic types');
}

function columnBounds(
  schema: readonly SchemaElement[], rowGroups: readonly { columns: readonly { meta_data?: { statistics?: {
    null_count?: bigint | undefined; min_value?: unknown; max_value?: unknown;
  } | undefined } | undefined }[]; num_rows: bigint }[], physical: readonly DeltaField[], names: readonly string[],
): Map<string, ParquetColumnBounds> {
  const bounds = new Map<string, ParquetColumnBounds>();
  const tree = parquetSchema.parquetSchema({ schema });
  let leafIndex = 0;
  for (const [fieldIndex, node] of tree.children.entries()) {
    const leafCount = (root: typeof node): number => root.children.length
      ? root.children.reduce((count, child) => count + leafCount(child), 0) : 1;
    const firstLeaf = leafIndex;
    leafIndex += leafCount(node);
    if (node.children.length || requireDefined(physical[fieldIndex]).type === 'variant') {continue;}
    const element = node.element;
    const isString = element.logical_type?.type === 'STRING' || element.converted_type === 'UTF8';
    let nullCount = 0;
    let minimum: BoundValue | undefined;
    let maximum: BoundValue | undefined;
    let complete = rowGroups.length > 0;
    for (const group of rowGroups) {
      const stats = group.columns[firstLeaf]?.meta_data?.statistics;
      const count = stats?.null_count;
      if (!stats || count === undefined || count < 0n || count > group.num_rows) {
        complete = false;
        break;
      }
      nullCount += Number(count);
      if (count === group.num_rows) {continue;}
      const low = statisticValue(stats.min_value, isString);
      const high = statisticValue(stats.max_value, isString);
      if (low === undefined || high === undefined || compareStatistic(low, high) > 0) {
        complete = false;
        break;
      }
      if (minimum === undefined || compareStatistic(low, minimum) < 0) {minimum = low;}
      if (maximum === undefined || compareStatistic(high, maximum) > 0) {maximum = high;}
    }
    if (complete) {
      bounds.set(requireDefined(names[fieldIndex]), {
        nullCount,
        ...(minimum === undefined ? {} : { minimum }),
        ...(maximum === undefined ? {} : { maximum }),
      });
    }
  }
  return bounds;
}

export function prepareDataWriter(
  fields: readonly DeltaField[], mode: ColumnMappingMode,
  unmapped?: DeltaField | ReadonlySet<DeltaField>, options: ParquetWriteOptions = {},
): {
  physical: DeltaField[];
  schema: SchemaElement[];
  encode(columns: readonly WriteColumn[], rows: number): EncodedParquet;
  encodeParallel(columns: readonly WriteColumn[], rows: number): Promise<EncodedParquet>;
} {
  const isUnmapped = (field: DeltaField) => unmapped instanceof Set ? unmapped.has(field) : field === unmapped;
  const physical = fields.filter((field) => field.type !== 'void');
  if (physical.length === 0) {throw new UnsupportedDeltaFeatureError('Cannot write a Parquet file with no stored columns');}
  const schema = [{ name: 'schema', num_children: physical.length }, ...physical.flatMap((field) => fieldShape(field, isUnmapped(field) ? 'none' : mode))];
  const names = physical.map((field) => physicalName(field, isUnmapped(field) ? 'none' : mode));
  const bind = (columns: readonly WriteColumn[]) => names.map((name, index) => ({ name, data: requireDefined(columns[index]) }));
  const encode = (columnData: ReturnType<typeof bind>): EncodedParquet => {
    const rawData = columnData.map(({ name, data }, index) => {
      if (requireDefined(physical[index]).type === 'long') {
        return { name, data: Array.from(data, (value) => typeof value === 'number' ? BigInt(value) : value) };
      }
      return { name, data: Array.from(data) };
    });
    const variantPlans = new Map<number, VariantShredding>();
    const encodedVariants = new Map<number, (ReturnType<typeof variantEncode.encodeVariant> | null)[]>();
    rawData.forEach((column, index) => {
      const field = requireDefined(physical[index]);
      if (field.type !== 'variant') {return;}
      const variants = column.data.map((value) => value === undefined ? null
        : variantEncode.encodeVariant(variantInput(value)));
      encodedVariants.set(index, variants);
      const plan = options.variantShredding ? variantShredding.planVariantShredding(variants, 100) : undefined;
      if (plan) {variantPlans.set(index, plan);}
    });
    const fileSchema = [{ name: 'schema', num_children: physical.length }, ...physical.flatMap((field, index) => fieldShape(
      field, isUnmapped(field) ? 'none' : mode, variantPlans.get(index),
    ))];
    const data = rawData.map((column, index) => {
      const variants = encodedVariants.get(index);
      if (!variants) {return column;}
      const plan = variantPlans.get(index);
      return { name: column.name, data: plan ? plan.encode(variants) : variants };
    });
    const shreddedVariants = new Set(physical.flatMap((field, index) =>
      variantPlans.has(index) && isUnmapped(field) === false && mode !== 'none' ? [fieldId(field)] : []));
    const encoded = parquetWrite.encodeParquetColumns({
      schema: fileSchema,
      columns: data,
      properties: parquetProperties(options),
      createdBy: 'delta-lake-ts',
      shreddedVariants,
    });
    const bounds = columnBounds(fileSchema, encoded.metadata.row_groups, physical, names);
    for (let index = 0; index < physical.length; index++) {
      if (requireDefined(physical[index]).type !== 'variant') {continue;}
      const plan = variantPlans.get(index);
      let nullCount = 0;
      for (const value of requireDefined(rawData[index]).data) {if (value === undefined) {nullCount++;}}
      const pathBounds = options.variantShredding
        ? variantPathBounds(requireDefined(rawData[index]).data, plan) : undefined;
      bounds.set(requireDefined(names[index]), { nullCount, ...pathBounds });
    }
    return bounds.size ? { bytes: encoded.bytes, bounds } : { bytes: encoded.bytes };
  };
  return {
    physical, schema,
    encode(columns: readonly WriteColumn[], rows: number): EncodedParquet {
      if (columns.some((column) => column.length !== rows)) {
        throw new DeltaError('INVALID_ARGUMENT', 'Parquet column length does not match the row count');
      }
      const data = bind(columns);
      return encode(data);
    },
    async encodeParallel(columns: readonly WriteColumn[], rows: number): Promise<EncodedParquet> {
      return this.encode(columns, rows);
    },
  };
}

export function writeDataRows(
  rows: readonly Row[], fields: readonly DeltaField[], mode: ColumnMappingMode,
  unmapped?: DeltaField | ReadonlySet<DeltaField>, options?: ParquetWriteOptions,
): EncodedParquet {
  const { physical, encode } = prepareDataWriter(fields, mode, unmapped, options);
  return encode(physical.map((field) => rows.map((row) => (
    writeValue(Object.hasOwn(row, field.name) ? row[field.name] : undefined, field.type, mode, true)
  ))), rows.length);
}
