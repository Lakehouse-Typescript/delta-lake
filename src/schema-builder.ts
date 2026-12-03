import { DeltaError } from './errors.js';
import { decimalType, isRecord } from './schema.js';
import type { DeltaArray, DeltaField, DeltaMap, DeltaSchema, DeltaType, Row } from './schema.js';

declare const schemaRow: unique symbol;
const structType = 'struct';

export interface TypedDeltaSchema<Value extends Row> extends DeltaSchema {
  readonly [schemaRow]: Value;
}

export class SchemaNode<Value, Nullable extends boolean> {
  constructor(readonly deltaType: DeltaType, readonly isNullable: Nullable) {}

  nullable(): SchemaNode<Value | null, true> {
    return new SchemaNode(this.deltaType, true);
  }
}

type Builder = SchemaNode<unknown, boolean>;
type Builders = Readonly<Record<string, Builder>>;
type BuilderValue<B> = B extends SchemaNode<infer Value, boolean> ? Value : never;
type BuilderRow<F extends Builders> = { [K in keyof F]: BuilderValue<F[K]> };

export class StructBuilder<F extends Builders> extends SchemaNode<BuilderRow<F>, false> implements TypedDeltaSchema<BuilderRow<F>> {
  readonly type = structType;
  readonly fields: DeltaField[];
  declare readonly [schemaRow]: BuilderRow<F>;

  constructor(builders: F) {
    const fields: DeltaField[] = Object.entries(builders).map(([name, builder]) => ({
      name, type: builder.deltaType, nullable: builder.isNullable, metadata: {},
    }));
    super({ type: 'struct', fields }, false);
    this.fields = fields;
  }
}

type PrimitiveValue<T extends string> = T extends 'string' ? string
  : T extends 'long' | 'timestamp' | 'timestamp_ntz' ? bigint
    : T extends 'integer' | 'short' | 'byte' | 'float' | 'double' ? number
      : T extends 'boolean' ? boolean
        : T extends 'binary' ? Uint8Array
          : T extends 'date' ? string
            : T extends `decimal(${number},${number})` ? string
              : T extends 'void' ? null
                : unknown;

type ValueOfType<T extends DeltaType> = T extends string ? PrimitiveValue<T>
  : T extends DeltaSchema ? DeltaRow<T>
    : T extends DeltaArray ? Array<ValueOfType<T['elementType']> | (T['containsNull'] extends true ? null : never)>
      : T extends DeltaMap ? Map<ValueOfType<T['keyType']>, ValueOfType<T['valueType']> | (T['valueContainsNull'] extends true ? null : never)>
        : never;

type ValueOfField<F extends DeltaField> = ValueOfType<F['type']> | (F['nullable'] extends true ? null : never);
type ValueOfFields<Fields extends readonly DeltaField[]> = { [F in Fields[number] as F['name']]: ValueOfField<F> };

export type DeltaRow<S extends DeltaSchema> = S extends TypedDeltaSchema<infer Value> ? Value : ValueOfFields<S['fields']>;

type InferredValue<Value> = Value extends Date ? bigint
  : Value extends bigint ? bigint
    : Value extends number ? number
      : Value extends string ? string
        : Value extends boolean ? boolean
          : Value extends Uint8Array ? Uint8Array
            : Value extends Map<infer Key, infer Entry> ? Map<InferredValue<Key>, InferredValue<Entry>>
              : Value extends readonly (infer Entry)[] ? Array<InferredValue<Exclude<Entry, null | undefined>> | (null extends Entry ? null : never)>
                : Value extends object ? InferredRow<Value>
                  : never;

type InferredRow<Value extends object> = {
  [Key in keyof Value]-?: InferredValue<Exclude<Value[Key], null | undefined>>
    | (Extract<Value[Key], null | undefined> extends never ? never : null)
};

function isUnknownArray(value: unknown): value is readonly unknown[] {
  return Array.isArray(value);
}

function isUnknownMap(value: unknown): value is Map<unknown, unknown> {
  return value instanceof Map;
}

function inferredType(values: readonly unknown[]): { type: DeltaType; nullable: boolean } {
  const present = values.filter((value) => value !== null && value !== undefined);
  const nullable = present.length !== values.length;
  if (!present.length) {return { type: 'void', nullable: true };}
  const first = present[0];
  if (present.every((value) => typeof value === 'bigint')) {return { type: 'long', nullable };}
  if (present.every((value) => typeof value === 'number')) {
    const integers = present.every((value) => Number.isSafeInteger(value));
    const small = integers && present.every((value) => Number(value) >= -2147483648 && Number(value) <= 2147483647);
    return { type: small ? 'integer' : 'double', nullable };
  }
  if (present.every((value) => typeof value === 'string')) {return { type: 'string', nullable };}
  if (present.every((value) => typeof value === 'boolean')) {return { type: 'boolean', nullable };}
  if (present.every((value) => value instanceof Date)) {return { type: 'timestamp', nullable };}
  if (present.every((value) => value instanceof Uint8Array)) {return { type: 'binary', nullable };}
  if (present.every(isUnknownArray)) {
    const values = present.flatMap((value) => isUnknownArray(value) ? Array.from(value) : []);
    const element = inferredType(values);
    return { type: { type: 'array', elementType: element.type, containsNull: element.nullable }, nullable };
  }
  if (present.every(isRecord)) {
    const names = [...new Set(present.flatMap((value) => Object.keys(value)))];
    const fields = names.map((name) => {
      const child = inferredType(present.map((value) => Object.hasOwn(value, name) ? value[name] : undefined));
      return { name, type: child.type, nullable: child.nullable, metadata: {} };
    });
    return { type: { type: 'struct', fields }, nullable };
  }
  if (present.every(isUnknownMap)) {
    const entries: [unknown, unknown][] = [];
    for (const value of present) {if (isUnknownMap(value)) {entries.push(...value.entries());}}
    const key = inferredType(entries.map(([value]) => value));
    const entry = inferredType(entries.map(([, value]) => value));
    if (key.nullable) {throw new DeltaError('INVALID_ARGUMENT', 'Cannot infer a nullable Delta map key');}
    const type: DeltaMap = { type: 'map', keyType: key.type, valueType: entry.type, valueContainsNull: entry.nullable };
    return { type, nullable };
  }
  const example = first instanceof Date ? 'Date' : typeof first;
  throw new DeltaError('INVALID_ARGUMENT', `Cannot infer a single Delta type for mixed or unsupported values (${example})`);
}

class InferredSchema<Value extends Row> implements TypedDeltaSchema<Value> {
  readonly type = structType;
  declare readonly [schemaRow]: Value;

  constructor(readonly fields: DeltaField[]) {}
}

function inferredSchema<Value extends Row>(rows: readonly Row[]): TypedDeltaSchema<Value> {
  if (!rows.length) {throw new DeltaError('INVALID_ARGUMENT', 'Cannot infer a Delta schema from an empty row collection');}
  for (const row of rows) {
    if (!isRecord(row)) {throw new DeltaError('INVALID_ARGUMENT', 'Schema inference expects plain row objects');}
  }
  const names = [...new Set(rows.flatMap((row) => Object.keys(row)))];
  const fields = names.map((name) => {
      const result = inferredType(rows.map((row) => Object.hasOwn(row, name) ? row[name] : undefined));
      return { name, type: result.type, nullable: result.nullable, metadata: {} };
    });
  return new InferredSchema<Value>(fields);
}

export function inferSchema<const Rows extends readonly Row[]>(rows: Rows): TypedDeltaSchema<InferredRow<Rows[number]>> {
  return inferredSchema<InferredRow<Rows[number]>>(rows);
}

function decimal(precision: number, scale: number): SchemaNode<string, false> {
  const type = `decimal(${precision},${scale})`;
  if (!decimalType(type)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta decimal precision or scale');}
  return new SchemaNode(type, false);
}

export const s = {
  string: () => new SchemaNode<string, false>('string', false),
  boolean: () => new SchemaNode<boolean, false>('boolean', false),
  byte: () => new SchemaNode<number, false>('byte', false),
  short: () => new SchemaNode<number, false>('short', false),
  integer: () => new SchemaNode<number, false>('integer', false),
  long: () => new SchemaNode<bigint, false>('long', false),
  float: () => new SchemaNode<number, false>('float', false),
  double: () => new SchemaNode<number, false>('double', false),
  binary: () => new SchemaNode<Uint8Array, false>('binary', false),
  date: () => new SchemaNode<string, false>('date', false),
  timestamp: () => new SchemaNode<bigint, false>('timestamp', false),
  timestampNtz: () => new SchemaNode<bigint, false>('timestamp_ntz', false),
  decimal,
  array: <Value, Nullable extends boolean>(element: SchemaNode<Value, Nullable>) => {
    const type: DeltaArray = { type: 'array', elementType: element.deltaType, containsNull: element.isNullable };
    return new SchemaNode<Array<Value | (Nullable extends true ? null : never)>, false>(type, false);
  },
  map: <Key, Entry, ValueNullable extends boolean>(
    key: SchemaNode<Key, boolean>, value: SchemaNode<Entry, ValueNullable>,
  ) => {
    if (key.isNullable) {throw new DeltaError('INVALID_ARGUMENT', 'Delta map keys cannot be nullable');}
    const type: DeltaMap = {
      type: 'map', keyType: key.deltaType, valueType: value.deltaType, valueContainsNull: value.isNullable,
    };
    return new SchemaNode<Map<Key, Entry | (ValueNullable extends true ? null : never)>, false>(type, false);
  },
  struct: <const Fields extends Builders>(fields: Fields) => new StructBuilder(fields),
};
