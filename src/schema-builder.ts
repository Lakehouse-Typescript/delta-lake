import { DeltaError } from './errors.js';
import type { DEFAULT } from './expressions.js';
import { decimalType, isRecord } from './schema.js';
import type { DeltaArray, DeltaField, DeltaMap, DeltaSchema, DeltaType, Row, VARIANT_NULL } from './schema.js';
import type { VariantScalar } from './variant.js';

declare const schemaRow: unique symbol;
declare const schemaWriteRow: unique symbol;
declare const nodeWriteValue: unique symbol;
const structType = 'struct';

type VariantData<Extra> = boolean | number | bigint | string | Uint8Array | VariantScalar | Extra
  | readonly (VariantData<Extra> | null)[] | { readonly [key: string]: VariantData<Extra> | null };

/** A decoded Variant. The top-level JSON null is distinct from a nullable column's SQL null. */
export type VariantValue = VariantData<never> | typeof VARIANT_NULL;
/** Variant writes also accept dates, which are stored as timestamp scalars. */
export type VariantInput = VariantData<Date> | typeof VARIANT_NULL;

export interface TypedDeltaSchema<Value extends object, Input extends object = Value> extends DeltaSchema {
  readonly [schemaRow]: Value;
  readonly [schemaWriteRow]: Input;
}

export class SchemaNode<Value, Nullable extends boolean, Input = Value> {
  declare readonly [nodeWriteValue]: Input;

  constructor(readonly deltaType: DeltaType, readonly isNullable: Nullable) {}

  nullable(): SchemaNode<Value | null, true, Input | null> {
    return new SchemaNode(this.deltaType, true);
  }
}

type Builder = SchemaNode<unknown, boolean>;
type Builders = Readonly<Record<string, Builder>>;
type BuilderValue<B> = B extends SchemaNode<infer Value, boolean, unknown> ? Value : never;
type BuilderInput<B> = B extends SchemaNode<unknown, boolean, infer Input> ? Input : never;
type BuilderRow<F extends Builders> = { [K in keyof F]: BuilderValue<F[K]> };
type BuilderWriteRow<F extends Builders> = {
  [K in keyof F as F[K]['isNullable'] extends true ? never : K]: BuilderInput<F[K]>;
} & {
  [K in keyof F as F[K]['isNullable'] extends true ? K : never]?: BuilderInput<F[K]> | undefined;
};

export class StructBuilder<F extends Builders> extends SchemaNode<BuilderRow<F>, false, BuilderWriteRow<F>>
  implements TypedDeltaSchema<BuilderRow<F>, BuilderWriteRow<F>> {
  readonly type = structType;
  readonly fields: DeltaField[];
  declare readonly [schemaRow]: BuilderRow<F>;
  declare readonly [schemaWriteRow]: BuilderWriteRow<F>;

  constructor(builders: F) {
    const fields: DeltaField[] = Object.entries(builders).map(([name, builder]) => ({
      name, type: builder.deltaType, nullable: builder.isNullable, metadata: {},
    }));
    super({ type: 'struct', fields }, false);
    this.fields = fields;
  }
}

export type PrimitiveValue<T extends string> = T extends 'string' ? string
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
    : T extends DeltaArray ? Array<ValueOfType<T['elementType']> | (true extends T['containsNull'] ? null : never)>
      : T extends DeltaMap ? Map<ValueOfType<T['keyType']>, ValueOfType<T['valueType']> | (true extends T['valueContainsNull'] ? null : never)>
        : never;

type ValueOfField<F extends DeltaField> = ValueOfType<F['type']> | (true extends F['nullable'] ? null : never);
type ValueOfFields<Fields extends readonly DeltaField[]> = { [F in Fields[number] as F['name']]: ValueOfField<F> };

export type DeltaRow<S extends DeltaSchema> = S extends TypedDeltaSchema<infer Value, Row> ? Value
  : ValueOfFields<S['fields']>;

export type PrimitiveInput<T extends string> = T extends 'long' ? bigint | number
  : T extends 'timestamp' ? bigint | string | Date
    : T extends 'timestamp_ntz' ? bigint | string
      : T extends 'date' ? string | Date : PrimitiveValue<T>;

type InputOfType<T extends DeltaType> = T extends string ? PrimitiveInput<T>
  : T extends DeltaSchema ? DeltaWriteRow<T>
    : T extends DeltaArray ? readonly (InputOfType<T['elementType']> | (T['containsNull'] extends true ? null | undefined : never))[]
      : T extends DeltaMap ? MapInput<InputOfType<T['keyType']>, InputOfType<T['valueType']> | (T['valueContainsNull'] extends true ? null | undefined : never)>
      : never;

type MapInput<Key, Value> = ReadonlyMap<Key, Value> | readonly (readonly [Key, Value])[];
type IdentityMode<F extends DeltaField> = F['metadata']['delta.identity.allowExplicitInsert'];
type CanOmit<F extends DeltaField> = F['nullable'] extends true ? true
  : IdentityMode<F> extends boolean ? true
    : F['metadata']['CURRENT_DEFAULT'] extends string ? true
      : F['metadata']['delta.generationExpression'] extends string ? true : false;
type FieldInput<F extends DeltaField> = InputOfType<F['type']> | (F['nullable'] extends true ? null : never);
type DefaultInput<F extends DeltaField> = IdentityMode<F> extends boolean ? typeof DEFAULT
  : F['metadata']['CURRENT_DEFAULT'] extends string ? typeof DEFAULT
    : F['metadata']['delta.generationExpression'] extends string ? typeof DEFAULT : never;
type InputOfFields<Fields extends readonly DeltaField[]> = {
  [F in Fields[number] as CanOmit<F> extends true ? never : F['name']]: FieldInput<F>;
} & {
  [F in Fields[number] as CanOmit<F> extends true ? F['name'] : never]?:
    | (IdentityMode<F> extends false ? never : FieldInput<F>)
    | DefaultInput<F> | undefined;
};

/** A row accepted by a write, including omitted nullable, default, and generated fields. */
export type DeltaWriteRow<S extends DeltaSchema> = S extends TypedDeltaSchema<Row, infer Input> ? Input
  : string extends S['fields'][number]['name'] ? Row : InputOfFields<S['fields']>;

type InferredValue<Value> = Value extends Date ? bigint
  : Value extends bigint ? bigint
    : Value extends number ? number | bigint
      : Value extends string ? string
        : Value extends boolean ? boolean
          : Value extends Uint8Array ? Uint8Array
            : Value extends Map<infer Key, infer Entry> ? Map<InferredValue<Key>, InferredValue<Entry>>
              : Value extends readonly (infer Entry)[] ? InferredValue<Entry>[]
                : Value extends null | undefined ? null
                  : Value extends object ? InferredRow<Value> : never;

type InferredRow<Value extends object> = {
  [Key in SampleKeys<Value>]: InferredValue<Exclude<SampleValue<Value, Key>, null | undefined>>
    | (Extract<SampleValue<Value, Key>, null | undefined> extends never ? never : null)
};

type SampleKeys<Value> = Value extends object ? keyof Value : never;
type SampleValue<Value, Key extends PropertyKey> = Value extends object
  ? Key extends keyof Value ? Value[Key] : undefined : never;

type InferredInput<Value> = Value extends Date ? PrimitiveInput<'timestamp'>
  : Value extends bigint ? PrimitiveInput<'long'>
    : Value extends number ? number
      : Value extends string ? string
        : Value extends boolean ? boolean
          : Value extends Uint8Array ? Uint8Array
            : Value extends ReadonlyMap<infer Key, infer Entry> ? MapInput<InferredInput<Key>, InferredInput<Entry>>
              : Value extends readonly (infer Entry)[] ? readonly InferredInput<Entry>[]
                : Value extends null | undefined ? Value
                  : Value extends object ? InferredInputRow<Value> : never;

type InferredInputRow<Value extends object> = {
  [Key in SampleKeys<Value> as Extract<SampleValue<Value, Key>, null | undefined> extends never ? Key : never]:
    InferredInput<SampleValue<Value, Key>>;
} & {
  [Key in SampleKeys<Value> as Extract<SampleValue<Value, Key>, null | undefined> extends never ? never : Key]?:
    InferredInput<SampleValue<Value, Key>> | null | undefined;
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
    const keys: unknown[] = [];
    const values: unknown[] = [];
    for (const map of present) {
      for (const [key, value] of map) {
        keys.push(key);
        values.push(value);
      }
    }
    const key = inferredType(keys);
    const entry = inferredType(values);
    if (key.nullable) {throw new DeltaError('INVALID_ARGUMENT', 'Cannot infer a nullable Delta map key');}
    const type: DeltaMap = { type: 'map', keyType: key.type, valueType: entry.type, valueContainsNull: entry.nullable };
    return { type, nullable };
  }
  const example = first instanceof Date ? 'Date' : typeof first;
  throw new DeltaError('INVALID_ARGUMENT', `Cannot infer a single Delta type for mixed or unsupported values (${example})`);
}

class InferredSchema<Value extends object, Input extends object> implements TypedDeltaSchema<Value, Input> {
  readonly type = structType;
  declare readonly [schemaRow]: Value;
  declare readonly [schemaWriteRow]: Input;

  constructor(readonly fields: DeltaField[]) {}
}

function inferredSchema<Value extends object, Input extends object>(rows: readonly Row[]): TypedDeltaSchema<Value, Input> {
  if (!rows.length) {throw new DeltaError('INVALID_ARGUMENT', 'Cannot infer a Delta schema from an empty row collection');}
  for (const row of rows) {
    if (!isRecord(row)) {throw new DeltaError('INVALID_ARGUMENT', 'Schema inference expects plain row objects');}
  }
  const names = [...new Set(rows.flatMap((row) => Object.keys(row)))];
  const fields = names.map((name) => {
      const result = inferredType(rows.map((row) => Object.hasOwn(row, name) ? row[name] : undefined));
      return { name, type: result.type, nullable: result.nullable, metadata: {} };
    });
  return new InferredSchema<Value, Input>(fields);
}

export function inferSchema<const Rows extends readonly Row[]>(rows: Rows): TypedDeltaSchema<InferredRow<Rows[number]>, InferredInputRow<Rows[number]>> {
  return inferredSchema<InferredRow<Rows[number]>, InferredInputRow<Rows[number]>>(rows);
}

function decimal(precision: number, scale: number): SchemaNode<string, false> {
  const type = `decimal(${precision},${scale})`;
  if (!decimalType(type)) {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta decimal precision or scale');}
  return new SchemaNode(type, false);
}

function variant(): SchemaNode<VariantValue, false, VariantInput> {
  return new SchemaNode('variant', false);
}

export const s = {
  string: () => new SchemaNode<string, false>('string', false),
  boolean: () => new SchemaNode<boolean, false>('boolean', false),
  byte: () => new SchemaNode<number, false>('byte', false),
  short: () => new SchemaNode<number, false>('short', false),
  integer: () => new SchemaNode<number, false>('integer', false),
  long: () => new SchemaNode<bigint, false, PrimitiveInput<'long'>>('long', false),
  float: () => new SchemaNode<number, false>('float', false),
  double: () => new SchemaNode<number, false>('double', false),
  binary: () => new SchemaNode<Uint8Array, false>('binary', false),
  variant,
  date: () => new SchemaNode<string, false, PrimitiveInput<'date'>>('date', false),
  timestamp: () => new SchemaNode<bigint, false, PrimitiveInput<'timestamp'>>('timestamp', false),
  timestampNtz: () => new SchemaNode<bigint, false, PrimitiveInput<'timestamp_ntz'>>('timestamp_ntz', false),
  decimal,
  array: <Value, Nullable extends boolean, Input>(element: SchemaNode<Value, Nullable, Input>) => {
    const type: DeltaArray = { type: 'array', elementType: element.deltaType, containsNull: element.isNullable };
    return new SchemaNode<Value[], false, readonly (Input | (Nullable extends true ? undefined : never))[]>(type, false);
  },
  map: <Key, Entry, ValueNullable extends boolean, KeyInput, EntryInput>(
    key: SchemaNode<Key, boolean, KeyInput>, value: SchemaNode<Entry, ValueNullable, EntryInput>,
  ) => {
    if (key.isNullable) {throw new DeltaError('INVALID_ARGUMENT', 'Delta map keys cannot be nullable');}
    if (key.deltaType === 'variant') {throw new DeltaError('INVALID_ARGUMENT', 'Delta Variant values cannot be map keys');}
    const type: DeltaMap = {
      type: 'map', keyType: key.deltaType, valueType: value.deltaType, valueContainsNull: value.isNullable,
    };
    return new SchemaNode<Map<Key, Entry>, false, MapInput<KeyInput, EntryInput | (ValueNullable extends true ? undefined : never)>>(type, false);
  },
  struct: <const Fields extends Builders>(fields: Fields) => new StructBuilder(fields),
};
