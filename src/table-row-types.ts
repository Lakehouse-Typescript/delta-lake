import type { DEFAULT } from './expressions.js';
import type { DeltaField, Row } from './schema.js';
import type { DeltaRow, DeltaWriteRow, PrimitiveInput, PrimitiveValue } from './schema-builder.js';
import type { ColumnPath } from './schema-evolution.js';

type IsUnion<Value, Whole = Value> = Value extends Whole ? [Whole] extends [Value] ? false : true : never;
type LiteralName<Name extends string> = string extends Name ? never : IsUnion<Name> extends true ? never : Name;
type TopLevelName<Path extends ColumnPath> = [Path] extends [string] ? LiteralName<Extract<Path, string>>
  : [Path] extends [readonly [infer Name extends string]] ? LiteralName<Name> : never;
type CanEdit<Shape extends object, Path extends ColumnPath> = string extends keyof Shape ? false
  : [TopLevelName<Path>] extends [never] ? false : TopLevelName<Path> extends keyof Shape ? true : false;

export type RenamedRow<Shape extends object, Path extends ColumnPath, Name extends string> = CanEdit<Shape, Path> extends true
  ? [LiteralName<Name>] extends [never] ? Row : { [Key in keyof Shape as Key extends TopLevelName<Path> ? Name : Key]: Shape[Key & keyof Shape] }
  : Row;

export type DroppedRow<Shape extends object, Path extends ColumnPath> = CanEdit<Shape, Path> extends true
  ? Omit<Shape, TopLevelName<Path>> : Row;

type NullableFields<Fields extends readonly DeltaField[]> = {
  [Key in keyof Fields]: Omit<Fields[Key], 'nullable'> & { readonly nullable: true };
};
type AddedSchema<Fields extends readonly DeltaField[]> = { readonly type: 'struct'; readonly fields: NullableFields<Fields> };
type DynamicName<Field extends DeltaField> = Field extends DeltaField
  ? [LiteralName<Field['name']>] extends [never] ? true : false : never;
type DynamicFields<Fields extends readonly DeltaField[]> = number extends Fields['length'] ? true
  : true extends DynamicName<Fields[number]> ? true : false;
export type AddedRow<Shape extends object, Fields extends readonly DeltaField[]> = DynamicFields<Fields> extends true ? Row
  : Shape & DeltaRow<AddedSchema<Fields>>;
export type AddedWriteRow<Shape extends object, Fields extends readonly DeltaField[]> = DynamicFields<Fields> extends true ? Row
  : Shape & DeltaWriteRow<AddedSchema<Fields>>;

type ReplacedField<Shape, Name, Value> = {
  [Key in keyof Shape]: Key extends Name ? Value | Extract<Shape[Key & keyof Shape], null | undefined | typeof DEFAULT> : Shape[Key & keyof Shape];
};

export type WidenedRow<Shape extends object, Path extends ColumnPath, Type extends string> = CanEdit<Shape, Path> extends true
  ? [LiteralName<Type>] extends [never] ? Row : ReplacedField<Shape, TopLevelName<Path>, PrimitiveValue<Type>> : Row;
export type WidenedWriteRow<Shape extends object, Path extends ColumnPath, Type extends string> = CanEdit<Shape, Path> extends true
  ? [LiteralName<Type>] extends [never] ? Row : ReplacedField<Shape, TopLevelName<Path>, PrimitiveInput<Type>> : Row;

export type DefaultWriteRow<Shape extends object, Input extends object, Path extends ColumnPath, Expression extends string | null> =
  CanEdit<Input, Path> extends true
    ? [Expression] extends [string] ? Omit<Input, TopLevelName<Path>> & {
      [Key in TopLevelName<Path>]?: Input[Key & keyof Input] | typeof DEFAULT | undefined;
    } : [Expression] extends [null] ? Omit<Input, TopLevelName<Path>> & {
      [Key in TopLevelName<Path> as null extends Shape[Key & keyof Shape] ? never : Key]: Exclude<Input[Key & keyof Input], typeof DEFAULT | undefined>;
    } & {
      [Key in TopLevelName<Path> as null extends Shape[Key & keyof Shape] ? Key : never]?: Exclude<Input[Key & keyof Input], typeof DEFAULT>;
    } : Row
    : Row;
