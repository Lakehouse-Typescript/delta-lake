import type { ProgressCallback } from './progress.js';
import type { RowFilter } from './predicate.js';
import type { Row } from './schema.js';

export type ReadColumnName<RowType extends object = Row> = Extract<keyof RowType, string>;

export type ReadSelection<RowType extends object> = readonly ReadColumnName<RowType>[] | undefined;

// A union in one slot names just one field at runtime. A string or template
// index signature also permits an empty object, unlike a single literal key.
type FixedName<Name extends string, All extends string = Name> = Name extends unknown
  ? [All] extends [Name]
    ? Record<never, never> extends Record<Name, unknown> ? never : Name
    : never
  : never;

// Named tuple indices cover fields before a spread. Peel off any fixed
// suffix separately because its indices depend on the spread's length.
type FixedSuffix<Columns extends readonly string[], Found extends string = never> =
  Columns extends readonly [...infer Rest extends string[], infer Last extends string]
    ? FixedSuffix<Rest, Found | FixedName<Last>>
    : Found;

type FixedNames<Columns extends readonly string[]> = {
  [Index in keyof Columns & `${number}`]: FixedName<Columns[Index]>
}[keyof Columns & `${number}`] | (number extends Columns['length'] ? FixedSuffix<Columns> : never);

type SelectedFields<Fields, Columns extends readonly string[]> =
  Pick<Fields, FixedNames<Columns> & keyof Fields> &
  Partial<Pick<Fields, Exclude<Columns[number], FixedNames<Columns>> & keyof Fields>>;

// Distribute over alternative projections. Apply the same selection to either
// row fields or whole column vectors so the element type stays unchanged.
export type ProjectedFields<Fields extends object, Columns> = Columns extends readonly string[]
  ? { [Key in keyof SelectedFields<Fields, Columns>]: SelectedFields<Fields, Columns>[Key] }
  : Fields;

export interface ReadOptionsBase<
  RowType extends object = Row,
  Columns extends ReadSelection<RowType> = readonly ReadColumnName<RowType>[],
> {
  readonly columns?: Columns;
  readonly where?: RowFilter<RowType>;
  readonly timeZone?: string;
  readonly limit?: number;
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}
