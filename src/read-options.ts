import type { ProgressCallback } from './progress.js';
import type { RowFilter } from './predicate.js';
import type { Row } from './schema.js';

export type ReadColumnName<RowType extends object = Row> = Extract<keyof RowType, string>;

export interface ReadOptionsBase<
  RowType extends object = Row,
  Columns extends readonly ReadColumnName<RowType>[] = readonly ReadColumnName<RowType>[],
> {
  readonly columns?: Columns;
  readonly where?: RowFilter<RowType>;
  readonly timeZone?: string;
  readonly limit?: number;
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}
