import type { Row } from './schema.js';
import { unwrapPreservedVariantValue } from './variant.js';

/** @internal */
export function schemaBackedReadRow<RowType extends object>(row: Row): RowType {
  return unwrapPreservedVariantValue(row, true) as RowType;
}
