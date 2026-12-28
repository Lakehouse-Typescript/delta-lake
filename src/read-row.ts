import type { Row } from './schema.js';
import { unwrapPreservedVariantValue } from './variant.js';

/** @internal */
export function schemaBackedReadRow<RowType extends object>(row: Row, hasVariant = true): RowType {
  return (hasVariant ? unwrapPreservedVariantValue(row, true) : row) as RowType;
}
