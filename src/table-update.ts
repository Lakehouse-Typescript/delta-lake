import { DEFAULT, type WriteExpressions } from './expressions.js';
import { normalizeReplacement } from './flat-row-normalizer.js';
import { schemaBackedReadRow } from './read-row.js';
import { checkRow, normalizeField, requireRow, type DeltaSchema, type Row } from './schema.js';
import type { UpdateOptions } from './table.js';
import { copyCallbackRow } from './variant.js';
import { captureWriteValue, checkWriteValues } from './write-input.js';

export function bindUpdate<RowType extends object>(
  schema: DeltaSchema, values: UpdateOptions<RowType>['values'], expressions?: WriteExpressions,
): (row: Row) => Row {
  const normalize = normalizeReplacement(schema);
  const apply = (row: Row, patch: Row) =>
    expressions ? expressions.update(row, patch) : normalize({ ...row, ...patch });
  if (typeof values === 'function') {
    return row => {
      const patch = values(copyCallbackRow(schemaBackedReadRow<RowType>(row)));
      checkWriteValues([patch]);
      return apply(row, captureWriteValue(requireRow(patch)));
    };
  }

  // Validate a constant patch even when the predicate selects no rows.
  const patch: Row = values;
  checkRow(patch, new Set(schema.fields.map(({ name }) => name)));
  for (const field of schema.fields) {
    if (!Object.hasOwn(patch, field.name)) {continue;}
    const value = patch[field.name];
    if (expressions && (value === DEFAULT || value === undefined)) {continue;}
    normalizeField(patch, field);
  }
  return row => apply(row, patch);
}
