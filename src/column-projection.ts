import { DeltaError } from './errors.js';
import type { DeltaField, DeltaSchema } from './schema.js';

/** @internal */
export function requireColumns(schema: DeltaSchema, names: readonly string[] | undefined): readonly DeltaField[] {
  if (names === undefined) {return schema.fields;}
  if (new Set(names).size !== names.length) {throw new DeltaError('INVALID_OPERATION', 'Delta column projection contains duplicates');}
  return names.map((name) => {
    const field = schema.fields.find((item) => item.name === name);
    if (!field) {throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${name}`);}
    return field;
  });
}
