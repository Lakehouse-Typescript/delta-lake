import { DeltaError, observePromise } from './errors.js';
import { isRowRecord, type Row } from './schema.js';

// Observe every supplied rejection before the first storage await, including
// siblings of an invalid value. Accessors and one-shot streams stay lazy.
export function checkWriteColumns(columns: readonly ArrayLike<unknown>[]): void {
  let invalid = false;
  let seen: WeakSet<object> | undefined;
  function visit(value: unknown, nested = false): void {
    if (typeof value !== 'object' || value === null || ArrayBuffer.isView(value) || value instanceof Date) {return;}
    if (observePromise(value)) {invalid = true; return;}
    if (nested) {
      seen ??= new WeakSet();
      if (seen.has(value)) {return;}
      seen.add(value);
    }
    if (value instanceof Map) {
      value.forEach((item: unknown, key: unknown) => {visit(key, true); visit(item, true);});
      return;
    }
    for (const key in value) {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (descriptor && 'value' in descriptor) {visit(descriptor.value, true);}
    }
  }
  // Captured vectors are owned, dense arrays. Avoid enumerating their index keys.
  for (const column of columns) {
    if (ArrayBuffer.isView(column)) {continue;}
    for (let index = 0; index < column.length; index++) {visit(column[index]);}
  }
  if (invalid) {throw new DeltaError('INVALID_ARGUMENT', 'Expected synchronous Delta write values');}
}

export function checkWriteValues(values: readonly unknown[]): void {
  checkWriteColumns([values]);
}

export function captureRows(input: readonly unknown[]): Row[] {
  const rows = Array.from(input);
  checkWriteValues(rows);
  if (!rows.every(isRowRecord)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta row object');}
  return rows;
}
