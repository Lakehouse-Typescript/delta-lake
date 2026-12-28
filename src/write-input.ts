import { DeltaError, observePromise } from './errors.js';
import { isRecord, isRowRecord, setRowValue, type Row } from './schema.js';
import { StructBuilder } from './schema-builder.js';
import { isVariantScalarValue } from './variant.js';

// A queued write or a conflict retry can read these values long after the call.
// Keep live controls (signals, callbacks) and opaque objects by reference.
function copyInput(value: unknown, seen?: WeakMap<object, object>): unknown {
  if (typeof value !== 'object' || value === null) {return value;}
  if (value instanceof Date) {return new Date(value.getTime());}
  if (value instanceof Uint8Array) {return new Uint8Array(value);}
  if (isVariantScalarValue(value)) {return value;}
  const previous = seen?.get(value);
  if (previous) {return previous;}
  const copies = seen ?? new WeakMap<object, object>();
  if (value instanceof Map) {
    const map = new Map<unknown, unknown>();
    copies.set(value, map);
    value.forEach((item: unknown, key: unknown) => map.set(copyInput(key, copies), copyInput(item, copies)));
    return map;
  }
  if (!Array.isArray(value) && !isRecord(value) && !(value instanceof StructBuilder)) {return value;}
  const copy: object = Array.isArray(value) ? [] : {};
  Object.setPrototypeOf(copy, Reflect.getPrototypeOf(value));
  copies.set(value, copy);
  // Retain accessors for schema validation, including the column name on errors.
  for (const key of Reflect.ownKeys(value)) {
    const property = Object.getOwnPropertyDescriptor(value, key);
    if (!property) {continue;}
    if ('value' in property) {property.value = copyInput(property.value, copies);}
    Object.defineProperty(copy, key, property);
  }
  return copy;
}

export function captureWriteValue<T>(value: T): T;
export function captureWriteValue(value: unknown): unknown {
  return copyInput(value);
}

// Read settings once, including a getter that selects an overwrite mode.
// Batch sources are consumed separately, only when the write needs them.
export function captureWriteOptions<T extends object>(options: T): T;
export function captureWriteOptions(options: unknown): unknown {
  if (!isRowRecord(options)) {return options;}
  const copy: Row = {};
  for (let source: object | null = options; source && source !== Object.prototype; source = Reflect.getPrototypeOf(source)) {
    for (const key of Object.getOwnPropertyNames(source)) {
      if (key === 'constructor' || Object.hasOwn(copy, key)) {continue;}
      const value = options[key];
      const borrowed = key === 'rows' || key === 'columnar' || key === 'batches' || key === 'signal';
      setRowValue(copy, key, borrowed ? value : copyInput(value));
    }
  }
  return copy;
}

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

// Flat rows account for most of a large append. Build them directly without
// per-row cycle tracking or defining a property descriptor for every scalar.
function captureRow(input: unknown): unknown {
  if (!isRecord(input)) {return input;}
  if (Object.getOwnPropertySymbols(input).length || Reflect.getPrototypeOf(input) === null) {return copyInput(input);}
  const row: Row = {};
  for (const key of Object.getOwnPropertyNames(input)) {
    const property = Object.getOwnPropertyDescriptor(input, key);
    if (!property?.enumerable || !('value' in property)) {return copyInput(input);}
    setRowValue(row, key, copyInput(property.value));
  }
  return row;
}

export function captureRows(input: readonly unknown[]): Row[] {
  const rows = Array.from(input, captureRow);
  checkWriteValues(rows);
  if (!rows.every(isRowRecord)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta row object');}
  return rows;
}
