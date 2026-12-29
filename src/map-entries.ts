import { Buffer } from 'buffer';
import { DeltaError } from './errors.js';
import { isPlainRecord } from './plain-record.js';
import { isVariantScalarValue } from './variant.js';

// JavaScript compares object keys by reference. Compare their contents while
// preserving array order, ignoring map order and keeping NaN distinct from null.
function content(value: unknown): unknown {
  if (typeof value === 'bigint') {return {long: String(value)};}
  if (typeof value === 'number' && !Number.isFinite(value)) {return {number: String(value)};}
  if (typeof value === 'symbol') {return {variant: null};}
  if (value instanceof Uint8Array) {return {bytes: Buffer.from(value).toString('base64')};}
  if (value instanceof Date) {return {date: value.getTime()};}
  if (Array.isArray(value)) {return value.map(content);}
  if (value instanceof Map) {
    const entries = Array.from(value, ([key, item]: [unknown, unknown]) => {
      const normalized = content(key);
      return {order: JSON.stringify(normalized), pair: [normalized, content(item)]};
    });
    entries.sort((a, b) => {
      if (a.order === b.order) {return 0;}
      return a.order < b.order ? -1 : 1;
    });
    return {map: entries.map(entry => entry.pair)};
  }
  if (isPlainRecord(value)) {
    const fields = Object.keys(value).sort().map(name => [name, content(value[name])]);
    return isVariantScalarValue(value) ? {scalar: fields} : {struct: fields};
  }
  return value;
}

function duplicate(): never {
  throw new DeltaError('INVALID_ARGUMENT', 'Duplicate Delta map key');
}

// Preserve all input pairs until we can check for collisions. Adapters check
// exact matches first, then the schema checks again after type conversion.
export function mapFromPairs(pairs: readonly [unknown, unknown][]): Map<unknown, unknown> {
  const result = new Map(pairs);
  if (result.size !== pairs.length) {duplicate();}
  return result;
}

export function checkObjectKeys(map: ReadonlyMap<unknown, unknown>): void {
  if (map.size < 2) {return;}
  const seen = new Set<string>();
  for (const key of map.keys()) {
    const id = JSON.stringify(content(key));
    if (seen.has(id)) {duplicate();}
    seen.add(id);
  }
}
