import { requireDefined } from './errors.js';
import type { ClusteringColumn } from './clustering.js';
import { isRecord, own, setRowValue } from './schema.js';

const maxStatisticCharacters = 32;

function statisticValueAtPath(value: unknown, path: readonly string[]): unknown {
  let current = value;
  for (const segment of path) {current = own(current, segment);}
  return current;
}

function setStatisticValueAtPath(record: Record<string, unknown>, path: readonly string[], value: unknown): void {
  let current = record;
  for (const segment of path.slice(0, -1)) {
    const nested = own(current, segment);
    if (isRecord(nested)) {
      current = nested;
    } else {
      const child: Record<string, unknown> = {};
      setRowValue(current, segment, child);
      current = child;
    }
  }
  const leaf = requireDefined(path.at(-1));
  if (value === undefined) {delete current[leaf];}
  else {setRowValue(current, leaf, value);}
}

function nextUnicodeScalar(codePoint: number): number | undefined {
  if (codePoint >= 0xD800 && codePoint <= 0xDFFF || codePoint === 0x10FFFF) {return;}
  return codePoint === 0xD7FF ? 0xE000 : codePoint + 1;
}

function truncatedStringBound(value: string, upper: boolean): { value?: string; truncated: boolean } {
  const prefix: string[] = [];
  let truncated = false;
  for (const character of value) {
    if (prefix.length === maxStatisticCharacters) {truncated = true; break;}
    const codePoint = character.codePointAt(0);
    prefix.push(character.length === 1 && codePoint !== undefined && codePoint >= 0xD800 && codePoint <= 0xDFFF
      ? '\uFFFD' : character);
  }
  if (!truncated) {return { value: prefix.join(''), truncated: false };}
  if (!upper) {return { value: prefix.join(''), truncated: true };}
  for (let index = prefix.length - 1; index >= 0; index--) {
    const next = nextUnicodeScalar(requireDefined(prefix[index]).codePointAt(0) ?? 0x10FFFF);
    if (next !== undefined) {return { value: `${prefix.slice(0, index).join('')}${String.fromCodePoint(next)}`, truncated: true };}
  }
  return { truncated: true };
}

export function boundStringStatistics(stats: Record<string, unknown>, columns: readonly ClusteringColumn[]): void {
  let changed = false;
  for (const column of columns) {
    if (column.field.type !== 'string') {continue;}
    for (const { name, upper } of [
      { name: 'minValues', upper: false },
      { name: 'maxValues', upper: true },
    ]) {
      const container = own(stats, name);
      const value = statisticValueAtPath(container, column.physicalPath);
      if (typeof value !== 'string') {continue;}
      const bound = truncatedStringBound(value, upper);
      if (!bound.truncated) {continue;}
      changed = true;
      if (isRecord(container)) {
        setStatisticValueAtPath(container, column.physicalPath, bound.value);
      }
    }
  }
  if (changed) {stats.tightBounds = false;}
}
