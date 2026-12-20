import { maxLong } from './schema.js';
import type { StorageEntry } from './storage.js';

export interface LogCompaction {
  readonly first: bigint;
  readonly last: bigint;
  readonly name: string;
}

export function logCompactions(entries: readonly StorageEntry[]): LogCompaction[] {
  const result: LogCompaction[] = [];
  for (const { name } of entries) {
    const match = /^(\d{20})\.(\d{20})\.compacted\.json$/.exec(name);
    if (!match?.[1] || !match[2]) {continue;}
    const first = BigInt(match[1]);
    const last = BigInt(match[2]);
    if (first < last && last <= maxLong) {result.push({ first, last, name });}
  }
  return result.sort((left, right) => {
    if (left.first !== right.first) {return left.first < right.first ? -1 : 1;}
    return left.last > right.last ? -1 : Number(left.last < right.last);
  });
}
