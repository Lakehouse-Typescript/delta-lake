import { DeltaError, requireDefined } from './errors.js';
import { copyRowGroups } from './parquet-row-group-copy.js';
import { dataFileRowCount, readFlatColumns } from './parquet.js';
import type { AddFile } from './protocol.js';
import { fileRecordCount } from './statistics.js';
import type { DeltaStorage } from './storage.js';
import { throwIfAborted } from './progress.js';
import type { ProgressCallback } from './progress.js';
import type { DeltaField } from './schema.js';
import { parquetWriteOptions } from './parquet-write-options.js';
import type { ColumnarAppend, CompactionBatch } from './writer.js';

interface CompactionOptions {
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
  readonly filesTotal?: number;
}

const maxInputBytes = 64n * 1024n * 1024n;
const maxInputFiles = 128;

export async function compactionColumns(
  storage: DeltaStorage, files: readonly AddFile[], fields: readonly DeltaField[],
): Promise<ColumnarAppend | undefined> {
  const groups: ArrayLike<unknown>[][] = [];
  let rowCount = 0;
  for (let start = 0; start < files.length; start += 8) {
    const parts = await Promise.all(files.slice(start, start + 8).map((file) => readFlatColumns(storage, file, fields)));
    for (const part of parts) {
      if (!part) {return;}
      for (const group of part) {
        groups.push(group);
        rowCount += requireDefined(group[0]).length;
      }
    }
  }
  const columns = Object.fromEntries(fields.map(({ name }, index) => {
    const column = new Array<unknown>(rowCount);
    let offset = 0;
    for (const group of groups) {
      const values = requireDefined(group[index]);
      for (let row = 0; row < values.length; row++) {column[offset++] = values[row] ?? null;}
    }
    return [name, column];
  }));
  return { rowCount, columns };
}

function canUseFlatCompaction(tracking: unknown, flat: boolean, files: readonly AddFile[]): boolean {
  return !tracking && flat && !files.some((file) => file.deletionVector);
}

export async function fastCompactionBatch(
  storage: DeltaStorage, files: readonly AddFile[], fields: readonly DeltaField[], tracking: unknown, flat: boolean,
  copyGroups: boolean, maxRows: number, configuration: Readonly<Record<string, string>>, signal?: AbortSignal,
): Promise<CompactionBatch | undefined> {
  if (!canUseFlatCompaction(tracking, flat, files)) {return;}
  if (copyGroups) {
    const copied = await copyRowGroups(storage, files, fields, maxRows, parquetWriteOptions(configuration));
    throwIfAborted(signal);
    if (copied) {return { file: { values: {}, rowCount: copied.rowCount, encode: () => copied.encoded } };}
  }
  const columnar = await compactionColumns(storage, files, fields);
  throwIfAborted(signal);
  if (!columnar) {return;}
  if (columnar.rowCount > maxRows) {throw new DeltaError('INVALID_OPERATION', 'Compaction input exceeds the planned row limit');}
  return { columnar };
}

export async function compactionBins(
  storage: DeltaStorage, files: Iterable<AddFile, void, unknown>, partitionKey: (file: AddFile) => string, maxRowsPerFile: number,
  includeSingleton?: (file: AddFile) => boolean, options: CompactionOptions = {},
): Promise<AddFile[][]> {
  const rowBudget = BigInt(maxRowsPerFile);
  const partitions = new Map<string, AddFile[]>();
  let filesProcessed = 0;
  for (const file of files) {
    throwIfAborted(options.signal);
    const key = partitionKey(file);
    const group = partitions.get(key);
    if (group) {group.push(file);}
    else {partitions.set(key, [file]);}
    filesProcessed++;
    options.onProgress?.({ operation: 'optimize', phase: 'planning', filesProcessed,
      ...(options.filesTotal === undefined ? {} : { filesTotal: options.filesTotal }) });
  }

  const bins: AddFile[][] = [];
  for (const group of partitions.values()) {
    if (group.length < 2 && !includeSingleton?.(requireDefined(group[0]))) {continue;}
    let bin: AddFile[] = [];
    let rows = 0n;
    let bytes = 0n;
    const finish = () => {
      if (bin.length > 1 || bin.length === 1 && includeSingleton?.(requireDefined(bin[0]))) {bins.push(bin);}
      bin = [];
      rows = 0n;
      bytes = 0n;
    };
    for (const file of group) {
      throwIfAborted(options.signal);
      const size = BigInt(file.size);
      if (size < 0n || size >= maxInputBytes) {continue;}
      const count = fileRecordCount(file) ?? await dataFileRowCount(storage, file);
      throwIfAborted(options.signal);
      // Physical rows are an upper bound when a file has a deletion vector.
      if (count > rowBudget) {continue;}
      if (rows + count > rowBudget || bytes + size > maxInputBytes || bin.length === maxInputFiles) {finish();}
      bin.push(file);
      rows += count;
      bytes += size;
    }
    finish();
  }
  return bins;
}
