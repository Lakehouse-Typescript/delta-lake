import { readParquet } from 'parquet-typescript';
import { parquetSchema } from 'parquet-typescript/internal';
import { DeltaError } from './errors.js';
import type { AddFile } from './protocol.js';
import { dataLocation, readData } from './storage.js';
import type { DeltaStorage } from './storage.js';
import { fileRecordCount } from './statistics.js';
import { dateFromEpochDays, isRecord } from './schema.js';
import {
  dataFooter as readDataFooter,
  parquetFileForRead,
  projectedFooter,
} from './parquet-engine.js';
import type { AsyncBuffer, DataFooter, SchemaTree } from './parquet-engine.js';
import { assertParquetRowGroup, maxParquetFooterBytes, maxParquetPageBytes, maxParquetPageValues, normalizeParquetError, parquetRowCount } from './parquet-limits.js';

export { projectedFooter };
export type { DataFooter };

function buffer(bytes: Uint8Array): ArrayBuffer {
  return bytes.buffer instanceof ArrayBuffer
    ? bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength)
    : new Uint8Array(bytes).buffer;
}

function normalizeParquetTimestamp(value: unknown, node: SchemaTree): bigint | undefined {
  // The public Parquet reader returns INT96 and millisecond timestamps in microseconds.
  const logical = node.element.logical_type;
  if (logical?.type !== 'TIMESTAMP' || logical.unit !== 'NANOS') {return;}
  let raw: bigint | undefined;
  if (typeof value === 'bigint') {raw = value;}
  else if (typeof value === 'number' && Number.isSafeInteger(value)) {raw = BigInt(value);}
  if (raw === undefined) {return;}
  const quotient = raw / 1_000n;
  return raw % 1_000n < 0n ? quotient - 1n : quotient;
}

function normalizeRawParquetDates(value: unknown, node: SchemaTree): unknown {
  if (value == null) {return value;}
  const timestamp = normalizeParquetTimestamp(value, node);
  if (timestamp !== undefined) {return timestamp;}
  if ((node.element.logical_type?.type === 'DATE' || node.element.converted_type === 'DATE')
    && typeof value === 'number' && Number.isInteger(value)) {
    return dateFromEpochDays(value);
  }
  if (Array.isArray(value)) {
    const item = parquetSchema.parquetListElement(node) ?? node;
    return Array.from<unknown, unknown>(value, (entry) => normalizeRawParquetDates(entry, item));
  }
  if (!isRecord(value)) {return value;}
  const normalized = { ...value };
  for (const child of node.children) {
    const name = child.element.name;
    if (Object.hasOwn(value, name)) {
      normalized[name] = normalizeRawParquetDates(value[name], child);
    }
  }
  return normalized;
}

export async function parquetFile(
  storage: DeltaStorage,
  path: string,
  size?: number | bigint,
  signal?: AbortSignal,
): Promise<AsyncBuffer> {
  const { key, external } = dataLocation(path);
  const stat = external ? storage.statExternal : storage.stat;
  if (size === undefined) {
    size = (await stat?.call(storage, key))?.size;
  }
  if (size !== undefined && Number.isSafeInteger(Number(size)) && Number(size) >= 0) {
    const byteLength = Number(size);
    const limit = storage.maxWholeFileReadBytes ?? 512 * 1024;
    if (!Number.isSafeInteger(limit) || limit < 0) {
      throw new DeltaError('INVALID_ARGUMENT', 'Expected a nonnegative whole-file read limit in bytes');
    }
    const readWhole = byteLength <= Math.min(limit, 512 * 1024);
    let complete: ArrayBuffer | undefined;
    let completeRead: Promise<ArrayBuffer> | undefined;
    let tail: { start: number; bytes: ArrayBuffer } | undefined;
    return {
      byteLength,
      async slice(start, end = byteLength) {
        if (complete) {return complete.slice(start, end);}
        if (readWhole) {
          completeRead ??= readData(storage, path, undefined, signal).then((contents) => {
            if (contents.length !== byteLength) {
              throw new DeltaError('IO_FAILURE', 'Incomplete Parquet read');
            }
            const whole = buffer(contents);
            complete = whole;
            return whole;
          }).catch((error: unknown) => {
            completeRead = undefined;
            throw error;
          });
          const contents = await completeRead;
          return contents.slice(start, end);
        }
        if (tail && start >= tail.start && end <= byteLength) {
          return tail.bytes.slice(start - tail.start, end - tail.start);
        }
        const contents = await readData(storage, path, { start, end }, signal);
        if (contents.length !== end - start) {
          throw new DeltaError('IO_FAILURE', 'Incomplete Parquet read');
        }
        const bytes = buffer(contents);
        if (end === byteLength && bytes.byteLength <= 512 * 1024) {
          tail = { start, bytes };
        }
        return bytes;
      },
    };
  }
  const contents = await readData(storage, path, undefined, signal);
  return {
    byteLength: contents.length,
    slice: (start, end) => buffer(contents.subarray(start, end)),
  };
}

export async function dataFooter(
  file: AsyncBuffer,
  _storage: DeltaStorage,
  _path: string,
  includeColumnStatistics = false,
): Promise<DataFooter> {
  try {
    return await readDataFooter(file, includeColumnStatistics);
  } catch (error) {
    throw normalizeParquetError(error);
  }
}

export async function dataFileRowCount(
  storage: DeltaStorage,
  { path, size }: AddFile,
): Promise<bigint> {
  const file = await parquetFile(storage, path, size);
  const { metadata } = await dataFooter(file, storage, path);
  if (metadata.num_rows < 0n) {
    throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet row count');
  }
  return metadata.num_rows;
}

export async function fileRowCount(storage: DeltaStorage, file: AddFile): Promise<bigint> {
  return fileRecordCount(file) ?? dataFileRowCount(storage, file);
}

export async function readParquetRecords(
  storage: DeltaStorage,
  path: string,
): Promise<Record<string, unknown>[]> {
  try {
    const file = await parquetFile(storage, path);
    const { metadata, tree } = await dataFooter(file, storage, path);
    const rowCount = parquetRowCount(metadata);
    for (const group of metadata.row_groups) {assertParquetRowGroup(group);}
    const rows = await readParquet(parquetFileForRead(file), { readLimits: {
      parquetFooterBytes: maxParquetFooterBytes, parquetStoredPageBytes: maxParquetPageBytes,
      parquetDecodedPageBytes: maxParquetPageBytes, parquetPageValues: maxParquetPageValues,
    } });
    if (rows.length !== rowCount) {
      throw new DeltaError('CORRUPT_DATA', 'Unexpected Parquet row count');
    }
    return rows.map((row) => {
      const normalized = normalizeRawParquetDates(row, tree);
      return isRecord(normalized) ? normalized : row;
    });
  } catch (error) {
    throw normalizeParquetError(error);
  }
}

export function unscaled(value: unknown): bigint {
  if (value instanceof Uint8Array) {
    if (value.byteLength >= 8 && value.byteLength <= 16) {
      const view = new DataView(value.buffer, value.byteOffset, value.byteLength);
      if (value.byteLength === 8) {
        return view.getBigInt64(0);
      }
      const highBytes = value.byteLength - 8;
      let high: bigint;
      if (highBytes === 8) {
        high = view.getBigInt64(0);
      } else if (highBytes === 1) {
        high = BigInt(view.getInt8(0));
      } else {
        high = unscaled(value.subarray(0, highBytes));
      }
      return (high << 64n) | view.getBigUint64(highBytes);
    }
    let integer = 0n;
    for (const byte of value) {
      integer = (integer << 8n) + BigInt(byte);
    }
    return BigInt.asIntN(value.byteLength * 8, integer);
  }
  if (typeof value === 'bigint' || (typeof value === 'number' && Number.isSafeInteger(value))) {
    return BigInt(value);
  }
  throw new DeltaError('CORRUPT_DATA', 'Invalid physical Parquet decimal value');
}
