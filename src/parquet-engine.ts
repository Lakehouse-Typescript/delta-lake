import { Buffer } from 'buffer';
import {
  parquetFooter,
  parquetReadChunks,
  parquetReadValues,
  parquetSchema as parquetSchemaApi,
} from 'parquet-typescript/internal';
import type { parquetTypes } from 'parquet-typescript/internal';
import { assertParquetPageSize } from './parquet-limits.js';
import { decompressZstdBounded } from './zstd-bounded.js';

export type AsyncBuffer = parquetTypes.AsyncBuffer;
export type ColumnChunk = parquetTypes.ColumnChunk;
export type ColumnData = parquetTypes.ColumnData;
export type Compressors = parquetTypes.Compressors;
export type FileMetaData = parquetTypes.FileMetaData;
export type RowGroup = parquetTypes.RowGroup;
export type SchemaElement = parquetTypes.SchemaElement;
export type SchemaTree = parquetTypes.SchemaTree;

export const compressors: Compressors = {
  ...parquetReadValues.parquetCompressors,
  ZSTD(compressed, outputLength) {
    assertParquetPageSize(outputLength);
    return decompressZstdBounded(compressed, outputLength);
  },
};

export interface DataFooter {
  metadata: FileMetaData;
  tree: SchemaTree;
  projected?: { metadata: FileMetaData; tree: SchemaTree };
}

export async function dataFooter(file: AsyncBuffer): Promise<DataFooter> {
  const ranges = {
    size: file.byteLength,
    async read(offset: number, length: number) {
      const bytes = new Uint8Array(await file.slice(offset, offset + length));
      if (bytes.byteLength !== length) {
        throw new RangeError('Incomplete Parquet footer read');
      }
      return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    },
  };
  const footer = await parquetFooter.readParquetFooter(ranges);
  return {
    metadata: footer.metadata,
    tree: parquetSchemaApi.parquetSchema({ schema: footer.metadata.schema }),
  };
}

export function projectedFooter(footer: DataFooter): NonNullable<DataFooter['projected']> {
  if (!footer.projected) {
    const metadata = metadataForRead(footer.metadata);
    footer.projected = {
      metadata,
      tree: parquetSchemaApi.parquetSchema({ schema: metadata.schema }),
    };
  }
  return footer.projected;
}

export function metadataForRead(metadata: FileMetaData): FileMetaData {
  return {
    ...metadata,
    schema: metadata.schema.map((element) => {
      if (element.converted_type === 'DECIMAL' || element.logical_type?.type === 'DECIMAL'
        || element.converted_type === 'MAP' || element.logical_type?.type === 'MAP'
        || element.logical_type?.type === 'VARIANT') {
        const physical = { ...element };
        delete physical.converted_type;
        delete physical.logical_type;
        return physical;
      }
      if (element.logical_type?.type === 'LIST' && !element.converted_type) {
        return { ...element, converted_type: 'LIST' };
      }
      return element;
    }),
  };
}

export async function readGroupColumnChunks(
  file: AsyncBuffer,
  metadata: FileMetaData,
  groupIndex: number,
  columns: readonly string[],
  signal?: AbortSignal,
): Promise<Map<string, ColumnData[]>> {
  const group = metadata.row_groups[groupIndex];
  if (!group) {
    throw new RangeError('Missing Parquet row group');
  }
  const groupMetadata: FileMetaData = {
    ...metadata,
    row_groups: [group],
    num_rows: group.num_rows,
  };
  const decoded = await parquetReadChunks.readParquetChunks({
    file,
    metadata: groupMetadata,
    columns: [...columns],
    ...(signal && { signal }),
  });
  let rowStart = 0;
  for (let index = 0; index < groupIndex; index++) {
    rowStart += Number(metadata.row_groups[index]?.num_rows ?? 0n);
  }
  if (!Number.isSafeInteger(rowStart)) {
    throw new RangeError('Parquet row group offset exceeds the supported range');
  }
  if (!rowStart) {
    return decoded;
  }
  return new Map([...decoded].map(([name, chunks]) => [
    name,
    chunks.map((chunk) => ({
      ...chunk,
      rowStart: chunk.rowStart + rowStart,
      rowEnd: chunk.rowEnd + rowStart,
    })),
  ]));
}

export function parquetFileForRead(file: AsyncBuffer): {
  size: number;
  read(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
} {
  return {
    size: file.byteLength,
    async read(offset, length, signal) {
      signal?.throwIfAborted();
      const bytes = new Uint8Array(await file.slice(offset, offset + length));
      signal?.throwIfAborted();
      if (bytes.byteLength !== length) {
        throw new RangeError('Incomplete Parquet read');
      }
      return bytes;
    },
  };
}
