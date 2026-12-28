import { Buffer } from 'buffer';
import * as parquet from 'parquet-typescript';
import {
  parquetFooter,
  parquetReadChunks,
  parquetSchema as parquetSchemaApi,
} from 'parquet-typescript/internal';
import type { parquetTypes } from 'parquet-typescript/internal';
import { assertParquetRowGroup, maxParquetFooterBytes, maxParquetPageBytes, maxParquetPageValues } from './parquet-limits.js';

export type AsyncBuffer = parquetTypes.AsyncBuffer;
export type ColumnChunk = parquetTypes.ColumnChunk;
export type ColumnData = parquetTypes.ColumnData;
export type FileMetaData = parquetTypes.FileMetaData;
export type RowGroup = parquetTypes.RowGroup;
export type SchemaElement = parquetTypes.SchemaElement;
export type SchemaTree = parquetTypes.SchemaTree;

export interface DataFooter {
  metadata: FileMetaData;
  tree: SchemaTree;
  orderedFields?: ReadonlySet<SchemaElement>;
  projected?: { metadata: FileMetaData; tree: SchemaTree };
}

export async function dataFooter(file: AsyncBuffer, includeColumnStatistics = false): Promise<DataFooter> {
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
  // Older providers expose only the footer primitives. Predicate pruning also needs statistics.
  const provider: typeof parquet & {
    readParquetLayout?: (file: typeof ranges, options: { readLimits: { parquetFooterBytes: number } }) => Promise<DataFooter>;
  } = parquet;
  if (!includeColumnStatistics && provider.readParquetLayout) {
    return provider.readParquetLayout(ranges, { readLimits: { parquetFooterBytes: maxParquetFooterBytes } });
  }
  const footer = await parquetFooter.readParquetFooter(ranges, undefined, undefined, true, includeColumnStatistics, maxParquetFooterBytes);
  const metadata = includeColumnStatistics
    ? parquetFooter.parseParquetFooter(footer.start >= footer.suffixOffset
      ? footer.suffix.subarray(footer.start - footer.suffixOffset, -8)
      : new Uint8Array(await file.slice(footer.start, file.byteLength - 8)), false, maxParquetFooterBytes).metadata
    : footer.metadata;
  const orders = footer.statistics.typeOrders;
  const orderedFields = includeColumnStatistics ? new Set(
    metadata.schema.filter(({ type }) => type !== undefined).filter((_, index) => orders?.[index] === true),
  ) : undefined;
  return {
    metadata,
    tree: parquetSchemaApi.parquetSchema({ schema: metadata.schema }),
    ...(orderedFields ? { orderedFields } : {}),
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

function metadataForColumns(metadata: FileMetaData, columns: readonly string[]): FileMetaData {
  const [root, ...elements] = metadata.schema;
  if (!root || root.num_children === undefined) {return metadata;}
  const selected = new Set(columns);
  const schema: SchemaElement[] = [];
  let cursor = 0;
  let selectedFields = 0;
  for (let index = 0; index < root.num_children; index++) {
    const start = cursor;
    const element = elements[cursor++];
    if (!element) {return metadata;}
    let descendants = element.num_children ?? 0;
    while (descendants > 0) {
      const child = elements[cursor++];
      if (!child) {return metadata;}
      descendants += (child.num_children ?? 0) - 1;
    }
    if (selected.has(element.name)) {
      schema.push(...elements.slice(start, cursor));
      selectedFields++;
    }
  }
  if (cursor !== elements.length) {return metadata;}
  return {
    ...metadata,
    schema: [{ ...root, num_children: selectedFields }, ...schema],
    row_groups: metadata.row_groups.map((group) => ({
      ...group,
      columns: group.columns.filter((column) => {
        const name = column.meta_data?.path_in_schema[0];
        return name !== undefined && selected.has(name);
      }),
    })),
  };
}

export async function readGroupColumnChunks(
  file: AsyncBuffer,
  metadata: FileMetaData,
  groupIndex: number,
  columns: readonly string[],
  signal?: AbortSignal,
  physicalRow?: number,
): Promise<Map<string, ColumnData[]>> {
  const group = metadata.row_groups[groupIndex];
  if (!group) {
    throw new RangeError('Missing Parquet row group');
  }
  assertParquetRowGroup(group, columns);
  // Project only this group. Projecting the entire footer on each iteration
  // makes a scan quadratic in the number of row groups.
  const groupMetadata = metadataForColumns({
    ...metadata,
    row_groups: [group],
    num_rows: group.num_rows,
  }, columns);
  const decoded = await parquetReadChunks.readParquetChunks({
    file,
    metadata: groupMetadata,
    columns: [...columns],
    readLimits: {
      parquetStoredPageBytes: maxParquetPageBytes,
      parquetDecodedPageBytes: maxParquetPageBytes,
      parquetPageValues: maxParquetPageValues,
    },
    ...(signal && { signal }),
  });
  let rowStart = physicalRow ?? 0;
  if (physicalRow === undefined) {
    for (let index = 0; index < groupIndex; index++) {
      rowStart += Number(metadata.row_groups[index]?.num_rows ?? 0n);
    }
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
