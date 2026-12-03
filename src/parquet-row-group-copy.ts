import { DeltaError, requireDefined } from './errors.js';
import { isDeepStrictEqual } from 'node:util';
import { parquetFooter, parquetWriteByte, parquetWriteFile } from 'parquet-typescript/internal';
import type { ColumnChunk, FileMetaData, RowGroup, SchemaElement } from './parquet-engine.js';
import type { EncodedParquet, ParquetColumnBounds } from './parquet-write-types.js';
import type { ParquetWriteOptions } from './parquet-write-options.js';
import type { AddFile } from './protocol.js';
import type { DeltaField } from './schema.js';
import { dataLocation } from './storage.js';
import type { DeltaStorage } from './storage.js';

const parquetMagic = 0x31524150;
const maxInputBytes = 8 * 1024 * 1024;
const statisticsStringLimit = 16;
type WrittenRowGroup =
  InstanceType<typeof parquetWriteFile.ParquetWriter>['rowGroups'][number];
type WrittenColumnChunk = WrittenRowGroup['columns'][number];
type WrittenColumnMetadata = NonNullable<WrittenColumnChunk['meta_data']>;
type WrittenStatistics = NonNullable<WrittenColumnMetadata['statistics']>;
type WrittenStatisticBound = NonNullable<WrittenStatistics['min_value']>;
type StatisticBoundKey = 'min' | 'max' | 'min_value' | 'max_value';
const statisticBoundKeys: readonly StatisticBoundKey[] = ['min', 'max', 'min_value', 'max_value'];

interface RelocatedGroup {
  rowGroup: WrittenRowGroup;
  pageEnd: number;
}

function metadataFor(bytes: Uint8Array): FileMetaData {
  if (bytes.byteLength < 12 || new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(bytes.byteLength - 4, true) !== parquetMagic) {
    throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet footer magic');
  }
  const footerLength = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(bytes.byteLength - 8, true);
  const footerStart = bytes.byteLength - footerLength - 8;
  if (footerStart < 4) {throw new DeltaError('CORRUPT_DATA', 'Invalid Parquet footer length');}
  return parquetFooter.parseParquetFooter(bytes.subarray(footerStart, bytes.byteLength - 8)).metadata;
}

function isCorruptFooterError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {return false;}
  try {
    const icebergCode: unknown = Object.getOwnPropertyDescriptor(error, 'icebergCode')?.value;
    const deltaCode: unknown = Object.getOwnPropertyDescriptor(error, 'deltaCode')?.value;
    return icebergCode === 'CORRUPT_DATA' || deltaCode === 'CORRUPT_DATA';
  } catch {
    return false;
  }
}

function compatibleSchema(schema: readonly SchemaElement[], fields: readonly DeltaField[]): boolean {
  if (schema.length !== fields.length + 1 || schema[0]?.num_children !== fields.length) {return false;}
  return fields.every((field, index) => {
    const column = requireDefined(schema[index + 1]);
    if (column.name !== field.name || column.repetition_type !== (field.nullable ? 'OPTIONAL' : 'REQUIRED')) {return false;}
    if (field.type === 'string') {
      return column.type === 'BYTE_ARRAY' && column.converted_type === 'UTF8' && column.logical_type?.type === 'STRING';
    }
    return !column.logical_type && !column.converted_type
      && (field.type === 'long' && column.type === 'INT64' || field.type === 'integer' && column.type === 'INT32');
  });
}

function pageVersionCompatible(meta: NonNullable<ColumnChunk['meta_data']>, options: ParquetWriteOptions): boolean {
  if (options.pageVersion === undefined) {return true;}
  const type = options.pageVersion === 1 ? 'DATA_PAGE' : 'DATA_PAGE_V2';
  const pages = meta.encoding_stats?.filter(({ page_type }) => page_type === 'DATA_PAGE' || page_type === 'DATA_PAGE_V2');
  return Boolean(pages?.length && pages.every(({ page_type }) => page_type === type));
}

function columnMetadataCompatible(
  column: ColumnChunk, element: SchemaElement, rows: bigint, options: ParquetWriteOptions,
): boolean {
  const meta = column.meta_data;
  if (!meta || meta.type !== element.type || meta.path_in_schema.length !== 1 || meta.path_in_schema[0] !== element.name
    || meta.num_values !== rows || column.file_path !== undefined || column.crypto_metadata !== undefined
    || column.encrypted_column_metadata !== undefined
    || meta.index_page_offset !== undefined || meta.key_value_metadata?.length) {return false;}
  return (options.codec === undefined || meta.codec === options.codec) && pageVersionCompatible(meta, options);
}

function columnRange(meta: NonNullable<ColumnChunk['meta_data']>, next: bigint, dataEnd: number): { start: bigint; end: bigint } | undefined {
  const start = meta.dictionary_page_offset ?? meta.data_page_offset;
  const end = start + meta.total_compressed_size;
  if (start !== next || end > BigInt(dataEnd) || meta.data_page_offset < start || meta.data_page_offset >= end
    || meta.dictionary_page_offset === meta.data_page_offset || meta.total_uncompressed_size <= 0n) {return;}
  return { start, end };
}

function appendAuxiliaryRange(
  offset: bigint | undefined,
  length: number | undefined,
  pageEnd: bigint,
  dataEnd: bigint,
  ranges: Array<[bigint, bigint]>,
): boolean {
  if (offset === undefined && length === undefined) {return true;}
  if (offset === undefined || length === undefined || length <= 0) {return false;}
  const end = offset + BigInt(length);
  if (offset < pageEnd || end > dataEnd) {return false;}
  ranges.push([offset, end]);
  return true;
}

function validAuxiliaryRanges(group: RowGroup, pageEnd: bigint, dataEnd: bigint): boolean {
  const ranges: Array<[bigint, bigint]> = [];
  for (const { meta_data: metadata, ...chunk } of group.columns) {
    if (!appendAuxiliaryRange(chunk.offset_index_offset, chunk.offset_index_length, pageEnd, dataEnd, ranges)
      || !appendAuxiliaryRange(chunk.column_index_offset, chunk.column_index_length, pageEnd, dataEnd, ranges)) {return false;}
    const bloomOffset = metadata?.bloom_filter_offset;
    const bloomLength = metadata?.bloom_filter_length;
    if (bloomOffset !== undefined) {
      if (bloomOffset < pageEnd || bloomOffset >= dataEnd) {return false;}
      if (bloomLength !== undefined && !appendAuxiliaryRange(bloomOffset, bloomLength, pageEnd, dataEnd, ranges)) {return false;}
    } else if (bloomLength !== undefined) {return false;}
  }
  ranges.sort(([left], [right]) => left < right ? -1 : Number(left > right));
  return ranges.every(([start], index) => index === 0 || start >= requireDefined(ranges[index - 1])[1]);
}

function writtenStatisticBound(
  value: unknown,
  element: SchemaElement,
): WrittenStatisticBound | undefined {
  if (
    typeof value === 'number' || typeof value === 'bigint' ||
    typeof value === 'boolean' || value instanceof Uint8Array
  ) {
    return value;
  }
  if (
    typeof value === 'string' && element.type === 'BYTE_ARRAY' &&
    (element.converted_type === 'UTF8' || element.logical_type?.type === 'STRING')
  ) {
    return Buffer.from(value, 'utf8');
  }
}

function writtenStatistics(
  source: NonNullable<ColumnChunk['meta_data']>['statistics'],
  element: SchemaElement,
): WrittenStatistics | undefined {
  if (!source || source.null_count === undefined) {
    return;
  }
  const statistics: WrittenStatistics = {
    null_count: source.null_count,
    ...(source.distinct_count !== undefined && {
      distinct_count: source.distinct_count,
    }),
    ...(source.is_min_value_exact !== undefined && {
      is_min_value_exact: source.is_min_value_exact,
    }),
    ...(source.is_max_value_exact !== undefined && {
      is_max_value_exact: source.is_max_value_exact,
    }),
  };
  for (const key of statisticBoundKeys) {
    const value = source[key];
    if (value === undefined) {continue;}
    const bound = writtenStatisticBound(value, element);
    if (bound === undefined) {
      if (key === 'min' || key === 'min_value') {
        statistics.is_min_value_exact = false;
      } else {
        statistics.is_max_value_exact = false;
      }
    } else {
      statistics[key] = bound;
    }
  }
  const nanCount: unknown = Reflect.get(source, 'nan_count');
  if (typeof nanCount === 'bigint') {
    statistics.nan_count = nanCount;
  }
  return statistics;
}

function shiftedColumn(
  column: ColumnChunk,
  start: bigint,
  shift: bigint,
  element: SchemaElement,
): WrittenColumnChunk {
  const meta = requireDefined(column.meta_data);
  const { statistics: sourceStatistics, ...metadataWithoutStatistics } = meta;
  const statistics = writtenStatistics(sourceStatistics, element);
  if (statistics && element.type === 'BYTE_ARRAY' &&
      (element.converted_type === 'UTF8' || element.logical_type?.type === 'STRING')) {
    if (element.type === 'BYTE_ARRAY' && (element.converted_type === 'UTF8' || element.logical_type?.type === 'STRING')) {
      const minBytes = statistics.min_value instanceof Uint8Array
        ? statistics.min_value.byteLength : 0;
      const maxBytes = statistics.max_value instanceof Uint8Array
        ? statistics.max_value.byteLength : 0;
      if (statistics.min_value !== undefined && minBytes > statisticsStringLimit) {
        statistics.is_min_value_exact = false;
      }
      if (statistics.max_value !== undefined && maxBytes > statisticsStringLimit) {
        statistics.is_max_value_exact = false;
      }
    }
  }
  const metadata: WrittenColumnMetadata = { ...metadataWithoutStatistics };
  if (statistics) {metadata.statistics = statistics;}
  delete metadata.size_statistics;
  delete metadata.bloom_filter_offset;
  delete metadata.bloom_filter_length;
  metadata.data_page_offset = meta.data_page_offset + shift;
  if (meta.dictionary_page_offset === undefined) {delete metadata.dictionary_page_offset;}
  else {metadata.dictionary_page_offset = start + shift;}
  return { file_offset: 0n, meta_data: metadata };
}

function relocateGroup(
  group: RowGroup, schema: readonly SchemaElement[], dataEnd: number, outputOffset: number, options: ParquetWriteOptions,
): RelocatedGroup | undefined {
  if (group.columns.length !== schema.length - 1 || group.sorting_columns?.length) {return;}
  let next = 4n;
  let uncompressed = 0n;
  const columns: WrittenColumnChunk[] = [];
  const shift = BigInt(outputOffset - 4);
  for (const [index, column] of group.columns.entries()) {
    const meta = column.meta_data;
    const element = requireDefined(schema[index + 1]);
    if (!meta || !columnMetadataCompatible(column, element, group.num_rows, options)) {return;}
    const range = columnRange(meta, next, dataEnd);
    if (!range) {return;}
    columns.push(shiftedColumn(column, range.start, shift, element));
    next = range.end;
    uncompressed += meta.total_uncompressed_size;
  }
  if (next > BigInt(dataEnd) || !validAuxiliaryRanges(group, next, BigInt(dataEnd))
    || group.total_byte_size !== uncompressed
    || group.total_compressed_size !== undefined && group.total_compressed_size !== next - 4n) {return;}
  return {
    rowGroup: { columns, num_rows: group.num_rows, total_byte_size: uncompressed,
      file_offset: BigInt(outputOffset), total_compressed_size: next - 4n },
    pageEnd: Number(next),
  };
}

function integerBounds(fields: readonly DeltaField[], groups: readonly RowGroup[]): Map<string, ParquetColumnBounds> {
  const bounds = new Map<string, ParquetColumnBounds>();
  for (const [index, field] of fields.entries()) {
    if (field.type !== 'long' && field.type !== 'integer') {continue;}
    let nullCount = 0;
    let minimum: bigint | number | undefined;
    let maximum: bigint | number | undefined;
    let complete = true;
    for (const group of groups) {
      const stats = requireDefined(requireDefined(group.columns[index]).meta_data).statistics;
      const count = stats?.null_count;
      if (!stats || count === undefined || count < 0n || count > group.num_rows) {
        complete = false;
        break;
      }
      nullCount += Number(count);
      if (count === group.num_rows) {continue;}
      const low = stats.min_value;
      const high = stats.max_value;
      const numeric = typeof low === 'bigint' && typeof high === 'bigint'
        || typeof low === 'number' && typeof high === 'number';
      if (!numeric || low > high
        || stats.is_min_value_exact === false || stats.is_max_value_exact === false) {
        complete = false;
        break;
      }
      if (minimum === undefined || low < minimum) {minimum = low;}
      if (maximum === undefined || high > maximum) {maximum = high;}
    }
    if (complete) {
      bounds.set(field.name, {
        nullCount,
        ...(minimum === undefined ? {} : { minimum }),
        ...(maximum === undefined ? {} : { maximum }),
      });
    }
  }
  return bounds;
}

function validRowGroup(
  metadata: FileMetaData,
  rowCount: bigint,
  maxRows: number,
): RowGroup | undefined {
  const group = metadata.row_groups[0];
  if (
    !group || metadata.row_groups.length !== 1 ||
    metadata.num_rows !== group.num_rows || group.num_rows <= 0n ||
    rowCount + group.num_rows > maxRows ||
    metadata.key_value_metadata?.some(({ key }) => key !== 'ARROW:schema')
  ) {
    return;
  }
  return group;
}

function sameParquetWriterMetadata(
  metadata: FileMetaData,
  first: FileMetaData,
): boolean {
  return metadata.version === first.version &&
    isDeepStrictEqual(metadata.schema, first.schema) &&
    isDeepStrictEqual(
      metadata.key_value_metadata,
      first.key_value_metadata,
    );
}

// Only copy contiguous, single-group plain Parquet files with the same scalar schema.
export async function copyRowGroups(
  storage: DeltaStorage, files: readonly AddFile[], fields: readonly DeltaField[], maxRows: number, options: ParquetWriteOptions = {},
): Promise<{ rowCount: number; encoded: EncodedParquet } | undefined> {
  let totalBytes = 0;
  const keys: string[] = [];
  for (const file of files) {
    const size = Number(file.size);
    totalBytes += size;
    if (!Number.isSafeInteger(size) || size < 12 || totalBytes > maxInputBytes) {return;}
    const { key, external } = dataLocation(file.path);
    if (external) {return;}
    keys.push(key);
  }
  let writer: InstanceType<typeof parquetWriteByte.ByteWriter> | undefined;
  let parquetWriter: InstanceType<typeof parquetWriteFile.ParquetWriter> | undefined;
  const rowGroups: WrittenRowGroup[] = [];
  let rowCount = 0n;
  let first: FileMetaData | undefined;
  for (let offset = 0; offset < keys.length; offset += 16) {
    const inputs = await Promise.all(keys.slice(offset, offset + 16).map((key) => storage.read(key)));
    for (const [index, bytes] of inputs.entries()) {
      if (bytes.length !== Number(requireDefined(files[offset + index]).size)
        || new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(0, true) !== parquetMagic) {return;}
      let metadata: FileMetaData | undefined;
      try {
        metadata = metadataFor(bytes);
      } catch (error) {
        if (isCorruptFooterError(error)) {return;}
        throw error;
      }
      if (!metadata) {return;}
      const dataEnd = bytes.length - metadata.metadata_length - 8;
      const group = validRowGroup(metadata, rowCount, maxRows);
      if (!group) {return;}
      if (first) {
        if (!sameParquetWriterMetadata(metadata, first)) {return;}
      } else {
        if (!compatibleSchema(metadata.schema, fields)) {return;}
        first = metadata;
        writer = new parquetWriteByte.ByteWriter(totalBytes);
        parquetWriter = new parquetWriteFile.ParquetWriter({
          writer,
          schema: first.schema,
          codec: 'UNCOMPRESSED',
          ...(first.key_value_metadata ? { kvMetadata: first.key_value_metadata } : {}),
          createdBy: 'delta-lake-ts',
          version: first.version,
        });
      }
      const output = requireDefined(writer);
      const relocated = relocateGroup(group, requireDefined(first).schema, dataEnd, output.offset, options);
      if (!relocated) {return;}
      output.appendBytes(bytes.subarray(4, relocated.pageEnd));
      rowGroups.push(relocated.rowGroup);
      rowCount += group.num_rows;
    }
  }
  if (!first || !writer || !parquetWriter) {return;}
  parquetWriter.rowGroups.push(...rowGroups);
  parquetWriter.rowCount = rowCount;
  parquetWriter.finish();
  return { rowCount: Number(rowCount), encoded: { bytes: writer.getBytes(), bounds: integerBounds(fields, rowGroups) } };
}
