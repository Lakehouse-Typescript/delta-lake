import assert from 'node:assert/strict';
import {
  parquetFooter,
  parquetSchema as parquetSchemaApi,
  parquetWrite,
  parquetWriteByte,
  parquetWriteFile,
  parquetThrift,
  parquetThriftFields,
} from 'parquet-typescript/internal';

export async function saveParquetFile(storage, key, bytes) {
  assert.equal(await storage.create(key, bytes), true);
  return { path: key, size: bytes.length, partitionValues: {} };
}

export function parquetMetadata(input) {
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
  if (bytes.length < 12) {throw new RangeError('Invalid Parquet file');}
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const footerLength = view.getUint32(bytes.byteLength - 8, true);
  const footerStart = bytes.byteLength - footerLength - 8;
  if (footerStart < 4) {throw new RangeError('Invalid Parquet footer length');}
  return parquetFooter.parseParquetFooter(bytes.subarray(footerStart, bytes.byteLength - 8)).metadata;
}

export function parquetSchema(metadata) {
  return parquetSchemaApi.parquetSchema(metadata);
}

export function parquetWriteBuffer({
  schema,
  columnData,
  codec = 'SNAPPY',
  pageSize,
  kvMetadata,
}) {
  const properties = {
    'write.parquet.compression-codec': codec.toLowerCase(),
    'write.parquet.page-index-enabled': 'false',
    ...(pageSize === undefined ? {} : { 'write.parquet.page-size-bytes': String(pageSize) }),
  };
  return parquetWrite.encodeParquetColumns({
    schema,
    columns: columnData,
    properties,
    ...(kvMetadata ? { metadata: kvMetadata } : {}),
    createdBy: 'delta-lake',
  }).bytes;
}

export function rewriteParquetMetadata(input, edit = () => {}) {
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
  const metadata = parquetMetadata(bytes);
  edit(metadata);
  const footerPatches = [];
  for (const [groupIndex, group] of metadata.row_groups.entries()) {
    for (const [columnIndex, column] of group.columns.entries()) {
      const meta = column.meta_data;
      if (!meta) {continue;}
      if (column.file_path !== undefined || meta.key_value_metadata !== undefined) {
        footerPatches.push({
          groupIndex,
          columnIndex,
          ...(column.file_path === undefined ? {} : { filePath: column.file_path }),
          ...(meta.key_value_metadata === undefined ? {} : { keyValueMetadata: meta.key_value_metadata }),
        });
        delete column.file_path;
        delete meta.key_value_metadata;
      }
      const path = meta.path_in_schema.at(-1);
      const element = metadata.schema.find(({ name }) => name === path && name !== undefined);
      if (!element || element.type !== meta.type) {
        delete meta.statistics;
        continue;
      }
      const stats = meta.statistics;
      if (!stats) {continue;}
      for (const key of ['min', 'max', 'min_value', 'max_value']) {
        if (typeof stats[key] === 'string') {stats[key] = Buffer.from(stats[key], 'utf8');}
      }
    }
  }
  const dataEnd = bytes.length - metadata.metadata_length - 8;
  const writer = new parquetWriteByte.ByteWriter();
  const parquet = new parquetWriteFile.ParquetWriter({
    writer,
    schema: metadata.schema,
    codec: 'UNCOMPRESSED',
    ...(metadata.key_value_metadata ? { kvMetadata: metadata.key_value_metadata } : {}),
    createdBy: metadata.created_by ?? 'delta-lake',
    version: metadata.version,
  });
  writer.appendBytes(bytes.subarray(4, dataEnd));
  parquet.rowGroups.push(...metadata.row_groups);
  parquet.rowCount = metadata.num_rows;
  parquet.finish();
  const output = writer.getBytes();
  if (!footerPatches.length) {return output;}
  const outputMetadata = parquetMetadata(output);
  const footerStart = output.length - outputMetadata.metadata_length - 8;
  const parsed = parquetFooter.parseParquetFooter(output.subarray(footerStart, output.length - 8));
  const rowGroups = parsed.wire[parquetThriftFields.FileMetaDataField.rowGroups];
  for (const patch of footerPatches) {
    const group = rowGroups[patch.groupIndex];
    const columns = group[parquetThriftFields.RowGroupField.columns];
    const column = columns[patch.columnIndex];
    if (patch.filePath !== undefined) {
      column[parquetThriftFields.ColumnChunkField.filePath] = patch.filePath;
    }
    if (patch.keyValueMetadata !== undefined) {
      const meta = column[parquetThriftFields.ColumnChunkField.metaData];
      meta[parquetThriftFields.ColumnMetaDataField.keyValueMetadata] = patch.keyValueMetadata.map(({ key, value }) => ({
        [parquetThriftFields.KeyValueField.key]: key,
        [parquetThriftFields.KeyValueField.value]: value,
      }));
    }
  }
  const footer = Buffer.from(parquetThrift.compactStruct(parsed.wire));
  const trailer = Buffer.alloc(8);
  trailer.writeUInt32LE(footer.length, 0);
  trailer.writeUInt32LE(0x31524150, 4);
  return Buffer.concat([output.subarray(0, footerStart), footer, trailer]);
}
