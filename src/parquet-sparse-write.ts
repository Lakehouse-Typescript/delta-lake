import { parquetWrite } from 'parquet-typescript/internal';
import type { SchemaElement } from './parquet-engine.js';
import type { ParquetWriteOptions } from './parquet-write-options.js';

function writeProperties(options: ParquetWriteOptions): Record<string, string> {
  const codec = options.codec ?? 'SNAPPY';
  return {
    'write.parquet.compression-codec': codec.toLowerCase(),
    'write.parquet.page-version': options.pageVersion === 1 ? 'v1' : 'v2',
    'write.parquet.page-index-enabled': 'false',
    ...(codec === 'ZSTD' ? { 'write.parquet.compression-level': '-3' } : {}),
  };
}

/** Write sparse checkpoint action columns through the shared Parquet writer. */
export function writeCheckpointParquet(
  schema: SchemaElement[], columns: readonly { name: string; data: unknown[] }[], options: ParquetWriteOptions = {},
): Uint8Array {
  return parquetWrite.encodeParquetColumns({
    schema,
    columns: [...columns],
    properties: writeProperties(options),
    createdBy: 'delta-lake-ts',
  }).bytes;
}
