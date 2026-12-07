import { parquetWrite } from 'parquet-typescript/internal';
import type { SchemaElement } from './parquet-engine.js';
import { parquetWriterProperties, type ParquetWriteOptions } from './parquet-write-options.js';

/** Write sparse checkpoint action columns through the shared Parquet writer. */
export function writeCheckpointParquet(
  schema: SchemaElement[], columns: readonly { name: string; data: unknown[] }[], options: ParquetWriteOptions = {},
): Uint8Array {
  return parquetWrite.encodeParquetColumns({
    schema,
    columns: [...columns],
    properties: parquetWriterProperties(options),
    createdBy: 'delta-lake',
  }).bytes;
}
