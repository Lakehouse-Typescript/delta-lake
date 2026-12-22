import { DeltaError } from './errors.js';
import { UnsupportedDeltaFeatureError } from './protocol.js';
import { maxParquetPageValues } from './parquet-limits.js';

export const parquetCodecProperty = 'delta.parquet.compression.codec';
export const parquetPageVersionProperty = 'delta.parquet.format.version';
export const parquetRowGroupSizeProperty = 'delta.parquet.row-group-size-bytes';
export const parquetPageSizeProperty = 'delta.parquet.page-size-bytes';
export const parquetPageRowLimitProperty = 'delta.parquet.page-row-limit';

export type ParquetWriteCodec = 'UNCOMPRESSED' | 'SNAPPY' | 'GZIP' | 'ZSTD' | 'LZ4_RAW';

const codecNames = new Map<string, ParquetWriteCodec>([
  ['none', 'UNCOMPRESSED'], ['uncompressed', 'UNCOMPRESSED'], ['snappy', 'SNAPPY'],
  ['gzip', 'GZIP'], ['zstd', 'ZSTD'], ['lz4_raw', 'LZ4_RAW'],
]);

export interface ParquetWriteOptions {
  readonly maxStringBytes?: number;
  readonly codec?: ParquetWriteCodec;
  readonly pageVersion?: 1 | 2;
  readonly rowGroupSizeBytes?: number;
  readonly pageSizeBytes?: number;
  readonly pageRowLimit?: number;
  readonly variantShredding?: boolean;
}
export function parquetWriterProperties(options: ParquetWriteOptions): Record<string, string> {
  const codec = options.codec ?? 'SNAPPY';
  return {
    'write.parquet.compression-codec': codec.toLowerCase(),
    'write.parquet.page-version': options.pageVersion === 1 ? 'v1' : 'v2',
    'write.parquet.page-index-enabled': 'false',
    ...(codec === 'ZSTD' ? { 'write.parquet.compression-level': '-3' } : {}),
    ...(options.rowGroupSizeBytes === undefined ? {} : {
      'write.parquet.row-group-size-bytes': String(options.rowGroupSizeBytes),
    }),
    ...(options.pageSizeBytes === undefined ? {} : {
      'write.parquet.page-size-bytes': String(options.pageSizeBytes),
    }),
    ...(options.pageRowLimit === undefined ? {} : {
      'write.parquet.page-row-limit': String(Math.min(options.pageRowLimit, maxParquetPageValues)),
    }),
  };
}

function positiveIntegerProperty(
  configuration: Readonly<Record<string, string>>,
  property: string,
): number | undefined {
  const value = configuration[property];
  if (value === undefined) {return undefined;}
  const parsed = Number(value);
  if (!/^\d+$/u.test(value) || !Number.isSafeInteger(parsed) || parsed < 1) {
    throw new DeltaError('INVALID_ARGUMENT', `${property} must be a positive safe integer`);
  }
  return parsed;
}

export function parquetWriteCodec(value: string): ParquetWriteCodec {
  const codec = codecNames.get(value.toLowerCase());
  if (codec) {return codec;}
  throw new UnsupportedDeltaFeatureError(`Unsupported Parquet write codec: ${value}`);
}

export function parquetPageVersion(value: string): 1 | 2 {
  if (value === '1.0.0') {return 1;}
  if (/^2\.[0-9]+\.[0-9]+$/.test(value)) {return 2;}
  throw new DeltaError('UNSUPPORTED_FEATURE', `Invalid Parquet page format version: ${value}`);
}

export function parquetWriteOptions(configuration: Readonly<Record<string, string>>): ParquetWriteOptions {
  const codec = configuration[parquetCodecProperty];
  const version = configuration[parquetPageVersionProperty];
  const variantShredding = configuration['delta.enableVariantShredding']?.toLowerCase();
  const rowGroupSizeBytes = positiveIntegerProperty(configuration, parquetRowGroupSizeProperty);
  const pageSizeBytes = positiveIntegerProperty(configuration, parquetPageSizeProperty);
  const pageRowLimit = positiveIntegerProperty(configuration, parquetPageRowLimitProperty);
  if (variantShredding !== undefined && variantShredding !== 'true' && variantShredding !== 'false') {
    throw new DeltaError('INVALID_ARGUMENT', 'delta.enableVariantShredding must be true or false');
  }
  return {
    codec: codec === undefined ? 'ZSTD' : parquetWriteCodec(codec),
    pageVersion: version === undefined ? 1 : parquetPageVersion(version),
    ...(rowGroupSizeBytes === undefined ? {} : { rowGroupSizeBytes }),
    ...(pageSizeBytes === undefined ? {} : { pageSizeBytes }),
    ...(pageRowLimit === undefined ? {} : { pageRowLimit }),
    ...(variantShredding === undefined ? {} : { variantShredding: variantShredding === 'true' }),
  };
}
