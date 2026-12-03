import { DeltaError } from './errors.js';
import { constants, gzipSync, zstdCompressSync } from 'node:zlib';
import { compressLz4Raw } from './lz4-compress.js';
import { UnsupportedDeltaFeatureError } from './protocol.js';
import { compressSnappy } from './snappy-compress.js';

export const parquetCodecProperty = 'delta.parquet.compression.codec';
export const parquetPageVersionProperty = 'delta.parquet.format.version';

export type ParquetWriteCodec = 'UNCOMPRESSED' | 'SNAPPY' | 'GZIP' | 'ZSTD' | 'LZ4_RAW';

const codecNames = new Map<string, ParquetWriteCodec>([
  ['none', 'UNCOMPRESSED'], ['uncompressed', 'UNCOMPRESSED'], ['snappy', 'SNAPPY'],
  ['gzip', 'GZIP'], ['zstd', 'ZSTD'], ['lz4_raw', 'LZ4_RAW'],
]);

export interface ParquetWriteOptions {
  readonly codec?: ParquetWriteCodec;
  readonly pageVersion?: 1 | 2;
  readonly variantShredding?: boolean;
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
  if (variantShredding !== undefined && variantShredding !== 'true' && variantShredding !== 'false') {
    throw new DeltaError('INVALID_ARGUMENT', 'delta.enableVariantShredding must be true or false');
  }
  return {
    codec: codec === undefined ? 'ZSTD' : parquetWriteCodec(codec),
    pageVersion: version === undefined ? 1 : parquetPageVersion(version),
    ...(variantShredding === undefined ? {} : { variantShredding: variantShredding === 'true' }),
  };
}

export const parquetWriteCompressors = {
  SNAPPY: compressSnappy,
  GZIP: gzipSync,
  LZ4_RAW: compressLz4Raw,
  ZSTD: (bytes: Uint8Array) => zstdCompressSync(bytes, { params: { [constants.ZSTD_c_compressionLevel]: -3 } }),
};

export function compressParquet(codec: ParquetWriteCodec, bytes: Uint8Array): Uint8Array {
  return codec === 'UNCOMPRESSED' ? bytes : parquetWriteCompressors[codec](bytes);
}
