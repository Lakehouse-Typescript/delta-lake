import { variantScalar as parquetVariantScalar } from 'parquet-typescript/internal';

export type VariantScalar = ReturnType<typeof parquetVariantScalar.variantScalar>;
export type VariantScalarInput = Parameters<typeof parquetVariantScalar.variantScalar>[0];

export function variantScalarValue(value: VariantScalarInput): VariantScalar {
  return parquetVariantScalar.variantScalar(value);
}

export function isVariantScalarValue(value: unknown): value is VariantScalar {
  return parquetVariantScalar.isVariantScalar(value);
}
