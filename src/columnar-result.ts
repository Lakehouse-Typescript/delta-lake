import { DeltaError, requireDefined } from './errors.js';
import type { ColumnRange } from './parquet.js';
import { containsType, type DeltaField } from './schema.js';
import { unwrapPreservedVariantValue } from './variant.js';

export type ColumnarFormat = 'javascript' | 'arrow';
type NumericVector = Int32Array | BigInt64Array;
type Vector = unknown[] | NumericVector;
const defaultChunkSize = 4096;

class ColumnBuilder {
  private readonly values: unknown[] = [];
  private readonly chunks: NumericVector[] = [];
  private current: NumericVector | undefined;
  private length = 0;
  private readonly unwrapVariants: boolean;

  constructor(private readonly field: DeltaField | undefined, private readonly chunkSize: number, format: ColumnarFormat) {
    // Arrow needs the encoded Variant because several scalar types share one JavaScript representation.
    this.unwrapVariants = format === 'javascript' && field !== undefined && containsType(field.type, 'variant');
  }

  append(value: unknown): void {
    const type = this.field?.nullable === false ? this.field.type : undefined;
    if (type !== 'integer' && type !== 'long') {
      this.values.push(this.unwrapVariants ? unwrapPreservedVariantValue(value, true) : value);
      return;
    }
    if (!this.current || this.length % this.chunkSize === 0) {
      this.current = type === 'integer' ? new Int32Array(this.chunkSize) : new BigInt64Array(this.chunkSize);
      this.chunks.push(this.current);
    }
    const position = this.length++ % this.chunkSize;
    if (this.current instanceof Int32Array && typeof value === 'number' && Number.isInteger(value)
      && value >= -2_147_483_648 && value <= 2_147_483_647) {this.current[position] = value;}
    else if (this.current instanceof BigInt64Array && typeof value === 'bigint') {this.current[position] = value;}
    else {throw new DeltaError('CORRUPT_DATA', `Invalid Delta columnar value for ${this.field?.name}`);}
  }

  finish(): Vector {
    const type = this.field?.nullable === false ? this.field.type : undefined;
    if (type !== 'integer' && type !== 'long') {return this.values;}
    if (this.current && this.length === this.chunkSize) {return this.current;}
    const result = type === 'integer' ? new Int32Array(this.length) : new BigInt64Array(this.length);
    let offset = 0;
    for (const chunk of this.chunks) {
      const count = Math.min(this.chunkSize, this.length - offset);
      if (result instanceof Int32Array && chunk instanceof Int32Array) {result.set(chunk.subarray(0, count), offset);}
      else if (result instanceof BigInt64Array && chunk instanceof BigInt64Array) {result.set(chunk.subarray(0, count), offset);}
      offset += count;
    }
    return result;
  }
}

export class ColumnarResultBuilder {
  private readonly columns: Map<string, ColumnBuilder>;

  constructor(
    names: readonly string[], fields: readonly DeltaField[], chunkSize = defaultChunkSize,
    format: ColumnarFormat = 'javascript',
  ) {
    const byName = new Map(fields.map((field) => [field.name, field]));
    const size = Math.min(chunkSize, defaultChunkSize);
    this.columns = new Map(names.map((name) => [name, new ColumnBuilder(byName.get(name), size, format)]));
  }

  appendRange(range: ColumnRange, start = range.start, length = range.length): void {
    const end = start + length;
    const { indices } = range;
    for (const { name, get } of range.columns) {
      const column = requireDefined(this.columns.get(name));
      for (let index = start; index < end; index++) {column.append(get(indices?.[index] ?? index));}
    }
  }

  finish(): Record<string, ArrayLike<unknown>> {
    return Object.fromEntries([...this.columns].map(([name, column]) => [name, column.finish()]));
  }
}
