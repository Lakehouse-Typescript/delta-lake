import { DeltaError } from './errors.js';
import type { DeltaField } from './schema.js';
import { unwrapPreservedVariantValue } from './variant.js';

type NumericVector = Int32Array | BigInt64Array;
type Vector = unknown[] | NumericVector;
const defaultChunkSize = 4096;

class ColumnBuilder {
  private readonly values: unknown[] = [];
  private readonly chunks: NumericVector[] = [];
  private current: NumericVector | undefined;
  private length = 0;

  constructor(private readonly field: DeltaField | undefined, private readonly chunkSize: number) {}

  append(value: unknown): void {
    const type = this.field?.nullable === false ? this.field.type : undefined;
    if (type !== 'integer' && type !== 'long') {
      this.values.push(unwrapPreservedVariantValue(value, true));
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

  constructor(names: readonly string[], fields: readonly DeltaField[], chunkSize = defaultChunkSize) {
    const byName = new Map(fields.map((field) => [field.name, field]));
    this.columns = new Map(names.map((name) => [name, new ColumnBuilder(byName.get(name), Math.min(chunkSize, defaultChunkSize))]));
  }

  append(name: string, value: unknown): void {this.columns.get(name)?.append(value);}

  finish(): Record<string, ArrayLike<unknown>> {
    return Object.fromEntries([...this.columns].map(([name, column]) => [name, column.finish()]));
  }
}
