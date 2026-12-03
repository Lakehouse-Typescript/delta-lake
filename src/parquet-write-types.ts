export type WriteColumn = readonly unknown[] | Int32Array | BigInt64Array;

type Statistic = string | number | bigint | boolean;

export interface ParquetColumnBounds {
  nullCount: number;
  minimum?: Statistic;
  maximum?: Statistic;
}

export interface EncodedParquet {
  readonly bytes: Uint8Array;
  readonly bounds?: ReadonlyMap<string, ParquetColumnBounds>;
}
