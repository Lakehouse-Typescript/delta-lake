import type { RowGroup, SchemaTree } from './parquet-engine.js';
import type { DeltaField } from './schema.js';
import type { ColumnStatistics } from './statistics.js';
import { compareUtf8 } from './byte-order.js';

export function hasValidNullCount<Statistics extends { readonly null_count?: bigint | undefined }>(
  statistics: Statistics | undefined,
  rowCount: bigint,
): statistics is Statistics & { readonly null_count: bigint } {
  if (!statistics) {return false;}
  const count = statistics.null_count;
  return count !== undefined && count >= 0n && count <= rowCount;
}

function matchesStatisticsType(node: SchemaTree, type: DeltaField['type']): boolean {
  const { element } = node;
  const logical = element.logical_type;
  const converted = element.converted_type;
  const signed = !logical || logical.type === 'INTEGER' && logical.isSigned;
  switch (type) {
    case 'byte': case 'short': case 'integer':
      return element.type === 'INT32' && signed && (!converted || ['INT_8', 'INT_16', 'INT_32'].includes(converted));
    case 'long': return element.type === 'INT64' && signed && (!converted || converted === 'INT_64');
    case 'date': return element.type === 'INT32' && (logical?.type === 'DATE' || converted === 'DATE');
    case 'string': return element.type === 'BYTE_ARRAY' && (logical?.type === 'STRING' || converted === 'UTF8');
    case 'boolean': return element.type === 'BOOLEAN' && !logical && !converted;
    default: return false;
  }
}

function statisticsBound(type: DeltaField['type'], value: unknown): string | number | bigint | boolean | undefined {
  if (type === 'string' && value instanceof Uint8Array) {
    try {return new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(value);} catch {return;}
  }
  if (type === 'string' && typeof value === 'string' || type === 'boolean' && typeof value === 'boolean'
    || type === 'long' && typeof value === 'bigint') {return value;}
  if ((type === 'byte' || type === 'short' || type === 'integer' || type === 'date')
    && typeof value === 'number' && Number.isSafeInteger(value) && value >= -2_147_483_648 && value <= 2_147_483_647) {return value;}
}

function invalidBounds(minimum: string | number | bigint | boolean, maximum: string | number | bigint | boolean): boolean {
  if (typeof minimum !== typeof maximum) {return true;}
  if (typeof minimum === 'string' && typeof maximum === 'string') {return compareUtf8(minimum, maximum) > 0;}
  return typeof minimum !== 'string' && typeof maximum !== 'string' && minimum > maximum;
}

// Only use bounds whose physical ordering and conversion match Delta's.
export function parquetGroupStatistics(
  field: DeltaField, node: SchemaTree | undefined, group: RowGroup, ordered: boolean,
): ColumnStatistics | undefined {
  if (!node || node.children.length || node.element.repetition_type === 'REPEATED' || !matchesStatisticsType(node, field.type)) {return;}
  const { element } = node;
  const column = group.columns.find(({ meta_data: meta }) => meta?.path_in_schema.length === 1
    && meta.path_in_schema[0] === element.name)?.meta_data;
  const stats = column?.statistics;
  if (!column || column.type !== element.type || column.num_values !== group.num_rows || !stats) {return;}
  const nulls = hasValidNullCount(stats, group.num_rows) ? stats.null_count : undefined;
  // Parquet min_value and max_value bound the group even when they are not
  // exact values from the data (for example, shortened UTF-8 strings).
  let minimum = ordered ? statisticsBound(field.type, stats.min_value) : undefined;
  let maximum = ordered ? statisticsBound(field.type, stats.max_value) : undefined;
  if (minimum !== undefined && maximum !== undefined && invalidBounds(minimum, maximum)) {
    minimum = maximum = undefined;
  }
  return {
    ...(minimum === undefined ? {} : { minimum }), ...(maximum === undefined ? {} : { maximum }),
    mayHaveNull: nulls !== 0n, mayHaveValue: nulls === undefined || nulls !== group.num_rows,
  };
}
