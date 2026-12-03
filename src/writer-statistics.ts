import { mergeClusteringStatistics } from './clustering.js';
import type { ClusteringColumn } from './clustering.js';
import { boundStringStatistics } from './string-statistics.js';
import { setRowValue } from './schema.js';
import type { PreparedFile } from './writer-files.js';

export function fileStatistics(
  rowCount: number,
  bounds: Awaited<ReturnType<PreparedFile['encode']>>['bounds'],
  clusteringStatistics: PreparedFile['clusteringStatistics'],
  indexedNames: readonly string[],
  statisticsColumns: readonly ClusteringColumn[],
): Record<string, unknown> {
  let statsValue: Record<string, unknown> = { numRecords: rowCount };
  if (bounds && indexedNames.length) {
    const nullCount: Record<string, unknown> = {};
    const minValues: Record<string, unknown> = {};
    const maxValues: Record<string, unknown> = {};
    for (const name of indexedNames) {
      const column = bounds.get(name);
      if (!column) {continue;}
      setRowValue(nullCount, name, column.nullCount);
      if (column.minimum !== undefined) {setRowValue(minValues, name, column.minimum);}
      if (column.maximum !== undefined) {setRowValue(maxValues, name, column.maximum);}
    }
    statsValue = { numRecords: rowCount, nullCount, minValues, maxValues };
  }
  if (clusteringStatistics && statisticsColumns.length) {
    statsValue = mergeClusteringStatistics(statsValue, rowCount, statisticsColumns, clusteringStatistics);
  }
  boundStringStatistics(statsValue, statisticsColumns);
  return statsValue;
}
