import { requireDefined } from './errors.js';
import { writeDataRows } from './parquet.js';
import { setRowValue, type DeltaField, type Row } from './schema.js';
import { changeField } from './writer-schema.js';
import { getRowTrackingValues } from './writer-row-tracking.js';
import { byPartition, clusteringStatisticsForRows } from './writer-commit-utils.js';
import type { CommitSettings } from './writer-commit-settings.js';
import type { PreparedFile } from './writer-files.js';
import { defaultMaxStringBytes, writeStringValidator } from './write-strings.js';

function trackingColumns(rows: readonly Row[], settings: CommitSettings): DeltaField[] {
  let hasRowId = false;
  let hasRowCommitVersion = false;
  for (const row of rows) {
    const values = getRowTrackingValues(row);
    hasRowId ||= values?.rowId !== undefined;
    hasRowCommitVersion ||= values?.rowCommitVersion !== undefined;
    if (hasRowId && hasRowCommitVersion) {break;}
  }
  const columns = settings.rowTrackingColumns;
  return [
    ...(hasRowId ? [requireDefined(columns[0])] : []),
    ...(hasRowCommitVersion ? [requireDefined(columns[1])] : []),
  ];
}

function addTracking(rows: readonly Row[], columns: readonly DeltaField[], settings: CommitSettings): Row[] {
  return rows.map((row) => {
    const values = getRowTrackingValues(row);
    const output = { ...row };
    const rowIdColumn = requireDefined(settings.rowTrackingColumns[0]);
    const commitVersionColumn = requireDefined(settings.rowTrackingColumns[1]);
    if (columns.includes(rowIdColumn)) {setRowValue(output, rowIdColumn.name, values?.rowId ?? null);}
    if (columns.includes(commitVersionColumn)) {setRowValue(output, commitVersionColumn.name, values?.rowCommitVersion ?? null);}
    return output;
  });
}

export function* rowFiles(settings: CommitSettings, rows: readonly Row[], change: boolean): Generator<PreparedFile, void, unknown> {
  const validate = writeStringValidator([...settings.dataFields, ...settings.partitions], settings.parquet.maxStringBytes ?? defaultMaxStringBytes);
  for (const row of rows) {validate(row);}
  for (const group of byPartition(rows, settings.partitions, settings.mapping)) {
    for (let start = 0; start < group.rows.length; start += settings.maxRows) {
      const batch = group.rows.slice(start, start + settings.maxRows);
      const tracking = change ? [] : trackingColumns(batch, settings);
      const fields = change ? [changeField, ...settings.dataFields] : [...settings.dataFields, ...tracking];
      const unmapped = new Set(change ? [changeField] : tracking);
      const output = tracking.length ? addTracking(batch, tracking, settings) : batch;
      yield {
        values: group.values, rowCount: batch.length,
        ...(!change && settings.statisticsColumnList.length
          ? { clusteringStatistics: clusteringStatisticsForRows(batch, settings.statisticsColumnList) } : {}),
        encode: () => writeDataRows(output, fields, settings.mapping, unmapped, settings.parquet),
      };
    }
  }
}
