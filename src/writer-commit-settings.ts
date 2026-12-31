import { DeltaError, requireDefined } from './errors.js';
import { resolveStatisticsColumns } from './clustering.js';
import type { ClusteringColumn } from './clustering.js';
import { checkWriter, columnMapping, physicalName } from './protocol.js';
import type { ColumnMappingMode } from './protocol.js';
import { parseBooleanProperty, parseDataSkippingStatsColumns } from './properties.js';
import { parquetWriteOptions } from './parquet-write-options.js';
import type { ParquetWriteOptions } from './parquet-write-options.js';
import type { DeltaField } from './schema.js';
import type { Plan } from './writer-commit-utils.js';
import { checkFieldNames } from './writer-schema.js';
import { stringByteLimit } from './write-strings.js';
import { parquetFileRowLimit } from './parquet-limits.js';

export interface CommitSettings {
  readonly dataChange: boolean;
  readonly expressions: ReturnType<typeof checkWriter>;
  readonly mapping: ColumnMappingMode;
  readonly clusteringColumns: readonly ClusteringColumn[];
  readonly statisticsColumnList: readonly ClusteringColumn[];
  readonly maxRows: number;
  readonly partitions: readonly DeltaField[];
  readonly dataFields: readonly DeltaField[];
  readonly rowTrackingSupported: boolean;
  readonly rowTrackingSuspended: boolean;
  readonly rowTrackingEnabled: boolean;
  readonly parquet: ParquetWriteOptions;
  readonly indexedNames: readonly string[];
  readonly rowTrackingColumns: readonly DeltaField[];
}

interface RowTrackingSettings {
  readonly supported: boolean;
  readonly suspended: boolean;
  readonly enabled: boolean;
}

// The Parquet writer already returns exact integer bounds and null counts.
export function columnarStatistics({ clusteringColumns, statisticsColumnList }: CommitSettings) {
  if (!clusteringColumns.length && statisticsColumnList.every(({ field, path }) =>
    path.length === 1 && (field.type === 'integer' || field.type === 'long'))) {return [];}
  return statisticsColumnList;
}

interface StatisticsSettings {
  readonly statisticsColumnList: ClusteringColumn[];
  readonly indexedNames: string[];
}

function statisticsSettings(
  plan: Plan,
  dataFields: readonly DeltaField[],
  mapping: ColumnMappingMode,
  clusteringColumns: readonly ClusteringColumn[],
): StatisticsSettings {
  const statisticsColumns = new Map<string, ClusteringColumn>();
  for (const column of clusteringColumns) {statisticsColumns.set(column.physicalPath.join('\0'), column);}
  const configuration = plan.metadata.configuration;
  const statisticsLimit = Number(configuration['delta.dataSkippingNumIndexedCols'] ?? '32');
  if (!Number.isSafeInteger(statisticsLimit) || statisticsLimit < -1) {
    throw new DeltaError('INVALID_ARGUMENT', 'delta.dataSkippingNumIndexedCols must be an integer greater than or equal to -1');
  }
  const configuredStatisticsColumns = configuration['delta.dataSkippingStatsColumns'];
  const statisticsPaths = configuredStatisticsColumns === undefined
    ? dataFields.slice(0, statisticsLimit === -1 ? undefined : statisticsLimit).map(({ name }) => [name])
    : parseDataSkippingStatsColumns(configuredStatisticsColumns);
  const indexedFields = configuredStatisticsColumns === undefined
    ? dataFields.slice(0, statisticsLimit === -1 ? undefined : statisticsLimit)
    : statisticsPaths.flatMap((path) => {
      if (path.length !== 1) {return [];}
      const field = dataFields.find(({ name }) => name.toLowerCase() === requireDefined(path[0]).toLowerCase());
      return field ? [field] : [];
    });
  const indexedNames = indexedFields.map((field) => physicalName(field, mapping));
  for (const column of resolveStatisticsColumns(dataFields, statisticsPaths, mapping)) {
    statisticsColumns.set(column.physicalPath.join('\0'), column);
  }
  return { statisticsColumnList: [...statisticsColumns.values()], indexedNames };
}

function materializedRowTrackingColumns(plan: Plan, mapping: ColumnMappingMode, enabled: boolean): DeltaField[] {
  if (!enabled) {return [];}
  const configuration = plan.metadata.configuration;
  const idName = configuration['delta.rowTracking.materializedRowIdColumnName'];
  const versionName = configuration['delta.rowTracking.materializedRowCommitVersionColumnName'];
  if (!idName || !versionName || idName.toLowerCase() === versionName.toLowerCase()) {
    throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta materialized row-tracking column names');
  }
  const tableColumnNames = new Set(plan.schema.fields.flatMap((field) => [
    field.name.toLowerCase(), physicalName(field, mapping).toLowerCase(),
  ]));
  if (tableColumnNames.has(idName.toLowerCase()) || tableColumnNames.has(versionName.toLowerCase())) {
    throw new DeltaError('INVALID_OPERATION', 'Delta materialized row-tracking columns must be distinct from table columns');
  }
  return [idName, versionName].map((name): DeltaField => ({
    name, type: 'long', nullable: true,
    metadata: mapping === 'none' ? {} : { 'delta.columnMapping.physicalName': name },
  }));
}

function validateClustering(plan: Plan): void {
  if (!plan.protocol.writerFeatures?.includes('clustering')) {return;}
  if (plan.clusteringColumns === undefined) {throw new DeltaError('INVALID_METADATA', 'Delta clustered writes require clustering metadata');}
  if (plan.metadata.partitionColumns.length) {throw new DeltaError('INVALID_OPERATION', 'Delta clustering cannot be combined with partition columns');}
}

function rowTrackingSettings(plan: Plan): RowTrackingSettings {
  const configuration = plan.metadata.configuration;
  const supported = plan.protocol.writerFeatures?.includes('rowTracking') === true;
  const enabledProperty = parseBooleanProperty(configuration['delta.enableRowTracking'], 'delta.enableRowTracking') ?? false;
  const suspended = parseBooleanProperty(configuration['delta.rowTrackingSuspended'], 'delta.rowTrackingSuspended') ?? false;
  if ((enabledProperty || suspended) && !supported) {
    throw new DeltaError('UNSUPPORTED_FEATURE', 'Delta row tracking requires the rowTracking writer feature');
  }
  if (enabledProperty && suspended) {
    throw new DeltaError('INVALID_METADATA', 'Delta row tracking cannot be enabled while row tracking is suspended');
  }
  return { supported, suspended, enabled: supported && enabledProperty };
}

function shouldMaterializePartitionFields(plan: Plan, fields: readonly DeltaField[]): boolean {
  return !fields.some((field) => field.type !== 'void')
    || parseBooleanProperty(
      plan.metadata.configuration['delta.writePartitionColumnsToParquet'], 'delta.writePartitionColumnsToParquet',
    ) === true
    || plan.protocol.writerFeatures?.includes('materializePartitionColumns') === true;
}

export function prepareCommitSettings(plan: Plan): CommitSettings {
  const dataChange = plan.dataChange ?? true;
  const checkedExpressions = checkWriter(plan.protocol, plan.metadata, plan.schema, dataChange && (plan.remove?.length ?? 0) > 0, plan.timeZone);
  const expressions = plan.writeExpressions ?? checkedExpressions;
  const mapping = columnMapping(plan.protocol, plan.metadata);
  const clusteringColumns = plan.clusteringColumns ?? [];
  validateClustering(plan);
  checkFieldNames(plan.schema, mapping !== 'none');

  const requestedRows = plan.maxRowsPerFile ?? 100_000;
  if (!Number.isSafeInteger(requestedRows) || requestedRows < 1) {throw new DeltaError('INVALID_ARGUMENT', 'maxRowsPerFile must be a positive safe integer');}
  const maxRows = Math.min(requestedRows, parquetFileRowLimit(plan.schema.fields));
  const partitions = plan.schema.fields.filter((field) => plan.metadata.partitionColumns.includes(field.name));
  let dataFields = plan.schema.fields.filter((field) => !plan.metadata.partitionColumns.includes(field.name));
  const configuration = plan.metadata.configuration;
  const rowTracking = rowTrackingSettings(plan);
  const parquet = { ...parquetWriteOptions(configuration), maxStringBytes: stringByteLimit(plan.maxStringBytes) };
  const { statisticsColumnList, indexedNames } = statisticsSettings(plan, dataFields, mapping, clusteringColumns);
  if (shouldMaterializePartitionFields(plan, dataFields)) {
    dataFields = [...plan.schema.fields];
  }
  const rowTrackingColumns = materializedRowTrackingColumns(plan, mapping, rowTracking.enabled);
  return {
    dataChange, expressions, mapping, clusteringColumns, statisticsColumnList, maxRows, partitions, dataFields,
    rowTrackingSupported: rowTracking.supported, rowTrackingSuspended: rowTracking.suspended,
    rowTrackingEnabled: rowTracking.enabled, parquet, indexedNames, rowTrackingColumns,
  };
}
