export { DeltaTable } from './table.js';
export type {
  AppendOptions, AppendRetry, ChangeRow, ChangeType, ConflictRetryOptions, CreateOptions, DeleteOptions, ExpressionMergeOptions, FilterOptions, HistoryOptions,
  KeyMergeOptions, MergeAssignments, MergeBySourceClause, MergeInsertClause, MergeMatchedClause, MergeOptions, OpenOptions, OptimizeOptions, OverwriteOptions,
  ReadOptions, ReplaceSchemaOptions, RowPredicate, RowTrackingMetadata, RowWithTracking, SnapshotOptions, SnapshotSchemaOptions, StreamingAppendOptions, StreamingOverwriteOptions,
  StorageCreateOptions, StorageOpenOptions, TableLocation, UpdateOptions, WriteOptions,
} from './table.js';
export type { ReadColumnName } from './read-options.js';
export type { ColumnarReadResult, ColumnarScanOptions } from './table-read.js';
export type { ArrowBatch } from './arrow-exchange.js';
export type { CheckpointOptions } from './checkpoint-write.js';
export type { VacuumOptions } from './maintenance.js';
export type { PropertyChanges } from './properties.js';
export type { Predicate, RowFilter } from './predicate.js';
export { FileStorage } from './fs-storage.js';
export type { FileStorageOptions } from './fs-storage.js';
export { HttpStorage } from './http-storage.js';
export type { HttpHeaders, HttpStorageLister, HttpStorageOptions } from './http-storage.js';
export { R2BindingStorage } from './r2-binding-storage.js';
export type { R2BindingObject, R2BindingObjectMetadata, R2BindingStorageOptions, R2BucketBinding } from './r2-binding-storage.js';
export { UnityCatalogClient } from './unity-catalog.js';
export { openCatalogTable } from './catalog.js';
export type { CatalogOpenOptions } from './catalog.js';
export type { CatalogCommit, CatalogCommitProposal, CatalogMaintenance, CatalogTable, DeltaCatalog } from './catalog-types.js';
export type {
  UnityCatalogClientOptions, UnityCatalogCredentials, UnityCatalogOpenOptions, UnityCatalogOperation,
  UnityCatalogStorageFactory, UnityCatalogTable,
} from './unity-catalog.js';
export type { ByteRange, DeltaStorage, StorageEntry, StorageFile } from './storage.js';
export { VARIANT_NULL } from './schema.js';
export type { DeltaArray, DeltaField, DeltaMap, DeltaSchema, DeltaType, Row } from './schema.js';
export { variantScalarValue } from './variant.js';
export type { VariantScalar, VariantScalarInput } from './variant.js';
export { inferSchema, s } from './schema-builder.js';
export type { DeltaRow, DeltaWriteRow, SchemaNode, StructBuilder, TypedDeltaSchema, VariantInput, VariantValue } from './schema-builder.js';
export type { ColumnPath } from './schema-evolution.js';
export type { ProgressCallback, ProgressOperation, ProgressUpdate } from './progress.js';
export type { OperationMetrics } from './operation-metrics.js';
export type { ColumnarBatch } from './writer.js';
export { DEFAULT } from './expressions.js';
export type { AddFile, ColumnMappingMode, CommitInfo, DomainMetadata, Metadata, Protocol } from './protocol.js';
export { UnsupportedDeltaFeatureError } from './protocol.js';
export { DeltaCommitConflictError, DeltaCommitOutcomeUnknownError, DeltaVersionError } from './log.js';
export {
  DeltaError,
  getDeltaErrorCode,
  withDeltaErrorCode,
  isUnsupportedDeltaFeatureError,
  isDeltaCommitConflictError,
  isDeltaCommitOutcomeUnknownError,
  isDeltaVersionError,
} from './errors.js';
export type { DeltaErrorCode } from './errors.js';

import { DeltaTable } from './table.js';
export const openTable = DeltaTable.open;
export const createTable = DeltaTable.create;
export type { BatchSource, BufferOptions, StreamingBatch } from './streaming-batches.js';
export { deltaParquetReadLimits, type DeltaReadLimitName } from './parquet-limits.js';
export { DeltaReadLimitError, isDeltaReadLimitError, isDeltaError } from './error-catalog.js';
