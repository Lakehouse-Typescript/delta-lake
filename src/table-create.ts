import { randomUUID } from 'node:crypto';
import { DeltaError } from './errors.js';
import { checkpointIfDue } from './checkpoint-write.js';
import { clusteringDomainMetadata, resolveClusteringColumns } from './clustering.js';
import type { ClusteringColumn } from './clustering.js';
import { hasIdentityMetadata } from './expressions.js';
import { FileStorage } from './fs-storage.js';
import { captureSnapshotIdentity, listLog, snapshotAfterCommit } from './log.js';
import type { SnapshotState } from './log.js';
import { materializePartitionColumnsFeatureProperty } from './properties.js';
import { schemaJson, protocolWithFeatures, readSchema } from './protocol.js';
import type { Metadata, Protocol } from './protocol.js';
import { containsType, isRecord, validateSchema } from './schema.js';
import { captureRows, captureWriteOptions, captureWriteValue } from './write-input.js';
import type { DeltaSchema, Row } from './schema.js';
import type { DeltaStorage } from './storage.js';
import { throwIfAborted } from './progress.js';
import { validateBatchSource } from './streaming-batches.js';
import { checkChangeColumns, assignMapping, captureColumnarInput, commitPlan } from './writer.js';
import type { CreateOptions, TableLocation } from './table.js';
import {
  constraintKey, durabilityProperty, materializedRowCommitVersionProperty, materializedRowIdProperty,
  rowTrackingFields, storageFor, transactionId, usesInvariants,
} from './table-support.js';

interface CreateConfiguration {
  readonly schema: DeltaSchema;
  readonly mapping: NonNullable<CreateOptions['columnMapping']>;
  readonly values: Record<string, string>;
  readonly clusteringColumns?: ClusteringColumn[];
}

function addConstraintConfiguration(options: CreateOptions<object>, values: Record<string, string>): void {
  if (options.constraints === undefined) {return;}
  if (!isRecord(options.constraints)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected named Delta CHECK constraints');}
  for (const [name, expression] of Object.entries(options.constraints)) {
    const key = constraintKey(name);
    if (Object.hasOwn(values, key)) {throw new DeltaError('INVALID_OPERATION', `Duplicate Delta constraint: ${name}`);}
    values[key] = expression;
  }
}

function configureCreate(
  storage: DeltaStorage, initialSchema: DeltaSchema, options: CreateOptions<object>,
): CreateConfiguration {
  const mapping = options.columnMapping ?? 'none';
  if (!['none', 'name', 'id'].includes(mapping)) {throw new DeltaError('INVALID_ARGUMENT', 'Unknown Delta column mapping mode');}
  if (options.clusterBy !== undefined && options.partitionBy?.length) {
    throw new DeltaError('INVALID_OPERATION', 'Delta clustering cannot be combined with partition columns');
  }
  const values: Record<string, string> = {};
  addConstraintConfiguration(options, values);
  if (storage instanceof FileStorage && !storage.syncWrites) {values[durabilityProperty] = 'buffered';}
  if (options.appendOnly) {values['delta.appendOnly'] = 'true';}
  if (options.rowTracking) {
    values['delta.enableRowTracking'] = 'true';
    values[materializedRowIdProperty] = `_row-id-col-${randomUUID()}`;
    values[materializedRowCommitVersionProperty] = `_row-commit-version-col-${randomUUID()}`;
  }
  if (options.variantShredding) {values['delta.enableVariantShredding'] = 'true';}
  if (options.materializePartitionColumns) {values[materializePartitionColumnsFeatureProperty] = 'supported';}
  if (options.changeDataFeed) {
    checkChangeColumns(initialSchema);
    values['delta.enableChangeDataFeed'] = 'true';
  }
  let schema = initialSchema;
  if (mapping !== 'none') {
    const assigned = assignMapping(schema, 0);
    schema = assigned.schema;
    values['delta.columnMapping.mode'] = mapping;
    values['delta.columnMapping.maxColumnId'] = String(assigned.maxId);
  }
  const clusteringColumns = options.clusterBy === undefined
    ? undefined : resolveClusteringColumns(schema, options.clusterBy, mapping);
  return { schema, mapping, values, ...(clusteringColumns === undefined ? {} : { clusteringColumns }) };
}

function createProtocol(
  schema: DeltaSchema, mapping: CreateConfiguration['mapping'], options: CreateOptions<object>,
  configuration: Record<string, string>,
): { protocol: Protocol; inCommitTimestamp?: number } {
  const readFeatures: string[] = [];
  if (mapping !== 'none') {readFeatures.push('columnMapping');}
  if (containsType(schema, 'timestamp_ntz')) {readFeatures.push('timestampNtz');}
  if (containsType(schema, 'variant')) {readFeatures.push('variantType');}
  if (options.variantShredding) {
    if (!readFeatures.includes('variantType')) {readFeatures.push('variantType');}
    readFeatures.push('variantShredding');
  }
  if (options.checkpointPolicy === 'v2') {
    readFeatures.push('v2Checkpoint');
    configuration['delta.checkpointPolicy'] = 'v2';
  }
  if (options.deletionVectors) {
    readFeatures.push('deletionVectors');
    configuration['delta.enableDeletionVectors'] = 'true';
  }
  const generated = schema.fields.some((field) => field.metadata['delta.generationExpression'] !== undefined);
  const defaults = schema.fields.some((field) => field.metadata.CURRENT_DEFAULT !== undefined);
  const identities = hasIdentityMetadata(schema);
  const constraints = Object.keys(configuration).some((key) => key.startsWith('delta.constraints.'));
  const featureProtocol = readFeatures.length > 0 || defaults || identities || options.rowTracking === true
    || options.materializePartitionColumns === true || options.clusterBy !== undefined;
  const protocol = featureProtocol
    ? createFeatureProtocol(schema, options, readFeatures, generated, defaults, identities, constraints)
    : createLegacyProtocol(options, generated, constraints);
  const inCommitTimestamp = options.inCommitTimestamps ? Date.now() : undefined;
  return {
    protocol: inCommitTimestamp === undefined ? protocol : protocolWithFeatures(protocol, [], ['inCommitTimestamp']),
    ...(inCommitTimestamp === undefined ? {} : { inCommitTimestamp }),
  };
}

function createFeatureProtocol(
  schema: DeltaSchema, options: CreateOptions<object>, readFeatures: readonly string[], generated: boolean,
  defaults: boolean, identities: boolean, constraints: boolean,
): Protocol {
  const writerFeatures = [
    ...readFeatures,
    ...(usesInvariants(schema) ? ['invariants'] : []),
    ...(options.appendOnly ? ['appendOnly'] : []),
    ...(options.changeDataFeed ? ['changeDataFeed'] : []),
    ...(generated ? ['generatedColumns'] : []),
    ...(identities ? ['identityColumns'] : []),
    ...(defaults ? ['allowColumnDefaults'] : []),
    ...(constraints ? ['checkConstraints'] : []),
    ...(options.rowTracking ? ['rowTracking', 'domainMetadata'] : []),
    ...(options.clusterBy !== undefined ? ['clustering', 'domainMetadata'] : []),
    ...(options.materializePartitionColumns ? ['materializePartitionColumns'] : []),
  ].filter((feature, index, features) => features.indexOf(feature) === index);
  return {
    minReaderVersion: readFeatures.length ? 3 : 1,
    minWriterVersion: 7,
    ...(readFeatures.length ? { readerFeatures: [...readFeatures] } : {}),
    writerFeatures,
  };
}

function createLegacyProtocol(options: CreateOptions<object>, generated: boolean, constraints: boolean): Protocol {
  let minWriterVersion = 2;
  if (options.changeDataFeed || generated) {minWriterVersion = 4;}
  else if (constraints) {minWriterVersion = 3;}
  return { minReaderVersion: 1, minWriterVersion };
}

function createMetadata(
  schema: DeltaSchema, options: CreateOptions<object>, configuration: Record<string, string>,
): Metadata {
  if (options.inCommitTimestamps) {
    configuration['delta.enableInCommitTimestamps'] = 'true';
  }
  return {
    id: randomUUID(),
    ...(options.name === undefined ? {} : { name: options.name }),
    ...(options.description === undefined ? {} : { description: options.description }),
    format: { provider: 'parquet', options: {} },
    schemaString: schemaJson(schema),
    partitionColumns: [...(options.partitionBy ?? [])],
    configuration,
    createdTime: Date.now(),
  };
}

export async function createTable<RowType extends object = Row>(
  location: TableLocation, initialSchema: DeltaSchema, options: CreateOptions<RowType>,
): Promise<{ storage: DeltaStorage; state: SnapshotState }> {
  throwIfAborted(options.signal);
  validateSchema(initialSchema);
  options = captureWriteOptions(options);
  const { rows: input, columnar: vectors, batches } = options;
  if ([input, vectors, batches].filter(value => value !== undefined).length > 1) {
    throw new DeltaError('INVALID_ARGUMENT', 'Specify either rows or column vectors, or use batches alone');
  }
  if (input !== undefined && !Array.isArray(input)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected an array of Delta rows');}
  if (batches !== undefined) {validateBatchSource(batches);}
  const transaction = transactionId(options.transaction);
  const rows = input === undefined ? [] : captureRows(input);
  const columnar = vectors === undefined ? undefined : captureColumnarInput(vectors);
  initialSchema = captureWriteValue(initialSchema);
  const storage = storageFor(location, options);
  if ((await listLog(storage)).latest !== undefined) {throw new DeltaError('INVALID_OPERATION', 'Delta table already exists');}
  const configured = configureCreate(storage, initialSchema, options);
  const { schema, values: configuration, clusteringColumns } = configured;
  const { protocol, inCommitTimestamp } = createProtocol(schema, configured.mapping, options, configuration);
  const metadata = createMetadata(schema, options, configuration);
  readSchema(protocol, metadata);
  if (options.rowTracking) {rowTrackingFields(protocol, metadata, schema);}
  const actions = await commitPlan(storage, {
    operation: 'CREATE TABLE', version: 0n, protocol, metadata, schema, rows,
    columnar, inCommitTimestamp, columnarBatches: batches, bufferOptions: options, transaction,
    actions: [
      { protocol }, { metaData: metadata },
      ...(clusteringColumns === undefined ? [] : [{ domainMetadata: clusteringDomainMetadata(clusteringColumns) }]),
    ],
    ...(clusteringColumns === undefined ? {} : { clusteringColumns }),
    rowIdHighWaterMark: options.rowTracking ? -1n : undefined,
    rowTrackingDomainMetadataPresent: false,
    maxRowsPerFile: options.maxRowsPerFile,
    maxStringBytes: options.maxStringBytes, timeZone: options.timeZone,
    signal: options.signal, onProgress: options.onProgress,
  });
  const snapshot = await captureSnapshotIdentity(storage, snapshotAfterCommit(0n, actions));
  await checkpointIfDue(storage, snapshot);
  return { storage, state: snapshot };
}
