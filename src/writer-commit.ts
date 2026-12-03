import { randomUUID } from 'node:crypto';
import { FileStorage, stageFile, stageFiles, syncPublishedDirectories } from './fs-storage.js';
import type { StagedFile } from './fs-storage.js';
import { DeltaError, DeltaCommitConflictError, DeltaCommitOutcomeUnknownError, requireDefined } from './errors.js';
import { isConditionalRequestConflict } from './cloud-storage-utils.js';
import { encodeCommit, publish, readCommit } from './log.js';
import { writeDataRows } from './parquet.js';
import { json } from './protocol.js';
import type { Action, AddFile, ChangeFile } from './protocol.js';
import { maxLong, rowNormalizer, setRowValue } from './schema.js';
import type { DeltaField, Row } from './schema.js';
import type { DeltaStorage } from './storage.js';
import { changeField } from './writer-schema.js';
import { getRowTrackingValues, preserveRowTracking } from './writer-row-tracking.js';
import { rowsFromColumns, prepareColumnarFiles, prepareFlatFiles } from './writer-files.js';
import type { CompactionBatch, PreparedFile } from './writer-files.js';
import { assertCurrentVersion, byPartition, cleanup, clusteringStatisticsForRows, fileRowCount, isMissingFile, preparedFileArray, removeActions, rowTrackingLong, sameBytes, withoutRowTracking } from './writer-commit-utils.js';
import type { Plan } from './writer-commit-utils.js';
import { prepareCommitSettings } from './writer-commit-settings.js';
import type { CommitSettings } from './writer-commit-settings.js';
import { fileStatistics } from './writer-statistics.js';

const batchSize = 4;
const maxGroupedFiles = 8;
const maxGroupedBytes = 8 * 1024 * 1024;

interface PreparedUpload {
  readonly path: string;
  readonly bytes: Uint8Array;
  readonly action: Action;
}

export async function commitPlan(storage: DeltaStorage, plan: Plan): Promise<Action[]> {
  return new CommitPlanWriter(storage, plan).commit();
}

class CommitPlanWriter {
  private readonly create: NonNullable<DeltaStorage['create']>;
  private readonly settings: CommitSettings;
  private readonly now = Date.now();
  private readonly commitId = randomUUID();
  private readonly created: string[] = [];
  private readonly local: FileStorage | undefined;
  private readonly initialRowIdHighWaterMark: bigint;
  private rowIdHighWaterMark: bigint;
  private actions: Action[];
  private stagedCommit: StagedFile | undefined;

  constructor(private readonly storage: DeltaStorage, private readonly plan: Plan) {
    const create = storage.create?.bind(storage);
    if (!create) {throw new DeltaError('INVALID_OPERATION', 'Delta storage is read-only');}
    this.create = create;
    this.settings = prepareCommitSettings(plan);
    this.initialRowIdHighWaterMark = plan.rowIdHighWaterMark ?? -1n;
    if (this.initialRowIdHighWaterMark < -1n || this.initialRowIdHighWaterMark > maxLong) {
      throw new DeltaError('INVALID_METADATA', 'Invalid Delta row ID high-water mark');
    }
    this.rowIdHighWaterMark = this.initialRowIdHighWaterMark;
    this.actions = [
      ...removeActions(
        plan.remove ?? [], this.settings.dataChange, this.now,
        this.settings.rowTrackingSupported, this.settings.rowTrackingSuspended,
      ),
      ...(plan.actions ?? []),
    ];
    this.local = storage instanceof FileStorage && Object.getPrototypeOf(storage) === FileStorage.prototype
      && storage.create === FileStorage.prototype.create ? storage : undefined;
  }

  async commit(): Promise<Action[]> {
    await this.initializeActions();
    await assertCurrentVersion(this.storage, this.plan);
    try {
      await this.stagePlanFiles();
      await assertCurrentVersion(this.storage, this.plan);
    } catch (error) {
      await this.stagedCommit?.discard();
      await cleanup(this.storage, this.created);
      throw error;
    }
    if (!this.stagedCommit) {this.finishActions();}
    return this.publishCommit();
  }

  private async initializeActions(): Promise<void> {
    if (this.settings.rowTrackingSuspended) {
      this.actions = this.actions.map(withoutRowTracking);
      return;
    }
    if (!this.settings.rowTrackingSupported) {return;}
    for (let index = 0; index < this.actions.length; index++) {
      const action = requireDefined(this.actions[index]);
      if (action.add) {this.actions[index] = await this.withRowTracking(action);}
    }
  }

  private async withRowTracking(action: Action): Promise<Action> {
    const add = requireDefined(action.add);
    const count = await fileRowCount(this.storage, add);
    const existingBaseRowId = rowTrackingLong(add.baseRowId, 'base row ID');
    const defaultRowCommitVersion = rowTrackingLong(add.defaultRowCommitVersion, 'default row commit version');
    let baseRowId: bigint;
    if (existingBaseRowId === undefined) {
      baseRowId = this.rowIdHighWaterMark + 1n;
      if (baseRowId > maxLong) {throw new DeltaError('INVALID_OPERATION', 'Delta row IDs are exhausted');}
      const high = this.rowIdHighWaterMark + count;
      if (high > maxLong) {throw new DeltaError('INVALID_OPERATION', 'Delta row IDs are exhausted');}
      this.rowIdHighWaterMark = high;
    } else {
      baseRowId = existingBaseRowId;
      if (count > 0n) {
        const high = baseRowId + count - 1n;
        if (high > maxLong) {throw new DeltaError('INVALID_OPERATION', 'Delta row IDs are exhausted');}
        if (high > this.rowIdHighWaterMark && !this.plan.allowRowTrackingHighWaterMarkAdvance) {
          throw new DeltaError('INVALID_METADATA', 'Delta row ID high-water mark does not cover an existing file row range');
        }
        if (high > this.rowIdHighWaterMark) {this.rowIdHighWaterMark = high;}
      }
    }
    return { ...action, add: {
      ...add, baseRowId,
      defaultRowCommitVersion: defaultRowCommitVersion ?? this.plan.version,
    } };
  }

  private finishActions(): void {
    const identitySchema = this.settings.expressions?.identitySchema();
    if (identitySchema) {
      const metadata = { ...this.plan.metadata, schemaString: json(identitySchema) };
      const metadataAction = this.actions.findIndex((action) => action.metaData !== undefined);
      if (metadataAction === -1) {this.actions.push({ metaData: metadata });}
      else {this.actions[metadataAction] = { metaData: metadata };}
    }
    if (this.settings.rowTrackingSuspended) {
      if (this.actions.some((action) => action.domainMetadata?.domain === 'delta.rowTracking')) {
        throw new DeltaError('INVALID_METADATA', 'A suspended row-tracking commit cannot modify the row ID high-water mark');
      }
    } else {
      for (let index = this.actions.length - 1; index >= 0; index--) {
        if (requireDefined(this.actions[index]).domainMetadata?.domain === 'delta.rowTracking') {this.actions.splice(index, 1);}
      }
      if (this.settings.rowTrackingSupported && (this.rowIdHighWaterMark !== this.initialRowIdHighWaterMark
        || !this.plan.rowTrackingDomainMetadataPresent)) {
        this.actions.push({ domainMetadata: {
          domain: 'delta.rowTracking', configuration: json({ rowIdHighWaterMark: this.rowIdHighWaterMark }),
          removed: false,
        } });
      }
    }
    if (this.plan.transaction) {this.actions.push({ txn: this.plan.transaction });}
    this.actions.unshift({ commitInfo: {
      timestamp: this.now, txnId: this.commitId, operation: this.plan.operation, operationParameters: this.plan.parameters ?? {},
      ...(this.plan.inCommitTimestamp !== undefined ? { inCommitTimestamp: this.plan.inCommitTimestamp } : {}),
      ...(this.plan.version > 0n ? { readVersion: this.plan.version - 1n } : {}),
      isBlindAppend: this.plan.operation === 'WRITE' && this.plan.parameters?.mode === 'Append' && !this.plan.actions?.length,
      ...(this.settings.rowTrackingEnabled ? { tags: { 'delta.rowTracking.preserved': 'true' } } : {}),
      engineInfo: 'delta-lake-ts/0.1.0',
    } });
  }

  private normalizeRows(rows: readonly Row[], normalize: (row: Row) => Row): Row[] {
    return rows.map((row) => {
      const values = getRowTrackingValues(row);
      const output = normalize(row);
      if (values) {preserveRowTracking(output, values);}
      return output;
    });
  }

  private materializedTrackingColumns(rows: readonly Row[]): DeltaField[] {
    let hasRowId = false;
    let hasRowCommitVersion = false;
    for (const row of rows) {
      const values = getRowTrackingValues(row);
      hasRowId ||= values?.rowId !== undefined;
      hasRowCommitVersion ||= values?.rowCommitVersion !== undefined;
      if (hasRowId && hasRowCommitVersion) {break;}
    }
    const columns = this.settings.rowTrackingColumns;
    return [
      ...(hasRowId ? [requireDefined(columns[0])] : []),
      ...(hasRowCommitVersion ? [requireDefined(columns[1])] : []),
    ];
  }

  private addMaterializedTracking(rows: readonly Row[], columns: readonly DeltaField[]): Row[] {
    return rows.map((row) => {
      const values = getRowTrackingValues(row);
      const output = { ...row };
      const rowIdColumn = requireDefined(this.settings.rowTrackingColumns[0]);
      const commitVersionColumn = requireDefined(this.settings.rowTrackingColumns[1]);
      if (columns.includes(rowIdColumn)) {setRowValue(output, rowIdColumn.name, values?.rowId ?? null);}
      if (columns.includes(commitVersionColumn)) {setRowValue(output, commitVersionColumn.name, values?.rowCommitVersion ?? null);}
      return output;
    });
  }

  private *rowFiles(rows: readonly Row[], change: boolean): Generator<PreparedFile, void, unknown> {
    for (const group of byPartition(rows, this.settings.partitions, this.settings.mapping)) {
      for (let start = 0; start < group.rows.length; start += this.settings.maxRows) {
        const batch = group.rows.slice(start, start + this.settings.maxRows);
        const trackingColumns = change ? [] : this.materializedTrackingColumns(batch);
        const fields = change ? [changeField, ...this.settings.dataFields] : [...this.settings.dataFields, ...trackingColumns];
        const unmapped = new Set(change ? [changeField] : trackingColumns);
        const output = trackingColumns.length ? this.addMaterializedTracking(batch, trackingColumns) : batch;
        yield {
          values: group.values, rowCount: batch.length,
          ...(!change && this.settings.statisticsColumnList.length
            ? { clusteringStatistics: clusteringStatisticsForRows(batch, this.settings.statisticsColumnList) } : {}),
          encode: () => writeDataRows(output, fields, this.settings.mapping, unmapped, this.settings.parquet),
        };
      }
    }
  }

  private async *compactFiles(batches: AsyncIterable<CompactionBatch, void, unknown>): AsyncGenerator<PreparedFile, void, unknown> {
    const normalize = this.settings.expressions?.preserve ?? rowNormalizer(this.plan.schema);
    for await (const batch of batches) {
      if ('file' in batch) {yield batch.file;}
      else if ('columnar' in batch) {
        if (this.settings.expressions || this.settings.rowTrackingColumns.length) {
          yield* this.rowFiles(this.normalizeRows(rowsFromColumns(batch.columnar, this.plan.schema), normalize), false);
        } else {
          yield* prepareColumnarFiles(
            batch.columnar, this.plan.schema, this.settings.dataFields, this.settings.partitions,
            this.settings.mapping, this.settings.maxRows, this.settings.parquet,
            this.settings.clusteringColumns, this.settings.statisticsColumnList,
          );
        }
      } else {yield* this.rowFiles(this.normalizeRows(batch.rows, normalize), false);}
    }
  }

  private async prepareFile(file: PreparedFile, change: boolean): Promise<PreparedUpload> {
    const suffix = this.settings.parquet.codec === undefined || this.settings.parquet.codec === 'SNAPPY'
      ? '.snappy.parquet' : '.parquet';
    const path = `${change ? '_change_data/cdc' : 'part'}-${randomUUID()}${suffix}`;
    let rowTracking: Pick<AddFile, 'baseRowId' | 'defaultRowCommitVersion'> = {};
    if (!change && this.settings.rowTrackingSupported && !this.settings.rowTrackingSuspended) {
      const baseRowId = this.rowIdHighWaterMark + 1n;
      if (baseRowId > maxLong) {throw new DeltaError('INVALID_OPERATION', 'Delta row IDs are exhausted');}
      const high = this.rowIdHighWaterMark + BigInt(file.rowCount);
      if (high > maxLong) {throw new DeltaError('INVALID_OPERATION', 'Delta row IDs are exhausted');}
      this.rowIdHighWaterMark = high;
      rowTracking = { baseRowId, defaultRowCommitVersion: this.plan.version };
    }
    const { bytes, bounds } = await file.encode();
    const changeFile: ChangeFile = { path, partitionValues: file.values, size: bytes.length, dataChange: false };
    if (change) {return { path, bytes, action: { cdc: changeFile } };}
    const stats = fileStatistics(
      file.rowCount, bounds, file.clusteringStatistics,
      this.settings.indexedNames, this.settings.statisticsColumnList,
    );
    return { path, bytes, action: { add: {
      ...changeFile, modificationTime: this.now, dataChange: this.settings.dataChange, stats: json(stats),
      ...(this.plan.clusteringProvider ? { clusteringProvider: this.plan.clusteringProvider } : {}),
      ...rowTracking,
    } } };
  }

  private async write(upload: PreparedUpload): Promise<void> {
    const published = await this.publishFile(upload.path, upload.bytes, async () => this.local
      ? (await this.local[stageFile](upload.path, upload.bytes)).publish()
      : this.create(upload.path, upload.bytes));
    if (!published) {throw new DeltaError('FILE_ALREADY_EXISTS', 'Delta data file path collision');}
    this.created.push(upload.path);
  }

  private async publishFile(key: string, contents: Uint8Array, publish: () => Promise<boolean>): Promise<boolean> {
    let created: boolean;
    try {created = await publish();}
    catch (error) {
      try {
        if (await this.fileMatches(key, contents)) {return true;}
      } catch {
        throw error;
      }
      throw error;
    }
    return created || this.fileMatches(key, contents);
  }

  private async fileMatches(key: string, contents: Uint8Array): Promise<boolean> {
    if (typeof this.storage.read !== 'function') {return false;}
    try {
      const info = await this.storage.stat?.(key);
      if (info && info.size !== contents.byteLength) {return false;}
      return sameBytes(await this.storage.read(key), contents);
    } catch (error) {
      if (isMissingFile(error)) {return false;}
      throw error;
    }
  }

  private async writeLocal(
    storage: FileStorage,
    uploads: PreparedUpload[],
    finish: boolean,
    group: boolean,
  ): Promise<void> {
    this.actions.push(...uploads.map(({ action }) => action));
    let commit: ReturnType<typeof encodeCommit> | undefined;
    if (finish) {
      this.finishActions();
      commit = encodeCommit(this.plan.version, this.actions);
    }
    let staged: StagedFile[] | undefined;
    if (group) {
      const entries: [string, Uint8Array][] = uploads.map(({ path, bytes }) => [path, bytes]);
      if (commit) {entries.push([commit[0], commit[1]]);}
      staged = await storage[stageFiles](entries);
    }
    const readyLog = staged ? commit && staged.pop() : commit && storage[stageFile](...commit);
    const writes = staged
      ? staged.map(async (file, index) => {
        const upload = requireDefined(uploads[index]);
        if (!await this.publishFile(upload.path, upload.bytes, () => file.publish())) {
          throw new DeltaError('FILE_ALREADY_EXISTS', 'Delta data file path collision');
        }
        this.created.push(upload.path);
      })
      : uploads.map((upload) => this.write(upload));
    const [logResults, results] = await Promise.all([
      Promise.allSettled([readyLog]),
      Promise.allSettled(writes),
    ]);
    const log = requireDefined(logResults[0]);
    const failure = results.find((result) => result.status === 'rejected');
    if (log.status === 'rejected') {throw log.reason;}
    if (failure) {
      await log.value?.discard();
      throw failure.reason;
    }
    this.stagedCommit = log.value;
  }

  private async stageGroupedFiles(
    files: Iterable<PreparedFile, void, unknown> | AsyncIterable<PreparedFile, void, unknown>,
    final: boolean,
  ): Promise<boolean> {
    if (!this.local || !preparedFileArray(files) || files.length <= batchSize || files.length > maxGroupedFiles) {
      return false;
    }
    let uploads: PreparedUpload[] = [];
    let total = 0;
    for (const file of files) {
      const upload = await this.prepareFile(file, false);
      if (uploads.length && total + upload.bytes.byteLength > maxGroupedBytes) {
        await this.writeLocal(this.local, uploads, false, uploads.length > batchSize);
        uploads = [];
        total = 0;
      }
      uploads.push(upload);
      total += upload.bytes.byteLength;
    }
    await this.writeLocal(this.local, uploads, final, uploads.length > batchSize);
    return true;
  }

  private async flush(pending: PreparedFile[], finish: boolean, change: boolean): Promise<void> {
    if (finish && this.local) {
      const uploads = await Promise.all(pending.map((file) => this.prepareFile(file, change)));
      await this.writeLocal(this.local, uploads, true, false);
    } else {
      const writes = await Promise.allSettled(pending.map(async (file) => {
        const upload = await this.prepareFile(file, change);
        await this.write(upload);
        return upload.action;
      }));
      for (const result of writes) {
        if (result.status === 'rejected') {throw result.reason;}
        this.actions.push(result.value);
      }
    }
    pending.length = 0;
  }

  private async stage(
    files: Iterable<PreparedFile, void, unknown> | AsyncIterable<PreparedFile, void, unknown>,
    change: boolean,
    final: boolean,
  ): Promise<void> {
    if (!change && await this.stageGroupedFiles(files, final)) {return;}
    const pending: PreparedFile[] = [];
    if (Symbol.asyncIterator in files) {
      for await (const file of files) {
        pending.push(file);
        await this.flush(pending, false, change);
      }
      return;
    }
    for (const file of files) {
      if (pending.length === batchSize) {await this.flush(pending, false, change);}
      pending.push(file);
    }
    if (pending.length) {await this.flush(pending, final, change);}
  }

  private async stagePlanFiles(): Promise<void> {
    if (this.plan.columnar !== undefined && this.plan.changes?.length) {
      throw new DeltaError('INVALID_OPERATION', 'Columnar append currently supports tables without change data feed');
    }
    const hasPreservedRowTracking = this.settings.rowTrackingColumns.length > 0
      && this.plan.rows.some((row) => getRowTrackingValues(row) !== undefined);
    const flat = !this.settings.expressions && !hasPreservedRowTracking && !this.settings.clusteringColumns.length
      && this.plan.rows.length >= 256
      && this.plan.schema.fields.every(({ type }) => type === 'integer' || type === 'long' || type === 'string');
    const files = this.preparedFiles(flat);
    if (this.plan.beforeStage) {await this.plan.beforeStage();}
    await this.stageSidecars();
    await this.stage(files, false, !this.plan.changes?.length);
    if (this.plan.changes?.length) {await this.stage(this.rowFiles(this.plan.changes, true), true, true);}
    if (this.local) {
      if (!this.stagedCommit) {
        this.finishActions();
        this.stagedCommit = await this.local[stageFile](...encodeCommit(this.plan.version, this.actions));
      }
      if (this.created.length) {await this.local[syncPublishedDirectories](this.created);}
    }
  }

  private preparedFiles(flat: boolean): Iterable<PreparedFile, void, unknown> | AsyncIterable<PreparedFile, void, unknown> {
    if (this.plan.compaction) {return this.compactFiles(this.plan.compaction);}
    if (this.settings.expressions) {
      const rows = this.plan.columnar ? rowsFromColumns(this.plan.columnar, this.plan.schema) : this.plan.rows;
      return this.rowFiles(this.normalizeRows(rows, this.settings.expressions.insert), false);
    }
    if (this.plan.columnar) {
      return prepareColumnarFiles(
        this.plan.columnar, this.plan.schema, this.settings.dataFields, this.settings.partitions,
        this.settings.mapping, this.settings.maxRows, this.settings.parquet,
        this.settings.clusteringColumns, this.settings.statisticsColumnList,
      );
    }
    if (flat) {
      return prepareFlatFiles(
        this.plan.rows, this.plan.schema, this.settings.dataFields, this.settings.partitions,
        this.settings.mapping, this.settings.maxRows, this.settings.parquet,
      );
    }
    return this.rowFiles(this.normalizeRows(this.plan.rows, rowNormalizer(this.plan.schema)), false);
  }

  private async stageSidecars(): Promise<void> {
    for (const { key, bytes } of this.plan.sidecars ?? []) {
      const published = await this.publishFile(key, bytes, async () => this.local
        ? (await this.local[stageFile](key, bytes)).publish()
        : this.create(key, bytes));
      if (!published) {throw new DeltaError('FILE_ALREADY_EXISTS', 'Delta deletion vector file path collision');}
      this.created.push(key);
    }
  }

  private async publishCommit(): Promise<Action[]> {
    let published: boolean;
    try {
      if (this.stagedCommit && this.local) {
        published = await this.stagedCommit.publish();
        if (published) {await this.local[syncPublishedDirectories]([this.stagedCommit.key]);}
      } else {
        published = await publish(this.storage, this.plan.version, this.actions);
      }
    } catch (error) {
      if (isConditionalRequestConflict(error)) {
        let transactionId: unknown;
        try {
          const existing = await readCommit(this.storage, this.plan.version);
          transactionId = existing.find(({ commitInfo }) => commitInfo)?.commitInfo?.txnId;
        } catch (readError) {
          throw new DeltaCommitOutcomeUnknownError(this.plan.version, this.commitId, { cause: readError });
        }
        if (transactionId === this.commitId) {return this.actions;}
        await cleanup(this.storage, this.created);
        throw new DeltaCommitConflictError(this.plan.version);
      }
      throw new DeltaCommitOutcomeUnknownError(this.plan.version, this.commitId, { cause: error });
    }
    if (!published) {
      let transactionId: unknown;
      try {
        const existing = await readCommit(this.storage, this.plan.version);
        transactionId = existing.find(({ commitInfo }) => commitInfo)?.commitInfo?.txnId;
      } catch (error) {
        throw new DeltaCommitOutcomeUnknownError(this.plan.version, this.commitId, { cause: error });
      }
      if (transactionId === this.commitId) {return this.actions;}
      await cleanup(this.storage, this.created);
      throw new DeltaCommitConflictError(this.plan.version);
    }
    return this.actions;
  }
}
