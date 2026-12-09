import { randomUUID } from 'node:crypto';
import packageMetadata from '../package.json' with { type: 'json' };
import { FileStorage, stageFile, stageFiles, syncPublishedDirectories } from './fs-storage.js';
import type { StagedFile } from './fs-storage.js';
import { DeltaError, requireDefined } from './errors.js';
import { encodeCommit } from './log.js';
import { writeDataRows } from './parquet.js';
import { assertAllowsRemoval, json } from './protocol.js';
import type { Action, AddFile, ChangeFile } from './protocol.js';
import { maxLong, rowNormalizer, setRowValue } from './schema.js';
import type { DeltaField, Row } from './schema.js';
import { readStorage } from './storage.js';
import type { DeltaStorage } from './storage.js';
import { changeField } from './writer-schema.js';
import { getRowTrackingValues, preserveRowTracking } from './writer-row-tracking.js';
import { rowsFromColumns, prepareColumnarFiles, prepareFlatFiles } from './writer-files.js';
import type { CompactionBatch, PreparedFile, RewriteEvent } from './writer-files.js';
import { assertCurrentVersion, byPartition, cleanup, clusteringStatisticsForRows, isMissingFile, preparedFileArray, removeActions, sameBytes } from './writer-commit-utils.js';
import type { Plan } from './writer-commit-utils.js';
import { prepareCommitSettings } from './writer-commit-settings.js';
import type { CommitSettings } from './writer-commit-settings.js';
import { fileStatistics } from './writer-statistics.js';
import { initializeCommitActions } from './writer-commit-initialization.js';
import { publishPlannedCommit } from './writer-commit-publication.js';

const batchSize = 4;
const maxGroupedFiles = 8;
const maxGroupedBytes = 8 * 1024 * 1024;

interface PreparedUpload {
  readonly path: string;
  readonly bytes: Uint8Array;
  readonly rowCount: number;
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
  private rewriteMutation = false;
  private filesProcessed = 0;
  private rowsProcessed = 0;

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
      if (this.plan.rewriteEvents && !this.hasRewriteMutation()) {
        await cleanup(this.storage, this.created);
        return [];
      }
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
    const initialized = await initializeCommitActions(
      this.storage, this.actions, this.plan, this.settings, this.rowIdHighWaterMark,
    );
    this.actions = initialized.actions;
    this.rowIdHighWaterMark = initialized.rowIdHighWaterMark;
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
      engineInfo: `delta-lake/${packageMetadata.version}`,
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
    if (change) {return { path, bytes, rowCount: file.rowCount, action: { cdc: changeFile } };}
    const stats = fileStatistics(
      file.rowCount, bounds, file.clusteringStatistics,
      this.settings.indexedNames, this.settings.statisticsColumnList,
    );
    return { path, bytes, rowCount: file.rowCount, action: { add: {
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
    this.reportProgress(upload);
  }

  private reportProgress(upload: PreparedUpload): void {
    if (!this.plan.onProgress || this.plan.operation === 'OPTIMIZE') {return;}
    this.filesProcessed++;
    this.rowsProcessed += upload.rowCount;
    this.plan.onProgress({
      operation: 'write',
      phase: 'writing',
      filesProcessed: this.filesProcessed,
      rowsProcessed: this.rowsProcessed,
    });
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
      return sameBytes(await readStorage(this.storage, key), contents);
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
        this.reportProgress(upload);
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
    if (this.plan.rewriteEvents) {
      await this.stageRewriteEvents(this.plan.rewriteEvents);
      if (!this.hasRewriteMutation()) {return;}
    } else {
      await this.stage(files, false, !this.plan.changes?.length);
      if (this.plan.changes?.length) {await this.stage(this.rowFiles(this.plan.changes, true), true, true);}
    }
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
      await this.stageSidecar(key, bytes);
    }
  }

  private async stageSidecar(key: string, bytes: Uint8Array): Promise<void> {
    const published = await this.publishFile(key, bytes, async () => this.local
      ? (await this.local[stageFile](key, bytes)).publish()
      : this.create(key, bytes));
    if (!published) {throw new DeltaError('FILE_ALREADY_EXISTS', 'Delta deletion vector file path collision');}
    this.created.push(key);
  }

  private hasRewriteMutation(): boolean {
    return this.rewriteMutation || Boolean(
      this.plan.remove?.length || this.plan.actions?.length || this.plan.transaction
      || this.plan.rows.length || this.plan.columnar?.rowCount || this.plan.changes?.length || this.plan.sidecars?.length,
    );
  }

  private async stageRewriteEvents(events: AsyncIterable<RewriteEvent, void, unknown>): Promise<void> {
    let active: { file: AddFile; created: number; actions: number; rowIdHighWaterMark: bigint } | undefined;
    for await (const event of events) {
      if (event.type === 'begin') {
        if (active) {throw new DeltaError('INTERNAL_ERROR', 'Nested Delta rewrite batches are invalid');}
        active = {
          file: event.file, created: this.created.length, actions: this.actions.length,
          rowIdHighWaterMark: this.rowIdHighWaterMark,
        };
      } else if (event.type === 'rows') {
        await this.stage(this.rowFiles(event.rows, false), false, false);
        if (!active && event.rows.length) {this.rewriteMutation = true;}
      } else if (event.type === 'changes') {
        await this.stage(this.rowFiles(event.rows, true), true, false);
        if (!active && event.rows.length) {this.rewriteMutation = true;}
      } else {
        if (!active || active.file.path !== event.file.path) {
          throw new DeltaError('INTERNAL_ERROR', 'Delta rewrite batch boundaries do not match');
        }
        if (event.touched) {
          if (this.settings.dataChange) {assertAllowsRemoval(this.plan.metadata);}
          this.actions.push(...removeActions(
            [event.file], this.settings.dataChange, this.now,
            this.settings.rowTrackingSupported, this.settings.rowTrackingSuspended,
          ), ...(event.actions ?? []));
          for (const { key, bytes } of event.sidecars ?? []) {await this.stageSidecar(key, bytes);}
          this.rewriteMutation = true;
        } else {
          await cleanup(this.storage, this.created.splice(active.created));
          this.actions.splice(active.actions);
          this.rowIdHighWaterMark = active.rowIdHighWaterMark;
        }
        active = undefined;
      }
    }
    if (active) {throw new DeltaError('INTERNAL_ERROR', 'Delta rewrite batch ended before its file was finalized');}
  }

  private async publishCommit(): Promise<Action[]> {
    return publishPlannedCommit(
      this.storage, this.plan, this.commitId, this.actions, this.created,
      this.stagedCommit, this.local,
    );
  }
}
