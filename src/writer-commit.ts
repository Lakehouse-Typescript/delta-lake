import { coalesce, deleteBatches } from './streaming-batches.js';
import { randomUUID } from 'node:crypto';
import packageMetadata from '../package.json' with { type: 'json' };
import { FileStorage, stageFile, stageFiles, syncPublishedDirectories } from './fs-storage.js';
import type { StagedFile } from './fs-storage.js';
import { DeltaCommitConflictError, DeltaError, requireDefined } from './errors.js';
import { canReuseStaged, stagedWriteConflict } from './staged-write.js';
import { encodeCommit } from './log.js';
import { assertAllowsRemoval, changeDataEnabled, json, schemaJson } from './protocol.js';
import type { Action, AddFile, ChangeFile } from './protocol.js';
import { maxLong, rowNormalizer } from './schema.js';
import type { Row } from './schema.js';
import { readStorage } from './storage.js';
import type { DeltaStorage } from './storage.js';
import { getRowTrackingValues, preserveRowTracking } from './writer-row-tracking.js';
import { rowsFromColumns, prepareColumnarFiles, prepareFlatFiles, supportsColumnarSchema } from './writer-files.js';
import type { CompactionBatch, PreparedFile, RewriteEvent } from './writer-files.js';
import { assertCurrentVersion, cleanup, isMissingFile, preparedFileArray, removeActions, sameBytes, withoutRowTracking } from './writer-commit-utils.js';
import type { Plan } from './writer-commit-utils.js';
import { columnarStatistics, prepareCommitSettings, type CommitSettings } from './writer-commit-settings.js';
import { fileStatistics } from './writer-statistics.js';
import { initializeCommitActions } from './writer-commit-initialization.js';
import { publishPlannedCommit } from './writer-commit-publication.js';
import { throwIfAborted } from './progress.js';
import { encodeOperationMetrics } from './operation-metrics.js';
import { rowFiles } from './writer-row-files.js';
import { stageRewriteEvents } from './writer-rewrite.js';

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
  private outputRows = 0;
  private outputBytes = 0;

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
    this.outputRows = plan.reusedFileMetrics?.rows ?? 0;
    this.outputBytes = plan.reusedFileMetrics?.bytes ?? 0;
  }

  private stagedConflict(): DeltaCommitConflictError {
    const files = {
      actions: this.actions.filter((action) => action.add || action.cdc).map(withoutRowTracking), paths: [...this.created],
      metrics: { rows: this.outputRows, bytes: this.outputBytes },
    };
    const remove = this.plan.remove;
    return stagedWriteConflict(this.plan.version, this.plan.operation === 'OPTIMIZE' && remove
      ? { ...files, kind: 'optimize', remove } : { ...files, kind: 'append' });
  }

  async commit(): Promise<Action[]> {
    throwIfAborted(this.plan.signal);
    this.actions = await this.initializeActions(this.actions);
    await assertCurrentVersion(this.storage, this.plan);
    let staged = false;
    try {
      throwIfAborted(this.plan.signal);
      await this.stagePlanFiles();
      staged = true;
      throwIfAborted(this.plan.signal);
      if ((this.plan.rewriteEvents || this.plan.columnarBatches) && !this.hasRewriteMutation()) {
        await cleanup(this.storage, this.created);
        return [];
      }
      await assertCurrentVersion(this.storage, this.plan);
      if (!this.stagedCommit) {this.finishActions();}
      throwIfAborted(this.plan.signal);
    } catch (error) {
      await this.stagedCommit?.discard();
      if (staged && error instanceof DeltaCommitConflictError && canReuseStaged(this.plan, Boolean(this.settings.expressions))) {throw this.stagedConflict();}
      await cleanup(this.storage, this.created);
      throw error;
    }
    try {
      return await publishPlannedCommit(
        this.storage, this.plan, this.commitId, this.actions, canReuseStaged(this.plan, Boolean(this.settings.expressions)) ? [] : this.created,
        this.stagedCommit, this.local,
      );
    }
    catch (error) {
      if (error instanceof DeltaCommitConflictError && canReuseStaged(this.plan, Boolean(this.settings.expressions))) {throw this.stagedConflict();}
      throw error;
    }
  }

  private async initializeActions(actions: readonly Action[]): Promise<Action[]> {
    const initialized = await initializeCommitActions(
      this.storage, actions, this.plan, this.settings, this.rowIdHighWaterMark,
    );
    this.rowIdHighWaterMark = initialized.rowIdHighWaterMark;
    return initialized.actions;
  }

  private finishActions(): void {
    const identitySchema = this.settings.expressions?.identitySchema();
    if (identitySchema) {
      const metadata = { ...this.plan.metadata, schemaString: schemaJson(identitySchema) };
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
    const addedFiles = this.actions.filter((action) => action.add !== undefined).length;
    const removedFiles = this.actions.filter((action) => action.remove !== undefined).length;
    const operationMetrics = encodeOperationMetrics(
      this.plan.operation, addedFiles, removedFiles, this.outputRows, this.outputBytes, this.plan.rowMetrics,
      this.plan.operation === 'WRITE' && this.plan.parameters?.mode === 'Append',
    );
    this.actions.unshift({ commitInfo: {
      timestamp: this.now, txnId: this.commitId, operation: this.plan.operation, operationParameters: this.plan.parameters ?? {},
      ...(this.plan.inCommitTimestamp !== undefined ? { inCommitTimestamp: this.plan.inCommitTimestamp } : {}),
      ...(this.plan.version > 0n ? { readVersion: this.plan.version - 1n } : {}),
      isBlindAppend: this.plan.operation === 'WRITE' && this.plan.parameters?.mode === 'Append'
        && (!this.plan.actions?.length || this.plan.reusedFileMetrics !== undefined),
      ...(this.settings.rowTrackingEnabled ? { tags: { 'delta.rowTracking.preserved': 'true' } } : {}),
      engineInfo: `delta-lake/${packageMetadata.version}`,
      operationMetrics,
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

  private async *compactFiles(batches: AsyncIterable<CompactionBatch, void, unknown>): AsyncGenerator<PreparedFile, void, unknown> {
    const normalize = this.settings.expressions?.preserve ?? rowNormalizer(this.plan.schema);
    for await (const batch of batches) {
      if ('file' in batch) {yield batch.file;}
      else if ('columnar' in batch) {
        if (this.settings.expressions || this.settings.rowTrackingColumns.length || !supportsColumnarSchema(this.plan.schema)) {
          yield* rowFiles(this.settings, this.normalizeRows(rowsFromColumns(batch.columnar, this.plan.schema), normalize), false);
        } else {
          yield* prepareColumnarFiles(
            batch.columnar, this.plan.schema, this.settings.dataFields, this.settings.partitions,
            this.settings.mapping, this.settings.maxRows, this.settings.parquet,
            this.settings.clusteringColumns, columnarStatistics(this.settings),
          );
        }
      } else {yield* rowFiles(this.settings, this.normalizeRows(batch.rows, normalize), false);}
    }
  }

  private async stageColumnarBatches(batches: NonNullable<Plan['columnarBatches']>): Promise<void> {
    const cdf = changeDataEnabled(this.plan.protocol, this.plan.metadata);
    const normalize = this.settings.expressions?.insert ?? rowNormalizer(this.plan.schema);
    for await (const rows of deleteBatches(this.plan, this.settings)) {
      await this.stage(rowFiles(this.settings, rows, true), true, false);
    }
    for await (const batch of coalesce(batches, this.plan, this.settings)) {
      throwIfAborted(this.plan.signal);
      if (cdf || this.settings.expressions || !supportsColumnarSchema(this.plan.schema)) {
        const rows = this.normalizeRows(rowsFromColumns(batch, this.plan.schema), normalize);
        await this.stage(rowFiles(this.settings, rows, false), false, false);
        if (cdf) {await this.stage(rowFiles(this.settings, rows.map((row) => ({ ...row, _change_type: 'insert' })), true), true, false);}
      } else {
        const files = prepareColumnarFiles(
          batch, this.plan.schema, this.settings.dataFields, this.settings.partitions,
          this.settings.mapping, this.settings.maxRows, this.settings.parquet,
          this.settings.clusteringColumns, columnarStatistics(this.settings),
        );
        await this.stage(files, false, false);
      }
      if (batch.rowCount) {this.rewriteMutation = true;}
    }
  }

  private async prepareFile(file: PreparedFile, change: boolean): Promise<PreparedUpload> {
    throwIfAborted(this.plan.signal);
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
    throwIfAborted(this.plan.signal);
    if (!change) {this.outputRows += file.rowCount; this.outputBytes += bytes.byteLength;}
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
    throwIfAborted(this.plan.signal);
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
    throwIfAborted(this.plan.signal);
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
    throwIfAborted(this.plan.signal);
  }

  private async stage(
    files: Iterable<PreparedFile, void, unknown> | AsyncIterable<PreparedFile, void, unknown>,
    change: boolean,
    final: boolean,
  ): Promise<void> {
    throwIfAborted(this.plan.signal);
    if (!change && await this.stageGroupedFiles(files, final)) {return;}
    const pending: PreparedFile[] = [];
    if (Symbol.asyncIterator in files) {
      for await (const file of files) {
        throwIfAborted(this.plan.signal);
        pending.push(file);
        await this.flush(pending, false, change);
      }
      return;
    }
    for (const file of files) {
      throwIfAborted(this.plan.signal);
      if (pending.length === batchSize) {await this.flush(pending, false, change);}
      pending.push(file);
    }
    if (pending.length) {await this.flush(pending, final, change);}
  }

  private async stagePlanFiles(): Promise<void> {
    if (this.plan.columnar !== undefined && this.plan.changes?.length) {
      throw new DeltaError('INVALID_OPERATION', 'Columnar append currently supports tables without change data feed');
    }
    const files = this.preparedFiles();
    if (this.plan.beforeStage) {await this.plan.beforeStage();}
    await this.stageSidecars();
    if (this.plan.columnarBatches) {
      await this.stageColumnarBatches(this.plan.columnarBatches);
      if (!this.hasRewriteMutation()) {return;}
    } else if (this.plan.rewriteEvents) {
      await this.stageRewriteEvents(this.plan.rewriteEvents);
      if (!this.hasRewriteMutation()) {return;}
    } else {
      await this.stage(files, false, !this.plan.changes?.length);
      if (this.plan.changes?.length) {await this.stage(rowFiles(this.settings, this.plan.changes, true), true, true);}
    }
    if (this.local) {
      if (!this.stagedCommit) {
        this.finishActions();
        this.stagedCommit = await this.local[stageFile](...encodeCommit(this.plan.version, this.actions));
      }
      if (this.created.length) {await this.local[syncPublishedDirectories](this.created);}
    }
  }

  // Rewrites can use the same column buffers and Parquet bounds as inserts.
  // Rows with materialized tracking values need their hidden fields preserved.
  private flatFiles(rows: readonly Row[]): PreparedFile[] | undefined {
    if (rows.length < 256 || this.settings.expressions || this.settings.clusteringColumns.length
      || !this.plan.schema.fields.every(({ type }) => type === 'integer' || type === 'long' || type === 'string')
      || (this.settings.rowTrackingColumns.length && rows.some((row) => getRowTrackingValues(row) !== undefined))) {return;}
    const { dataFields, partitions, mapping, maxRows, parquet } = this.settings;
    return prepareFlatFiles(rows, this.plan.schema, dataFields, partitions, mapping, maxRows, parquet);
  }

  private preparedFiles(): Iterable<PreparedFile, void, unknown> | AsyncIterable<PreparedFile, void, unknown> {
    if (this.plan.compaction) {return this.compactFiles(this.plan.compaction);}
    if (this.settings.expressions) {
      const rows = this.plan.columnar ? rowsFromColumns(this.plan.columnar, this.plan.schema) : this.plan.rows;
      return rowFiles(this.settings, this.normalizeRows(rows, this.settings.expressions.insert), false);
    }
    if (this.plan.columnar && !supportsColumnarSchema(this.plan.schema)) {
      const rows = rowsFromColumns(this.plan.columnar, this.plan.schema);
      return rowFiles(this.settings, this.normalizeRows(rows, rowNormalizer(this.plan.schema)), false);
    }
    if (this.plan.columnar) {
      return prepareColumnarFiles(
        this.plan.columnar, this.plan.schema, this.settings.dataFields, this.settings.partitions,
        this.settings.mapping, this.settings.maxRows, this.settings.parquet,
        this.settings.clusteringColumns, columnarStatistics(this.settings),
      );
    }
    return this.flatFiles(this.plan.rows)
      ?? rowFiles(this.settings, this.normalizeRows(this.plan.rows, rowNormalizer(this.plan.schema)), false);
  }

  private async stageSidecars(): Promise<void> {
    for (const { key, bytes } of this.plan.sidecars ?? []) {
      await this.stageSidecar(key, bytes);
    }
  }

  private async stageSidecar(key: string, bytes: Uint8Array): Promise<void> {
    throwIfAborted(this.plan.signal);
    const published = await this.publishFile(key, bytes, async () => this.local
      ? (await this.local[stageFile](key, bytes)).publish()
      : this.create(key, bytes));
    if (!published) {throw new DeltaError('FILE_ALREADY_EXISTS', 'Delta deletion vector file path collision');}
    this.created.push(key);
    throwIfAborted(this.plan.signal);
  }

  private hasRewriteMutation(): boolean {
    return this.rewriteMutation || Boolean(
      this.plan.remove?.length || this.plan.actions?.length || this.plan.transaction
      || this.plan.rows.length || this.plan.columnar?.rowCount || this.plan.changes?.length || this.plan.sidecars?.length,
    );
  }

  private async stageRewriteEvents(events: AsyncIterable<RewriteEvent, void, unknown>): Promise<void> {
    await stageRewriteEvents(events, {
      maxRows: this.settings.maxRows, signal: this.plan.signal,
      checkpoint: () => ({
        created: this.created.length, actions: this.actions.length, rowIdHighWaterMark: this.rowIdHighWaterMark,
        rows: this.outputRows, bytes: this.outputBytes,
      }),
      discard: async (checkpoint) => {
        await cleanup(this.storage, this.created.splice(checkpoint.created));
        this.actions.splice(checkpoint.actions);
        this.rowIdHighWaterMark = checkpoint.rowIdHighWaterMark;
        this.outputRows = checkpoint.rows;
        this.outputBytes = checkpoint.bytes;
      },
      write: (rows, change) => {
        const flat = change ? undefined : this.flatFiles(rows);
        return this.stage(flat ?? rowFiles(this.settings, rows, change), change, false);
      },
      finish: async (event) => {
        if (this.settings.dataChange) {assertAllowsRemoval(this.plan.metadata);}
        this.actions.push(...removeActions(
          [event.file], this.settings.dataChange, this.now,
          this.settings.rowTrackingSupported, this.settings.rowTrackingSuspended,
        ));
        if (event.actions) {this.actions.push(...await this.initializeActions(event.actions));}
        for (const { key, bytes } of event.sidecars ?? []) {await this.stageSidecar(key, bytes);}
        this.rewriteMutation = true;
      },
      markMutation: () => {this.rewriteMutation = true;},
    });
  }

}
