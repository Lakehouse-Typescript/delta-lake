import {
  createTable, DEFAULT, deltaParquetReadLimits, inferSchema, isDeltaReadLimitError,
  openTable, s, VARIANT_NULL, variantScalarValue,
} from '../../src/index.js';
import type {
  AppendRetry, DeltaField, DeltaSchema, DeltaStorage, DeltaWriteRow, ReadColumnName,
  StorageCreateOptions, StorageOpenOptions, VariantValue,
} from '../../src/index.js';
import { openTable as openBrowserTable } from '../../src/browser.js';
import { deltaSource, writableDeltaSource } from '../../src/sql.js';
import { SqlSession } from 'iceberg-sql';

function literalSchema<const Schema extends DeltaSchema>(schema: Schema): Schema {return schema;}

function first<Value>(rows: readonly Value[]): Value {
  const [row] = rows;
  if (row === undefined) {throw new Error('Expected a row');}
  return row;
}

function expectType<Value>(_value: Value): void {}

export function checkReadLimit(error: unknown): void {
  if (isDeltaReadLimitError(error, 'Parquet footer', 'Parquet row group')) {
    expectType<'Parquet footer' | 'Parquet row group'>(error.resource);
    expectType<number | bigint>(error.actual);
    expectType<keyof typeof deltaParquetReadLimits | undefined>(error.limitName);
    expectType<'CORRUPT_DATA'>(error.deltaCode);
  }
  // @ts-expect-error All readers share these fixed ceilings.
  deltaParquetReadLimits.rowGroupRows = 1;
}

export async function checkVariantContract(storage: DeltaStorage): Promise<void> {
  const schema = s.struct({ payload: s.variant(), extra: s.variant().nullable() });
  const table = await createTable(storage, schema);
  await table.append([
    { payload: VARIANT_NULL, extra: null },
    { payload: { tags: ['one', null], at: new Date(), blob: Uint8Array.of(1) } },
    { payload: variantScalarValue({ type: 'decimal', unscaled: 125n, scale: 2 }) },
  ]);
  expectType<VariantValue>(first(await table.read()).payload);
  // @ts-expect-error SQL null requires a nullable column.
  await table.append([{ payload: null }]);
  // @ts-expect-error A function is outside the Variant value model.
  await table.append([{ payload: { value: () => 1 } }]);
}

export async function checkTableContract(storage: DeltaStorage, dynamicColumn: string, dynamicFields: readonly DeltaField[]): Promise<void> {
  const layout = s.struct({ id: s.integer(), label: s.string().nullable(), at: s.timestamp() });
  const create: StorageCreateOptions<DeltaWriteRow<typeof layout>> = { rows: [{ id: 1, at: new Date() }] };
  const table = await createTable(storage, layout, create);
  const open: StorageOpenOptions<typeof layout> = { schema: layout };
  await openTable(storage, open);
  expectType<ReadColumnName<DeltaWriteRow<typeof layout>>>('id');
  // @ts-expect-error Local sync settings belong to a filesystem path.
  expectType<StorageOpenOptions>({ syncWrites: true });
  deltaSource(table);
  writableDeltaSource(table);
  expectType<SqlSession>(new SqlSession().register('events', deltaSource(table)));
  await table.append([{ id: 2, at: 0n }], {
    onRetry: (retry) => expectType<AppendRetry>(retry),
    onProgress: (update) => {
      if (update.operation === 'write') {
        expectType<number>(update.filesProcessed);
      }
    },
  });
  await table.append({ rowCount: 1, columns: { id: new Int32Array([2]), at: [new Date()] } });
  const evolving = { sourceSchema: layout, transaction: { appId: 'orders', version: 1 } };
  // @ts-expect-error A shared append configuration cannot enable schema evolution on a stream.
  await table.appendBatches([], evolving);
  // @ts-expect-error Arrow streams also require the table schema.
  await table.appendArrowBatches([], evolving);
  const selective = { where: 'id = 2', maxRowsPerFile: 100 };
  // @ts-expect-error Streaming overwrites cannot apply a predicate.
  await table.overwriteBatches([], selective);
  // @ts-expect-error An Arrow replacement covers the full snapshot.
  await table.overwriteArrowBatches([], selective);
  await table.overwriteArrowBatches(table.scanArrow(), { maxActivePartitions: 8 });
  await table.overwriteBatches([], { maxRowsPerFile: 100, maxBufferedBytes: 4096 });
  for await (const batch of table.scanArrow()) {
    const copied = await table.appendArrow(batch);
    expectType<{ id: number; label: string | null; at: bigint }>(first(await copied.read()));
    await table.appendArrowBatches([batch]);
  }
  await table.overwrite({ rowCount: 1, columns: { id: [3], at: [0n] } }, { retries: 1 });
  // @ts-expect-error Column vectors must match the table schema.
  await table.append({ rowCount: 1, columns: { id: ['wrong'], at: [0n] } });
  await table.overwrite([{ id: 3, at: 0n, label: null }], {
    onProgress: (update) => {
      if (update.operation === 'write') {
        expectType<number>(update.filesProcessed);
      }
    },
  });
  // @ts-expect-error Timestamp columns require an explicit unit.
  await table.append([{ id: 1, at: Date.now() }]);
  expectType<{ id: number; label: string | null; at: bigint }>(first(await table.read()));
  await table.merge([{ id: 1, at: '2024-01-01T00:00:00Z' }], { keys: ['id'] });
  const merged = await table.merge([{ id: 1, at: 0n }], {
    on: 'source.id = target.id',
    whenMatched: [{ action: 'update', set: { label: 'source.label' } }],
    whenNotMatchedBySource: [{ action: 'delete', condition: 'target.id < 0' }],
  });
  expectType<number>(first(await merged.read()).id);
  // @ts-expect-error Merge assignments must name a table column.
  await table.merge([{ id: 1, at: 0n }], { on: 'source.id = target.id', whenMatched: [{ action: 'update', set: { missing: '1' } }] });
  // @ts-expect-error Key and expression merge options are mutually exclusive.
  await table.merge([{ id: 1, at: 0n }], { keys: ['id'], on: 'source.id = target.id' });
  // @ts-expect-error Merge keys must name a table column.
  await table.merge([{ id: 1, at: 0n }], { keys: ['unknownKey'] });
  // @ts-expect-error A required insert field must be supplied.
  await table.append([{ id: 1 }]);

  const renamed = await table.renameColumn(['id'], 'eventId');
  const renamedRow = first(await renamed.read());
  expectType<number>(renamedRow.eventId);
  // @ts-expect-error The old name is no longer present.
  expectType<number>(renamedRow.id);
  const dropped = await renamed.dropColumn('label');
  // @ts-expect-error The dropped column is no longer present.
  expectType<string | null>(first(await dropped.read()).label);
  expectType<bigint>(first(await (await dropped.widenColumn('eventId', 'long')).read()).eventId);
  const added = await table.addColumns([{ name: 'count', type: 'integer', nullable: true, metadata: {} }]);
  expectType<number | null>(first(await added.read()).count);
  await added.append([{ id: 1, at: 0n }]);
  // @ts-expect-error A dynamic edit cannot guarantee the previous row shape.
  expectType<number>(first(await (await table.renameColumn(dynamicColumn, 'changed')).read()).id);
  // @ts-expect-error Dynamically supplied fields cannot guarantee a column type.
  expectType<number>(first(await (await table.addColumns(dynamicFields)).read()).id);
  // @ts-expect-error A new snapshot without a schema check has generic rows.
  expectType<number>(first(await (await table.latest()).read()).id);

  expectType<number>(first(await (await table.atVersion(0n, { schema: layout })).read()).id);
  expectType<number>(first(await (await table.atTimestamp(new Date(), { schema: layout })).read()).id);
  expectType<number>(first(await (await openTable(storage, { schema: layout })).read()).id);
  expectType<number>(first(await (await openBrowserTable(storage, { schema: layout })).read()).id);
  expectType<number>(first(await (await openTable<{ id: number }>(storage)).read()).id);
  // @ts-expect-error A supplied schema determines the row type.
  await openTable<{ id: string }>(storage, { schema: layout });

  const identity = literalSchema({ type: 'struct', fields: [
    { name: 'id', type: 'long', nullable: false, metadata: {
      'delta.identity.start': 1, 'delta.identity.step': 1, 'delta.identity.allowExplicitInsert': false,
    } },
    { name: 'count', type: 'integer', nullable: false, metadata: { CURRENT_DEFAULT: '0' } },
  ] });
  const generated = await createTable(storage, identity, { rows: [{}, { id: DEFAULT }] });
  expectType<{ id: bigint; count: number }>(first(await generated.read()));
  // @ts-expect-error The table always generates this identity column.
  await generated.append([{ id: 1n }]);
  const withoutDefault = await generated.setColumnDefault('count', null);
  // @ts-expect-error Removing the default makes the insert field required.
  await withoutDefault.append([{}]);
  await withoutDefault.append([{ count: 2 }]);

  const replacement = s.struct({ status: s.string() });
  const overwritten = await table.overwrite([{ status: 'ready' }], { schema: replacement });
  expectType<string>(first(await overwritten.read()).status);
  // @ts-expect-error Schema replacement uses a single attempt.
  await table.overwrite([{ status: 'ready' }], { schema: replacement, retries: 1 });
  // @ts-expect-error Overwrite values must follow the replacement schema.
  await table.overwrite([{ id: 1, at: 0n }], { schema: replacement });

  const evolved = await table.append([{ id: 1, at: new Date(), score: 3 }], {
    sourceSchema: s.struct({ id: s.integer(), at: s.timestamp(), score: s.integer() }),
  });
  // @ts-expect-error Source schema evolution can change the table's row shape.
  expectType<number>(first(await evolved.read()).score);

  const samples = [{ label: 'first', at: new Date() }];
  const inferred = await createTable(storage, inferSchema(samples), { rows: samples });
  expectType<bigint>(first(await inferred.read()).at);
}


interface InterfaceRow {
  id: number;
}

export async function checkInterfaceRows(storage: DeltaStorage): Promise<void> {
  const table = await openTable<InterfaceRow>(storage);
  const browser = await openBrowserTable<InterfaceRow>(storage);
  expectType<InterfaceRow>(first(await table.read()));
  expectType<InterfaceRow>(first(await browser.read()));
  await table.append([{ id: 1 }]);
}
