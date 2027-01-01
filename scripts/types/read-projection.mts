import type {
  ChangeType, ColumnarReadResult, ColumnarScanOptions, DeltaTable, ReadOptions,
  RowTrackingMetadata, RowWithTracking,
} from '../../src/index.js';
import type { BrowserDeltaTable, BrowserReadOptions } from '../../src/browser.js';

type Event = { id: number; label: string | null; at: bigint };
type Choice = 'id' | 'label';

function first<Value>(rows: readonly Value[]): Value {
  const [row] = rows;
  if (row === undefined) {throw new Error('Expected a row');}
  return row;
}

function expectType<Value>(_value: Value): void {}

export async function projections(
  table: DeltaTable<Event>, browser: BrowserDeltaTable<Event>,
  name: Choice, names: readonly Choice[], track: boolean,
  options: ReadOptions<Event>, webOptions: BrowserReadOptions<Event>,
  batchOptions: ColumnarScanOptions<Event>,
): Promise<void> {
  const full = await table.read({ limit: 1 });
  expectType<Event[]>(full);
  expectType<Event[]>(await browser.read());
  expectType<ColumnarReadResult<Event>>(await table.readColumnar());
  const literal = first(await table.read({ columns: ['id'], where: row => row.at > 0n }));
  expectType<number>(literal.id);
  // @ts-expect-error Filter inputs contain more fields than a projected row.
  void literal.at;
  // @ts-expect-error A literal selection checks every column name.
  await table.read({ columns: ['missing'] });
  // @ts-expect-error Browser readers check names too.
  browser.scan({ columns: ['missing'] });

  const tracked = await table.read<readonly ['id']>({ columns: ['id'], includeRowTracking: true });
  expectType<RowWithTracking<Pick<Event, 'id'>>[]>(tracked);
  const vectors = await table.readColumnar<['at']>({ columns: ['at'] });
  expectType<ArrayLike<bigint>>(vectors.columns.at);
  // @ts-expect-error Only the projected vector is returned.
  void vectors.columns.label;
  const empty = await table.readColumnar({ columns: [], includeRowTracking: true });
  expectType<ArrayLike<RowTrackingMetadata>>(empty.columns._metadata);
  // @ts-expect-error Row tracking can be the only returned column.
  void empty.columns.id;

  const mixed = first(await table.read({ columns: [name, 'at'], includeRowTracking: track }));
  expectType<bigint>(mixed.at);
  expectType<typeof mixed>({ at: 0n });
  expectType<number | undefined>(mixed.id);
  expectType<string | null | undefined>(mixed.label);
  expectType<RowTrackingMetadata | undefined>(mixed._metadata);
  // @ts-expect-error A runtime-selected field may be absent.
  expectType<number>(mixed.id);
  // @ts-expect-error Dynamic tracking requires a presence check.
  expectType<RowTrackingMetadata>(mixed._metadata);
  const span = first(await browser.read({ columns: ['at', ...names] }));
  expectType<bigint>(span.at);
  // @ts-expect-error The variable part of the list may be empty.
  expectType<number>(span.id);
  const suffix = await table.readColumnar({ columns: [...names, 'at'] });
  expectType<ArrayLike<bigint>>(suffix.columns.at);
  // @ts-expect-error The variable part can precede a fixed selection.
  expectType<ArrayLike<number>>(suffix.columns.id);

  const choice: readonly ['id'] | readonly ['label'] = track ? ['id'] : ['label'];
  const conditional = first(await table.read({ columns: choice }));
  if ('id' in conditional) {
    expectType<number>(conditional.id);
  } else {
    expectType<string | null>(conditional.label);
  }
  // @ts-expect-error Only one projection runs per call.
  expectType<Pick<Event, Choice>>(conditional);
  for await (const row of browser.scan({ columns: [name] })) {
    // @ts-expect-error One name can select either field.
    expectType<string | null>(row.label);
  }
  for await (const row of table.scan({ columns: names, includeRowTracking: true })) {
    expectType<bigint>(row._metadata.row_id);
    // @ts-expect-error A dynamic array does not guarantee either field.
    expectType<number>(row.id);
  }
  for await (const batch of table.scanColumnar({ columns: [name, 'at'], includeRowTracking: true })) {
    expectType<ArrayLike<bigint>>(batch.columns.at);
    expectType<ArrayLike<RowTrackingMetadata>>(batch.columns._metadata);
    expectType<ArrayLike<string | null> | undefined>(batch.columns.label);
    // @ts-expect-error The vector itself can be absent.
    expectType<ArrayLike<number>>(batch.columns.id);
  }
  const collected = await table.readColumnar({ columns: names, includeRowTracking: track });
  expectType<ArrayLike<RowTrackingMetadata> | undefined>(collected.columns._metadata);
  expectType<typeof collected.columns>({});
  // @ts-expect-error A runtime array can omit this vector.
  void collected.columns.id.length;
  // @ts-expect-error An optional column vector is still readonly.
  collected.columns.id = [1];

  // An annotated configuration can supply a projection at runtime.
  // @ts-expect-error A broad read configuration can omit id.
  expectType<Event[]>(await table.read(options));
  // @ts-expect-error A broad browser configuration can omit id.
  expectType<Event[]>(await browser.read(webOptions));
  for await (const batch of table.scanColumnar(batchOptions)) {
    // @ts-expect-error A broad columnar configuration can omit at.
    expectType<ArrayLike<bigint>>(batch.columns.at);
  }
  const precise = { columns: ['id'] } satisfies ReadOptions<Event, readonly ['id']>;
  expectType<Pick<Event, 'id'>[]>(await table.read(precise));

  for await (const change of table.changesSince(1n)) {
    expectType<ChangeType>(change._change_type);
    expectType<bigint>(change._commit_version);
    expectType<Date>(change._commit_timestamp);
    // @ts-expect-error Historical commits can have a different schema.
    expectType<number>(change.id);
  }
}
