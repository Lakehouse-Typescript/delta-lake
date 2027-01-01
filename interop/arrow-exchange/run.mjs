import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from 'iceberg-typescript/table';
import { scanArrow } from 'iceberg-typescript/arrow';
import { createTable, openTable } from 'delta-typescript';

const root = await mkdtemp(join(tmpdir(), 'delta-iceberg-arrow-'));
try {
  const icebergSchema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  };
  const deltaSchema = {
    type: 'struct',
    fields: [
      { name: 'id', type: 'long', nullable: false, metadata: {} },
      { name: 'label', type: 'string', nullable: true, metadata: {} },
    ],
  };
  const rows = [
    { id: 9_007_199_254_740_993n, label: 'east' },
    { id: 2n, label: null },
  ];
  const source = await (await LocalTable.create(join(root, 'iceberg'), icebergSchema, { formatVersion: 2 })).append(rows);
  const destination = await createTable(join(root, 'delta'), deltaSchema, { rows: [] });
  const copied = await destination.appendArrowBatches(scanArrow(source, { batchSize: 1 }));

  assert.deepEqual(await copied.read(), rows);

  const evolvedSource = await source.updateSchema((edit) =>
    edit.addColumn('region', 'string'));
  assert.equal(evolvedSource.schema.fields.at(-1)?.id, 3);
  const evolved = await evolvedSource.append([
    { id: 3n, label: 'west', region: 'eu' },
  ]);
  const evolvedDestination = await createTable(
    join(root, 'delta-evolved'), deltaSchema, { rows: [] },
  );
  const expandedDestination = await evolvedDestination.addColumns([
    { name: 'region', type: 'string', nullable: true, metadata: {} },
  ]);
  const evolvedCopy = await expandedDestination.appendArrowBatches(
    scanArrow(evolved, { batchSize: 1 }),
  );
  const copiedRows = await evolvedCopy.read();
  copiedRows.sort((left, right) => {
    if (left.id < right.id) {return -1;}
    if (left.id > right.id) {return 1;}
    return 0;
  });
  assert.deepEqual(copiedRows, [
    { id: 2n, label: null, region: null },
    { id: 3n, label: 'west', region: 'eu' },
    { id: 9_007_199_254_740_993n, label: 'east', region: null },
  ]);

  const renamedSource = await evolved.updateSchema((edit) =>
    edit.renameColumn('label', 'description').moveAfter('id', 'region'));
  assert.deepEqual(
    renamedSource.schema.fields.map(({ id, name }) => [id, name]),
    [[2, 'description'], [3, 'region'], [1, 'id']],
  );
  const renamedDestination = await createTable(
    join(root, 'delta-renamed'),
    {
      type: 'struct',
      fields: [
        { name: 'description', type: 'string', nullable: true, metadata: {} },
        { name: 'region', type: 'string', nullable: true, metadata: {} },
        { name: 'id', type: 'long', nullable: false, metadata: {} },
      ],
    },
    { rows: [] },
  );
  const renamedCopy = await renamedDestination.appendArrowBatches(
    scanArrow(renamedSource, { batchSize: 1 }),
  );
  const renamedRows = await renamedCopy.read();
  renamedRows.sort((left, right) => {
    if (left.id < right.id) {return -1;}
    if (left.id > right.id) {return 1;}
    return 0;
  });
  assert.deepEqual(renamedRows, [
    { description: null, region: null, id: 2n },
    { description: 'west', region: 'eu', id: 3n },
    {
      description: 'east', region: null, id: 9_007_199_254_740_993n,
    },
  ]);
  console.log('Iceberg Arrow exchange preserves values through schema evolution in Delta.');

  const preciseSchema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'instant', type: 'timestamptz_ns', required: false },
      { id: 2, name: 'wall', type: 'timestamp_ns', required: false },
      { id: 3, name: 'amount', type: 'decimal(38,9)', required: false },
    ],
  };
  const precise = await LocalTable.create(
    join(root, 'iceberg-v3'), preciseSchema, { formatVersion: 3 },
  );
  const amount = '-12345678901234567890123456789.123456789';
  const events = await precise.append([
    { instant: '1969-12-31T23:59:59.999999000Z', wall: '1970-01-01T00:00:00.000123000', amount },
    { instant: null, wall: null, amount: null },
  ], { format: 'parquet' });
  const sink = await createTable(join(root, 'delta-times'), {
    type: 'struct',
    fields: [
      { name: 'instant', type: 'timestamp', nullable: true, metadata: {} },
      { name: 'wall', type: 'timestamp_ntz', nullable: true, metadata: {} },
      { name: 'amount', type: 'decimal(38,9)', nullable: true, metadata: {} },
    ],
  }, { rows: [] });
  const exact = await sink.appendArrowBatches(scanArrow(events, { batchSize: 1 }));
  assert.deepEqual(await exact.read(), [
    { instant: -1n, wall: 123n, amount },
    { instant: null, wall: null, amount: null },
  ]);
  console.log('Iceberg v3 timestamps and decimal(38,9) values round-trip through Delta.');

  const finer = await events.append([
    { instant: '1970-01-01T00:00:00.000000001Z', wall: null, amount: null },
  ], { format: 'parquet' });
  await assert.rejects(
    exact.appendArrowBatches(scanArrow(finer, { batchSize: 1 })),
    /instant exceeds microsecond precision/,
  );
  assert.equal((await openTable(join(root, 'delta-times'))).version, exact.version);
} finally {
  await rm(root, { recursive: true, force: true });
}
