import assert from 'node:assert/strict';
import test from 'node:test';
import { createTable, FileStorage, openTable } from '../dist/index.js';
import { writableDeltaSource } from '../dist/sql.js';
import { tempDirectory } from './temp-directory.mjs';

const schema = { type: 'struct', fields: ['id', 'amount'].map(name => ({
  name, type: 'integer', nullable: false, metadata: {},
})) };
async function* rows(...values) { yield* values; }
async function read(source) {
  const values = [];
  for await (const batch of source.scan({columns: source.columns})) {
    for (let i = 0; i < batch.rowCount; i++) {values.push(batch.vectors.map(v => v.get(i)));}
  }
  return values.sort((a, b) => a[0] - b[0]);
}

test('SQL streams borrowed columns, serializes writes and keeps historical statements pinned', async t => {
  const path = await tempDirectory(t, 'delta-sql-write-');
  const source = writableDeltaSource(await createTable(path, schema));
  const columns = source.columns;
  const before = source.snapshotForStatement();
  const [first, second] = await Promise.all([
    source.append({ columns, rows: { [Symbol.asyncIterator]() {assert.fail('row fallback');} },
      columnBatches: async function* () {
        yield {rowCount: 2, vectors: [{get: i => i + 1}, {get: i => i + 10}]};
      } }),
    source.append({ columns: [...columns].reverse(), rows: rows([12, 3]) }),
  ]);
  assert.deepEqual([first.rowsWritten, second.rowsWritten], [2n, 1n]);
  assert.deepEqual(await read(before), []);
  assert.deepEqual(await read(source), [[1, 10], [2, 11], [3, 12]]);
  assert.deepEqual(await read(source.atSnapshot({snapshotId: 1n})), [[1, 10], [2, 11]]);
  await assert.rejects(source.replacePartitions({columns, rows: rows([90, 99])}), /full table/);
  await source.replacePartitions({columns, rows: rows(), overwriteByRowFilter: true});
  assert.deepEqual(await read(source), []);
  assert.equal((await openTable(path)).version, 3n);
});

test('SQL mutations preserve native change rows and reject ambiguous merges atomically', async t => {
  const path = await tempDirectory(t, 'delta-sql-mutate-');
  const source = writableDeltaSource(await createTable(path, schema, {
    rows: [{id: 1, amount: 0}, {id: 2, amount: 12}], changeDataFeed: true, rowTracking: true,
  }));
  const update = await source.mutate({ type: 'update', where: {op: 'eq', column: ['id'], value: 1},
    update: ([, amount]) => ({amount: amount + 10}) });
  assert.equal(update.rowsAffected, 1n);
  const merge = {
    type: 'merge', keys: [{column: 'id', evaluate: row => row[0], sourceType: 'integer'}],
    onMatch: (left, right) => left[0] === right[0],
    matched: (_, [, amount]) => ({type: 'update', values: {amount}}),
    byTarget: ([id, amount]) => ({id, amount}),
  };
  await assert.rejects(source.mutate({...merge, rows: rows([1, 3], [1, 4])}), /multiple source/);
  assert.equal((await openTable(path)).version, 1n);
  const result = await source.mutate({...merge, rows: rows([1, 42], [3, 4])});
  assert.equal(result.rowsAffected, 2n);
  await source.mutate({type: 'delete', where: {op: 'runtime', evaluate: ([id]) => id === 2}});
  assert.deepEqual(await read(source), [[1, 42], [3, 4]]);
  const table = await openTable(path);
  const changes = await Array.fromAsync(table.changes(2, 2));
  assert.deepEqual(changes.map(r => r._change_type).sort(), ['insert', 'update_postimage', 'update_preimage']);
});

test('SQL MERGE indexes mixed integer keys and prunes only when unmatched targets are irrelevant', async t => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-sql-merge-'), {syncWrites: false});
  const table = await createTable(storage, schema, {
    rows: [1, 2, 3].map(id => ({id, amount: 0})), maxRowsPerFile: 1,
  });
  const source = writableDeltaSource(table);
  const scanned = new Set();
  const readFile = storage.read.bind(storage);
  storage.read = async (key, ...args) => {
    if (key.endsWith('.parquet')) {scanned.add(key);}
    return readFile(key, ...args);
  };
  let pairs = 0;
  const merge = {
    type: 'merge', keys: [{column: 'id', evaluate: row => row[0], sourceType: 'bigint'}],
    onMatch: ([id], [key]) => {pairs++; return BigInt(id) === key;},
    matched: (_, [, amount]) => ({type: 'update', values: {amount}}),
  };
  const result = await source.mutate({
    ...merge, rows: rows([2n, 42], [9007199254740993n, 7]),
    byTarget: ([, amount]) => ({id: 4, amount}),
  });
  assert.equal(pairs, 1);
  assert.equal(scanned.size, 1);
  assert.equal(result.rowsAffected, 2n);
  assert.deepEqual(await read(source), [[1, 0], [2, 42], [3, 0], [4, 7]]);
  await source.mutate({...merge, rows: rows([2n, 9]), bySource: () => ({type: 'delete'})});
  assert.deepEqual(await read(source), [[2, 9]]);
  await source.mutate({...merge, rows: rows(), bySource: () => ({type: 'delete'})});
  assert.deepEqual(await read(source), []);
});

test('SQL MERGE skips ordinary null keys and preserves null-safe equality', async t => {
  const nullable = {type: 'struct', fields: [{...schema.fields[0], type: 'long', nullable: true}, schema.fields[1]]};
  const path = await tempDirectory(t, 'delta-sql-null-keys-');
  const source = writableDeltaSource(await createTable(path, nullable, {
    rows: [{id: null, amount: 0}, {id: 7n, amount: 0}],
  }));
  for (const nullsMatch of [false, true]) {
    let pairs = 0;
    const result = await source.mutate({
      type: 'merge', rows: rows([null, 1], [7, 2]),
      keys: [{column: 'id', evaluate: row => row[0], sourceType: 'integer', nullsMatch}],
      onMatch: ([id], [key]) => {
        pairs++;
        return key === null ? nullsMatch && id === null : BigInt(key) === id;
      },
      matched: (_, [, amount]) => ({type: 'update', values: {amount}}),
    });
    assert.equal(pairs, nullsMatch ? 2 : 1);
    assert.equal(result.rowsAffected, BigInt(pairs));
    const table = await openTable(path);
    assert.deepEqual(await table.read({where: 'id IS NULL'}), [{id: null, amount: Number(nullsMatch)}]);
    assert.deepEqual(await table.read({where: 'id = 7'}), [{id: 7n, amount: 2}]);
  }
});

test('validates empty SQL sources and advertises generated columns', async t => {
  const path = await tempDirectory(t, 'delta-sql-generated-');
  const generated = {type: 'struct', fields: [schema.fields[0], {
    ...schema.fields[1], metadata: {'delta.generationExpression': 'id * 10'},
  }]};
  const source = writableDeltaSource(await createTable(path, generated));
  assert.equal(source.columns[1].hasWriteDefault, true);
  const columns = source.columns.slice(0, 1);
  await assert.rejects(source.append({columns, rows: rows(), sourceColumns: [{type: 'string'}]}), /Incompatible/);
  await source.append({columns, rows: rows([2]), sourceColumns: [{type: 'integer'}]});
  assert.deepEqual(await read(source), [[2, 20]]);
});

test('SQL refreshes after a conflict without replaying the failed mutation', async t => {
  const path = await tempDirectory(t, 'delta-sql-conflict-');
  const table = await createTable(path, schema, {rows: [{id: 1, amount: 10}]});
  const source = writableDeltaSource(table);
  const pinned = source.snapshotForStatement();
  await table.append([{id: 2, amount: 20}]);
  const update = () => source.mutate({type: 'update', where: {op: 'eq', column: ['id'], value: 1},
    update: ([, amount]) => ({amount: amount + 1})});
  await assert.rejects(update(), {deltaCode: 'COMMIT_CONFLICT'});
  assert.deepEqual(await read(source), [[1, 10], [2, 20]]);
  assert.equal((await update()).rowsAffected, 1n);
  assert.deepEqual(await read(source), [[1, 11], [2, 20]]);
  assert.deepEqual(await read(pinned), [[1, 10]]);
});

test('SQL time travel projects added columns as null and follows mapped renames', async t => {
  const path = await tempDirectory(t, 'delta-sql-evolution-');
  const original = await createTable(path, schema, {columnMapping: 'name', rows: [{id: 1, amount: 10}]});
  const renamed = await original.renameColumn('amount', 'price');
  const evolved = await renamed.addColumns([{name: 'amount', type: 'integer', nullable: true, metadata: {}}]);
  const source = writableDeltaSource(evolved).snapshotForStatement().atSnapshot({snapshotId: 0n});
  assert.deepEqual(await read(source), [[1, 10, null]]);
  const batches = await Array.fromAsync(source.scan({columns: [{name: 'amount'}]}));
  assert.equal(batches[0].vectors[0].get(0), null);
  assert.throws(() => batches[0].vectors[0].get(1), /out of range/);
});

test('SQL time travel keeps nullable projections across an unmapped schema addition', async t => {
  const path = await tempDirectory(t, 'delta-sql-added-');
  const original = await createTable(path, schema, {rows: [{id: 1, amount: 10}]});
  const evolved = await original.addColumns([{name: 'note', type: 'string', nullable: true, metadata: {}}]);
  const source = writableDeltaSource(evolved).atSnapshot({snapshotId: 0n});
  assert.deepEqual(await read(source), [[1, 10, null]]);
});
