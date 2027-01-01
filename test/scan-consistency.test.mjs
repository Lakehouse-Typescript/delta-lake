import assert from 'node:assert/strict';
import { test } from 'node:test';

import { openTable } from '../dist/browser.js';
import { createTable, FileStorage, s } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

async function readers(t) {
  const storage = new FileStorage(await tempDirectory(t, 'delta-scan-consistency-'));
  const table = await createTable(storage, s.struct({ id: s.integer() }), {
    rows: [{ id: 1 }, { id: 2 }], rowTracking: true,
  });
  return { table, browser: await openTable(storage) };
}

test('stops a buffered scan as soon as the consumer cancels', async t => {
  const { table, browser } = await readers(t);
  const selected = table.selectFiles(table.files().map(file => file.path));
  for (const reader of [table, browser, selected]) {
    for (const filtered of [false, true]) {
      const controller = new AbortController();
      const reason = new Error('stop after one row');
      let calls = 0;
      const where = filtered ? () => {calls++; return true;} : undefined;
      const scan = reader.scan({ signal: controller.signal, where });
      assert.deepEqual((await scan.next()).value, { id: 1 });
      controller.abort(reason);
      await assert.rejects(scan.next(), error => error === reason);
      assert.equal(calls, filtered ? 1 : 0);
    }
  }
});

test('honors cancellation from a filter even when it rejects the row', async t => {
  const { table, browser } = await readers(t);
  for (const reader of [table, browser]) {
    const controller = new AbortController();
    const reason = new Error('cancel inside filter');
    let calls = 0;
    const where = () => {calls++; controller.abort(reason); return false;};
    await assert.rejects(reader.read({ signal: controller.signal, where }), error => error === reason);
    assert.equal(calls, 1);
  }
});

test('checks cancellation when resuming full and partial columnar or Arrow batches', async t => {
  const { table } = await readers(t);
  for (const batchSize of [1, 3]) {
    for (const method of ['scanColumnar', 'scanArrow']) {
      const controller = new AbortController();
      const reason = new Error('stop after one batch');
      const scan = table[method]({ batchSize, signal: controller.signal });
      assert.equal((await scan.next()).done, false);
      controller.abort(reason);
      await assert.rejects(scan.next(), error => error === reason);
    }
  }
});

test('honors progress cancellation before returning a limited result or final batch', async t => {
  const { table, browser } = await readers(t);
  for (const read of [
    options => table.read(options),
    options => browser.read(options),
    options => table.readColumnar(options),
    options => table.scanColumnar({ ...options, where: () => true }).next(),
    options => table.scanArrow({ ...options, includeRowTracking: true }).next(),
  ]) {
    for (const onLastFile of [false, true]) {
      const controller = new AbortController();
      const reason = new Error('cancel from progress');
      const onProgress = event => {
        if (!onLastFile || event.filesProcessed === event.filesTotal) {controller.abort(reason);}
      };
      await assert.rejects(read({ signal: controller.signal, onProgress, limit: onLastFile ? undefined : 1 }),
        error => error === reason);
    }
  }
});

test('preserves mapped column names when a filter needs extra fields', async t => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-scan-names-'));
  const schema = s.struct({ id: s.integer(), ['__proto__']: s.string(), constructor: s.string() });
  const expected = { ['__proto__']: 'first', constructor: 'second' };
  const table = await createTable(storage, schema, { columnMapping: 'id', rows: [{ id: 1, ...expected }] });
  const browser = await openTable(storage);
  for (const where of [row => row.id === 1, 'id % 2 = 1']) {
    const options = { columns: Object.keys(expected), where };
    assert.deepEqual(await table.read(options), [expected]);
    assert.deepEqual(await browser.read(options), [expected]);
    assert.deepEqual((await table.readColumnar(options)).columns, { ['__proto__']: ['first'], constructor: ['second'] });
  }
});

test('runtime projections select the same fields in rows and column vectors', async t => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-projections-'));
  const schema = s.struct({ id: s.integer(), label: s.string().nullable(), at: s.long() });
  const source = { id: 1, label: null, at: 5n };
  const table = await createTable(storage, schema, { rows: [source], rowTracking: true });
  const browser = await openTable(storage, { schema });
  for (const columns of [['id'], ['label'], ['at', 'id'], []]) {
    const expected = Object.fromEntries(columns.map(name => [name, source[name]]));
    const options = { columns, where: row => row.id === 1 };
    for (const reader of [table, browser]) {
      assert.deepEqual(await reader.read(options), [expected]);
      assert.deepEqual(await Array.fromAsync(reader.scan(options)), [expected]);
    }
    for (const includeRowTracking of [false, true]) {
      const read = { ...options, includeRowTracking };
      const names = includeRowTracking ? [...columns, '_metadata'] : columns;
      const batches = await Array.fromAsync(table.scanColumnar(read));
      assert.equal(batches.length, 1);
      for (const batch of [await table.readColumnar(read), ...batches]) {
        assert.equal(batch.rowCount, 1);
        assert.deepEqual(Object.keys(batch.columns), names);
        for (const name of columns) {assert.equal(batch.columns[name][0], source[name]);}
        if (includeRowTracking) {assert.equal(typeof batch.columns._metadata[0].row_id, 'bigint');}
      }
    }
  }
});

test('validates filters and projections even for zero-row reads', async t => {
  const { table, browser } = await readers(t);
  for (const reader of [table, browser]) {
    await assert.rejects(reader.read({ columns: ['missing'], limit: 0 }), { deltaCode: 'INVALID_OPERATION' });
    await assert.rejects(reader.read({ where: 'missing = 1', limit: 0 }), { deltaCode: 'INVALID_ARGUMENT' });
  }
});

test('collects callback matches in batches and stops on the requested match', async t => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-collect-filter-'));
  const rows = Array.from({ length: 9300 }, (_, id) => ({ id, keep: id % 3 !== 0 }));
  const table = await createTable(storage, s.struct({ id: s.integer(), keep: s.boolean() }), {
    rows, maxRowsPerFile: 5000,
  });
  const browser = await openTable(storage);
  const limit = 5001;
  const expected = rows.filter(row => row.keep).slice(0, limit).map(({ id }) => ({ id }));
  const options = { columns: ['id'], limit };
  for (const where of [row => row.keep, 'id % 3 <> 0']) {
    const batches = await Array.fromAsync(table._scanBatches({ ...options, where }, true));
    assert.ok(batches.some(batch => batch.length > 1));
    assert.deepEqual(batches.flat(), expected);
    assert.deepEqual(await browser.read({ ...options, where }), expected);
    assert.deepEqual((await table.readColumnar({ ...options, where })).columns.id, Int32Array.from(expected, row => row.id));
  }
  for (const reader of [table, browser]) {
    let calls = 0;
    const where = row => {calls++; return row.keep;};
    assert.deepEqual(await reader.read({ ...options, where }), expected);
    assert.equal(calls, expected.at(-1).id + 1);
    calls = 0;
    const scan = reader.scan({ where });
    assert.deepEqual((await scan.next()).value, rows[1]);
    await scan.return();
    assert.equal(calls, 2);
  }
});

test('columnar and Arrow filters stop at consumer boundaries across files', async t => {
  const rows = Array.from({ length: 24 }, (_, id) => ({ id }));
  const table = await createTable(await tempDirectory(t, 'delta-demand-'), s.struct({ id: s.integer() }), {
    rows, maxRowsPerFile: 5,
  });
  for (const method of ['scanColumnar', 'scanArrow']) {
    let calls = 0;
    const where = row => {calls++; return row.id % 2 === 1;};
    const scan = table[method]({ where, batchSize: 4, limit: 9 });
    for (const expected of [[1, 3, 5, 7], [9, 11, 13, 15], [17]]) {
      const { value } = await scan.next();
      const ids = method === 'scanColumnar' ? Array.from(value.columns.id)
        : Array.from({ length: value.numRows }, (_, i) => value.getChild('id').get(i));
      assert.deepEqual(ids, expected);
      assert.equal(calls, expected.at(-1) + 1);
    }
    assert.equal((await scan.next()).done, true);
    assert.equal(calls, 18);
  }
});

test('progress can abort a collected read between matching rows', async t => {
  const { table, browser } = await readers(t);
  for (const [reader, method] of [[table, 'read'], [table, 'readColumnar'], [browser, 'read']]) {
    const controller = new AbortController();
    const reason = new Error('cancel on first match');
    const visited = [];
    await assert.rejects(reader[method]({
      where: row => {visited.push(row.id); return true;},
      signal: controller.signal,
      onProgress: () => controller.abort(reason),
    }), error => error === reason);
    assert.deepEqual(visited, [1]);
  }
});

test('unwraps nested Variant values for filters without exposing callback edits', async t => {
  const storage = new FileStorage(await tempDirectory(t, 'delta-nested-filter-'));
  const schema = s.struct({ id: s.integer(), details: s.struct({ payload: s.variant() }) });
  const rows = [{ id: 1, details: { payload: { tag: 'keep' } } }, { id: 2, details: { payload: { tag: 'drop' } } }];
  const table = await createTable(storage, schema, { rows });
  const where = row => {
    const match = row.details.payload.tag === 'keep';
    row.details.payload.tag = 'edited';
    return match;
  };
  for (const reader of [table, await openTable(storage)]) {
    assert.deepEqual(await reader.read({ where }), [rows[0]]);
    assert.deepEqual(await reader.read({ where, columns: ['id'] }), [{ id: 1 }]);
    assert.deepEqual(await Array.fromAsync(reader.scan({ where })), [rows[0]]);
  }
  assert.deepEqual((await table.readColumnar({ where })).columns.details, [rows[0].details]);
});
