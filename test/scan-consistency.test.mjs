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

test('validates filters and projections even for zero-row reads', async t => {
  const { table, browser } = await readers(t);
  for (const reader of [table, browser]) {
    await assert.rejects(reader.read({ columns: ['missing'], limit: 0 }), { deltaCode: 'INVALID_OPERATION' });
    await assert.rejects(reader.read({ where: 'missing = 1', limit: 0 }), { deltaCode: 'INVALID_ARGUMENT' });
  }
});
