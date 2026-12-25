import assert from 'node:assert/strict';
import { test } from 'node:test';
import { flatColumnNormalizer, flatRowNormalizer } from '../dist/flat-row-normalizer.js';
import { createTable } from '../dist/index.js';
import { tempDirectory } from './temp-directory.mjs';

const layout = (name) => ({
  type: 'struct',
  fields: [{ name, type: 'integer', nullable: false, metadata: {} }],
});

test('uses a safe row fallback when dynamic code is unavailable and bounds generated plans', () => {
  const schema = layout('cspColumn');
  const OriginalFunction = globalThis.Function;
  let fallback;
  try {
    globalThis.Function = function () { throw new EvalError('dynamic code is disabled'); };
    fallback = flatRowNormalizer(schema);
  } finally {
    globalThis.Function = OriginalFunction;
  }
  const values = [];
  class Record { cspColumn = 7; }
  fallback(new Record(), values);
  assert.deepEqual(values, [7]);

  for (let index = 0; index < 132; index++) {
    const name = `column_${index}`;
    const normalize = flatRowNormalizer(layout(name));
    const row = [];
    normalize({ [name]: index }, row);
    assert.deepEqual(row, [index]);

    const bind = flatColumnNormalizer(layout(name));
    const column = [];
    bind([column])({ [name]: index }, 0);
    assert.deepEqual(column, [index]);
  }
});

test('append accepts class instances across the flat writer threshold', async (t) => {
  class Order {
    constructor(id) { this.id = id; }
  }
  for (const size of [255, 256, 257]) {
    const table = await createTable(await tempDirectory(t, 'delta-orders-'), layout('id'));
    const orders = Array.from({ length: size }, (_, id) => new Order(id));
    const written = await table.append(orders);
    assert.deepEqual(await written.read(), orders.map(({ id }) => ({ id })));
  }
});
