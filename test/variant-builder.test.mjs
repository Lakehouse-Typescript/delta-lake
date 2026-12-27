import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, FileStorage, openTable, s, VARIANT_NULL, variantScalarValue } from '../dist/index.js';
import * as browser from '../dist/browser.js';
import { tempDirectory } from './temp-directory.mjs';

test('Variant builders distinguish JSON null, SQL null and exact scalars across readers', async t => {
  const schema = s.struct({ id: s.integer(), payload: s.variant().nullable() });
  const storage = new FileStorage(await tempDirectory(t, 'delta-variant-builder-'));
  const amount = variantScalarValue({ type: 'decimal', unscaled: 1234n, scale: 2 });
  const rows = [
    { id: 1, payload: VARIANT_NULL }, { id: 2, payload: null },
    { id: 3, payload: { details: [amount, null, 'event'] } },
  ];
  const table = await createTable(storage, schema, { rows, variantShredding: true });
  await table.checkpoint();
  assert.equal(browser.VARIANT_NULL, VARIANT_NULL);
  for (const reader of [await openTable(storage, { schema }), await browser.openTable(storage, { schema })]) {
    assert.deepEqual(await reader.read(), rows);
    assert.deepEqual(await reader.read({ where: 'payload IS NULL' }), [rows[1]]);
  }
  assert.throws(() => s.map(s.variant(), s.string()), { deltaCode: 'INVALID_ARGUMENT' });
});
