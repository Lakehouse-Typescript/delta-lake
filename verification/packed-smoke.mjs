import assert from 'node:assert/strict';
import { createTable, openTable } from 'delta-typescript';

const schema = { type: 'struct', fields: [{ name: 'id', type: 'long', nullable: false, metadata: {} }] };
const table = await createTable('./table', schema);
const updated = await table.append([{ id: 9_007_199_254_740_993n }]);
await updated.checkpoint();
const reopened = await openTable('./table');
assert.equal(reopened.version, 1n);
assert.deepEqual(await reopened.read(), [{ id: 9_007_199_254_740_993n }]);
