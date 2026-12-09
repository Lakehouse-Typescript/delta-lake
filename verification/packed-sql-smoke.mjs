import assert from 'node:assert/strict';
import { SqlSession } from 'iceberg-sql';
import { openTable } from 'delta-typescript';
import { deltaSource } from 'delta-typescript/sql';

const table = await openTable('./table');
const result = await new SqlSession()
  .register('events', deltaSource(table))
  .query('SELECT id FROM events');

assert.deepEqual(result.rows, [[9_007_199_254_740_993n]]);
