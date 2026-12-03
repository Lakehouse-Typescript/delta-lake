import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable } from '../dist/index.js';

const schema = {
  type: 'struct',
  fields: [{ name: 'id', type: 'integer', nullable: false, metadata: {} }],
};
const versionName = (version) => String(version).padStart(20, '0');

async function directory(t) {
  const path = await mkdtemp(join(tmpdir(), 'delta-transaction-versions-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return path;
}

async function setTransactionTimestamp(path, version, appId, lastUpdated) {
  const filename = join(path, '_delta_log', `${versionName(version)}.json`);
  const actions = (await readFile(filename, 'utf8')).trim()
    .split('\n').map(JSON.parse);
  const transaction = actions.find((action) => action.txn?.appId === appId);
  assert.ok(transaction, `missing transaction ${appId} at version ${version}`);
  if (lastUpdated === undefined) {
    delete transaction.txn.lastUpdated;
  } else {
    transaction.txn.lastUpdated = lastUpdated;
  }
  await writeFile(filename, `${actions.map(JSON.stringify).join('\n')}\n`);
}

test('enumerates active transaction versions by a non-empty prefix', async (t) => {
  const path = await directory(t);
  let table = await createTable(path, schema);
  table = await table.append([], {
    transaction: { appId: 'lakehouse-kafka/orders/group-a/0', version: 12n },
  });
  table = await table.append([], {
    transaction: { appId: 'lakehouse-kafka/orders/group-a/1', version: 31n },
  });
  table = await table.append([], {
    transaction: { appId: 'other-sink/orders/group-a/0', version: 99n },
  });

  const versions = table.transactionVersions('lakehouse-kafka/orders/');
  assert.deepEqual([...versions], [
    ['lakehouse-kafka/orders/group-a/0', 12n],
    ['lakehouse-kafka/orders/group-a/1', 31n],
  ]);
  versions.set('lakehouse-kafka/orders/group-a/0', 500n);
  assert.equal(table.transactionVersion('lakehouse-kafka/orders/group-a/0'), 12n);
  assert.equal(table.transactionVersions('other-sink/').get(
    'other-sink/orders/group-a/0'), 99n);
});

test('transaction version enumeration uses the table transaction-retention policy', async (t) => {
  const path = await directory(t);
  let table = await createTable(path, schema);
  table = await table.append([], {
    transaction: { appId: 'source/topic/0', version: 5n },
  });
  await setTransactionTimestamp(path, table.version, 'source/topic/0', 1);
  table = await openTable(path);
  table = await table.append([], {
    transaction: { appId: 'source/topic/1', version: 8n },
  });
  await setTransactionTimestamp(path, table.version, 'source/topic/1', undefined);
  table = await openTable(path);
  table = await table.setProperties({
    'delta.setTransactionRetentionDuration': 'interval 1 day',
  });

  assert.equal(table.transactionVersion('source/topic/0'), undefined);
  assert.equal(table.transactionVersion('source/topic/1'), 8n);
  assert.deepEqual([...table.transactionVersions('source/topic/')], [
    ['source/topic/1', 8n],
  ]);
});

test('requires a non-empty transaction app ID prefix', async (t) => {
  const path = await directory(t);
  const table = await createTable(path, schema);
  assert.throws(() => table.transactionVersions(''), {
    deltaCode: 'INVALID_ARGUMENT',
  });
  assert.throws(() => table.transactionVersions(undefined), {
    deltaCode: 'INVALID_ARGUMENT',
  });
});
