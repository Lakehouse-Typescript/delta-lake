import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeActions, nextInCommitTimestamp, snapshotAfterCommit, versionAtTimestamp } from '../dist/log.js';

const encoder = new TextEncoder();
const metaData = {
  id: 'table', schemaString: JSON.stringify({ type: 'struct', fields: [] }),
  format: { provider: 'parquet', options: {} }, partitionColumns: [], configuration: {},
};
const add = (path, deletionVector) => ({ add: {
  path, size: 1, modificationTime: 1, dataChange: true, partitionValues: {}, ...(deletionVector ? { deletionVector } : {}),
} });

test('rejects malformed maps and validates replay feature dependencies', () => {
  for (const action of [
    { metaData: { ...metaData, configuration: { wrong: 1 } } },
    { metaData: { ...metaData, format: { provider: 'parquet', options: { compression: 1 } } } },
    { add: { path: 'data.parquet', size: 1, dataChange: true, partitionValues: {}, tags: { x: null } } },
    { remove: { path: 'data.parquet', dataChange: true, partitionValues: { p: 1 } } },
    { cdc: { path: 'cdc.parquet', size: 1, dataChange: false, partitionValues: { p: false } } },
    { domainMetadata: { domain: 'domain', configuration: '{}', removed: 'yes' } },
  ]) {assert.throws(() => decodeActions(encoder.encode(`${JSON.stringify(action)}\n`), 'invalid.json'), /Invalid Delta action/);}

  const protocol = { minReaderVersion: 1, minWriterVersion: 1 };
  assert.throws(() => snapshotAfterCommit(0n, [{ metaData }]), /has no protocol or metadata action/);
  assert.throws(() => snapshotAfterCommit(0n, [{ protocol: { minReaderVersion: 1, minWriterVersion: 7,
    writerFeatures: ['rowTracking'] } }, { metaData }]), /rowTracking requires the domainMetadata/);
  assert.throws(() => snapshotAfterCommit(0n, [{ protocol }, { metaData }, {
    domainMetadata: { domain: 'custom', configuration: '{}' },
  }]), /domain metadata requires the domainMetadata/);
  assert.throws(() => snapshotAfterCommit(0n, [{ protocol: { minReaderVersion: 1, minWriterVersion: 7,
    writerFeatures: ['catalogOwned'] } }, { metaData }]), /A catalog is required/);
  assert.throws(() => snapshotAfterCommit(0n, [{ protocol }, { metaData }, add('file.parquet', {
    storageType: 'i', pathOrInlineDv: 'data', sizeInBytes: 1, cardinality: 1,
  })]), /without the required reader feature/);

  const dvProtocol = { minReaderVersion: 3, minWriterVersion: 7,
    readerFeatures: ['deletionVectors'], writerFeatures: ['deletionVectors'] };
  assert.throws(() => snapshotAfterCommit(0n, [{ protocol: dvProtocol }, { metaData },
    add('file.parquet', { storageType: 'i', pathOrInlineDv: 'one', sizeInBytes: 1, cardinality: 1 }),
    add('file.parquet', { storageType: 'i', pathOrInlineDv: 'two', sizeInBytes: 1, cardinality: 1 }),
  ]), /Multiple active Delta file actions/);
});

test('limits recent commit retention and rejects an out-of-range commit clock', async () => {
  let state = snapshotAfterCommit(0n, [{ protocol: { minReaderVersion: 1, minWriterVersion: 1 } }, { metaData }]);
  for (let version = 1n; version <= 130n; version++) {
    state = snapshotAfterCommit(version, [{ commitInfo: { timestamp: Number(version) } }], state);
  }
  assert.equal(state.recentCommits.size, 128);
  assert.equal(state.recentCommits.has(0n), false);
  assert.equal(state.recentCommits.has(130n), true);

  const originalNow = Date.now;
  Date.now = () => Number.MAX_SAFE_INTEGER + 1;
  try {
    await assert.rejects(nextInCommitTimestamp({ stat: async () => ({ size: 1, modifiedAt: 1 }) }, state), /timestamp is out of range/);
  } finally {
    Date.now = originalNow;
  }
});

test('resolves timestamp travel from listed commit times without reading commit contents', async () => {
  const index = {
    commits: new Map([[0n, '0.json'], [1n, '1.json'], [2n, '2.json']]),
    modificationTimes: new Map([[0n, 1_000], [1n, 2_000], [2n, 3_000]]),
    checkpoints: [], latest: 2n,
  };
  const state = {
    protocol: { minReaderVersion: 1, minWriterVersion: 1 },
    metadata: { configuration: {} },
  };
  let reads = 0;
  const storage = { async read() { reads++; throw new Error('commit contents should not be read'); } };

  assert.equal(await versionAtTimestamp(storage, index, 2_500, state), 1n);
  assert.equal(reads, 0);
});
