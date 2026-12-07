import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  captureSnapshotIdentity, commitTimestamp, decodeActions, encodeCommit, listLog, nextInCommitTimestamp,
  loadLatestSnapshot, loadSnapshot, publish, replayChangeCommits, snapshotAfterCommit, transactionExpired,
  transactionRetentionCutoff, versionAtTimestamp,
} from '../dist/log.js';
import { action as normalizeAction } from '../dist/log-actions.js';

const encoder = new TextEncoder();
const name = (version) => `${String(version).padStart(20, '0')}.json`;
const path = (version) => `_delta_log/${name(version)}`;

function committedLog(entries, options = {}) {
  const files = new Map();
  const commits = new Map();
  const modificationTimes = new Map();
  for (const { version, timestamp, inCommitTimestamp, modifiedAt } of entries) {
    const actions = [{ commitInfo: { timestamp, ...(inCommitTimestamp === undefined ? {} : { inCommitTimestamp }) } }];
    files.set(path(version), encodeCommit(version, actions)[1]);
    commits.set(version, name(version));
    if (modifiedAt !== undefined) {modificationTimes.set(version, modifiedAt);}
  }
  const storage = {
    async read(key) {
      const bytes = files.get(key);
      if (!bytes) {throw Object.assign(new Error(`missing ${key}`), { code: 'ENOENT' });}
      return bytes;
    },
    async stat() { return options.stat; },
    async list() { return options.entries ?? []; },
  };
  return {
    files,
    storage,
    index: { commits, modificationTimes, checkpoints: [], latest: options.latest ?? entries.at(-1)?.version },
  };
}

const clockState = (version = '0', timestamp = '100') => ({
  protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['inCommitTimestamp'] },
  metadata: { configuration: {
    'delta.enableInCommitTimestamps': 'true',
    'delta.inCommitTimestampEnablementVersion': version,
    'delta.inCommitTimestampEnablementTimestamp': timestamp,
  } },
});

test('decodes, normalizes, and rejects malformed log actions', () => {
  const rows = [
    { metaData: { id: 'table', description: 'coverage case', createdTime: 7, schemaString: '{"type":"struct","fields":[]}',
      format: { provider: 'parquet', options: { compression: 'snappy' } }, partitionColumns: [], configuration: { owner: 'test' } } },
    { add: { path: 'part.parquet', size: 1, modificationTime: 1, dataChange: true, partitionValues: { p: null }, tags: { source: 'test' } } },
    { remove: { path: 'old.parquet', dataChange: true, partitionValues: { p: null } } },
    { domainMetadata: { domain: 'custom', configuration: '{}', removed: false } },
    { cdc: { path: 'cdc.parquet', size: 1, dataChange: true, partitionValues: { p: null } } },
    { futureAction: { enabled: true } },
  ];
  const decoded = decodeActions(encoder.encode(`${rows.map(JSON.stringify).join('\n')}\n  \n`), 'commit.json');
  assert.equal(decoded.length, rows.length);
  assert.deepEqual([decoded[0].metaData.description, decoded[0].metaData.createdTime], ['coverage case', 7]);
  assert.deepEqual(decoded[1].add.partitionValues, { p: null });
  assert.equal(decoded[2].remove.deletionTimestamp, undefined);
  assert.deepEqual(decoded.at(-1), rows.at(-1));
  assert.throws(() => decodeActions(encoder.encode('{broken}\n'), 'bad.json'), /bad\.json at line 1/);
  assert.throws(() => decodeActions(encoder.encode('{"one":1,"two":2}'), 'bad.json'),
    (error) => /Expected one Delta action/.test(error.cause?.message));
  assert.throws(() => decodeActions(encoder.encode(JSON.stringify({ add: { path: 'p', size: '1', dataChange: true } })), 'bad.json'),
    (error) => /Invalid Delta add action/.test(error.cause?.message));
  assert.throws(() => decodeActions(encoder.encode(JSON.stringify({ domainMetadata: { domain: '', configuration: '{}' } })), 'bad.json'),
    (error) => /Invalid Delta domain metadata action/.test(error.cause?.message));
  assert.throws(() => decodeActions(encoder.encode(JSON.stringify({ metaData: {
    id: 'table', schemaString: '{}', format: { provider: 'parquet', options: {} }, partitionColumns: [], configuration: { owner: 1 },
  } })), 'bad.json'), (error) => /Invalid Delta string map/.test(error.cause?.message));
  assert.throws(() => decodeActions(encoder.encode(JSON.stringify({ metaData: {
    id: 'table', schemaString: '{}', format: { provider: 'parquet', options: {} }, partitionColumns: [1], configuration: {},
  } })), 'bad.json'), (error) => /Invalid Delta metadata action/.test(error.cause?.message));
  const arrayMap = decodeActions(encoder.encode(JSON.stringify({ metaData: {
    id: 'table', schemaString: '{"type":"struct","fields":[]}', format: { provider: 'parquet', options: {} },
    partitionColumns: [], configuration: [{ key: 'owner', value: 'test' }],
  } })), 'mapped.json');
  assert.deepEqual(arrayMap[0].metaData.configuration, { owner: 'test' });

  assert.throws(() => normalizeAction(null), /Invalid Delta log row/);
  assert.deepEqual(normalizeAction({ remove: {
    path: 'part.parquet', dataChange: true, partitionValues: { region: null },
  } }).remove.partitionValues, { region: null });
  assert.throws(() => normalizeAction({ add: {
    path: 'part.parquet', size: 1, modificationTime: 1, dataChange: true, partitionValues: {}, tags: { owner: 1 },
  } }), /Invalid Delta add action/);
});

test('normalizes nullable action fields and optional metadata maps', () => {
  assert.deepEqual(normalizeAction({ protocol: {
    minReaderVersion: 1, minWriterVersion: 2, readerFeatures: null, writerFeatures: null,
  } }), { protocol: { minReaderVersion: 1, minWriterVersion: 2 } });
  assert.deepEqual(normalizeAction({ metaData: {
    id: 'table', schemaString: '{}', format: { provider: 'parquet', options: null },
    partitionColumns: [], configuration: null, name: null, description: null, createdTime: null,
  } }), { metaData: {
    id: 'table', schemaString: '{}', format: { provider: 'parquet', options: {} },
    partitionColumns: [], configuration: {},
  } });
  assert.deepEqual(normalizeAction({ add: {
    path: 'part.parquet', size: 1, modificationTime: 1, dataChange: true,
    partitionValues: null, stats: null, baseRowId: null, defaultRowCommitVersion: null,
    clusteringProvider: null, deletionVector: null, stats_parsed: null, tags: null,
  } }), { add: {
    path: 'part.parquet', size: 1, modificationTime: 1, dataChange: true, partitionValues: {},
  } });
  assert.deepEqual(normalizeAction({ remove: {
    path: 'part.parquet', dataChange: true, deletionTimestamp: null, size: null,
    partitionValues: null, baseRowId: null, defaultRowCommitVersion: null,
    deletionVector: null, tags: null, extendedFileMetadata: null, stats: null,
  } }), { remove: { path: 'part.parquet', dataChange: true } });
  assert.deepEqual(normalizeAction({ cdc: {
    path: 'change.parquet', dataChange: true, size: 1, partitionValues: null,
  } }), { cdc: { path: 'change.parquet', dataChange: true, size: 1, partitionValues: {} } });
  assert.deepEqual(normalizeAction({ domainMetadata: { domain: 'custom', configuration: '{}', removed: null } }),
    { domainMetadata: { domain: 'custom', configuration: '{}' } });
  assert.deepEqual(normalizeAction({ txn: { appId: 'app', version: 1, lastUpdated: null } }),
    { txn: { appId: 'app', version: 1 } });
  assert.deepEqual(normalizeAction({ txn: { appId: 'app', version: 1, lastUpdated: 2 } }),
    { txn: { appId: 'app', version: 1, lastUpdated: 2 } });
});

test('lists only valid in-range commit names and uses incremental listing when available', async () => {
  const calls = [];
  const entries = [
    { name: name(1), modifiedAt: 10 },
    { name: name(2) },
    { name: 'not-a-commit.json' },
    { name: '9223372036854775808.json', modifiedAt: 20 },
  ];
  const storage = {
    async list(directory) { calls.push(['list', directory]); return entries; },
    async listFrom(directory, first) { calls.push(['listFrom', directory, first]); return entries.slice(1); },
  };
  const full = await listLog(storage);
  assert.equal(full.latest, 2n);
  assert.deepEqual([...full.commits.keys()], [1n, 2n]);
  assert.deepEqual([...full.modificationTimes], [[1n, 10]]);
  const tail = await listLog(storage, 2n);
  assert.equal(tail.latest, 2n);
  assert.deepEqual(calls, [['list', '_delta_log'], ['listFrom', '_delta_log', String(2).padStart(20, '0')]]);
});

test('replays valid commits and rejects malformed action combinations and transactions', () => {
  const protocol = { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['domainMetadata'] };
  const metaData = { id: 'table', schemaString: '{"type":"struct","fields":[]}',
    format: { provider: 'parquet', options: {} }, partitionColumns: [], configuration: {} };
  const state = snapshotAfterCommit(0n, [
    { protocol }, { metaData }, { add: { path: 'part.parquet', size: 1, modificationTime: 1, dataChange: true, partitionValues: {} } },
    { txn: { appId: 'app', version: 4 } }, { domainMetadata: { domain: 'x', configuration: '{}' } },
  ]);
  assert.equal(state.active.size, 1);
  assert.equal(state.transactions.get('app').version, 4n);
  assert.equal(state.domainMetadata.get('x').removed, false);
  const removed = snapshotAfterCommit(1n, [{ remove: { path: 'part.parquet', dataChange: true } }], state);
  assert.equal(removed.active.size, 0);
  assert.equal(removed.removed.size, 1);
  const cleared = snapshotAfterCommit(2n, [{ domainMetadata: { domain: 'x', configuration: '{}', removed: true } }], removed);
  assert.equal(cleared.domainMetadata.has('x'), false);
  assert.throws(() => snapshotAfterCommit(0n, [{ protocol, metaData }]), /Multiple actions in one Delta log row/);
  assert.throws(() => snapshotAfterCommit(0n, [{ txn: { appId: 2, version: 0 } }]), /Invalid Delta transaction identifier/);
  assert.throws(() => snapshotAfterCommit(0n, [{ txn: { appId: 'app', version: 1.5 } }]), /Invalid Delta transaction version/);
  assert.throws(() => snapshotAfterCommit(0n, [{ txn: { appId: 'app', version: 9_223_372_036_854_775_808n } }]), /Invalid Delta transaction version/);
});

test('handles read-only publication and best-effort snapshot identity capture', async () => {
  const state = snapshotAfterCommit(0n, [
    { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
    { metaData: { id: 'table', schemaString: '{"type":"struct","fields":[]}',
      format: { provider: 'parquet', options: {} }, partitionColumns: [], configuration: {} } },
  ]);
  assert.strictEqual(await captureSnapshotIdentity({ async directoryIdentity() { throw new Error('identity unavailable'); } }, state), state);
  await assert.rejects(publish({}, 0n, []), /storage is read-only/);
  await assert.rejects(loadSnapshot({}, { latest: 0n, commits: new Map([[0n, name(0)]]), checkpoints: [] }, 1n), /unavailable/);
  await assert.rejects(Array.fromAsync(replayChangeCommits({}, { commits: new Map(), checkpoints: [] }, 0n, 0n)), /Change data.*unavailable/);

  const actions = [
    { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
    { metaData: { id: 'table', schemaString: '{"type":"struct","fields":[]}',
      format: { provider: 'parquet', options: {} }, partitionColumns: [], configuration: {} } },
    { commitInfo: { timestamp: 10 } },
  ];
  const bytes = encodeCommit(0n, actions)[1];
  const onlyFirstCommit = { commits: new Map([[0n, name(0)]]), checkpoints: [] };
  const logStorage = { async read() { return bytes; } };
  await assert.rejects(Array.fromAsync(replayChangeCommits(logStorage, onlyFirstCommit, 0n, 1n)), /Change data.*unavailable/);

  await assert.rejects(loadSnapshot({}, { latest: 0n, commits: new Map(), checkpoints: [] }), /cannot be reconstructed/);

  const snapshotActions = [
    { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
    { metaData: { id: 'table', schemaString: '{"type":"struct","fields":[]}',
      format: { provider: 'parquet', options: {} }, partitionColumns: [], configuration: {} } },
  ];
  const base = snapshotAfterCommit(0n, snapshotActions);
  const sameStorage = { async listFrom() { return [{ name: name(0) }]; }, async read() { return bytes; } };
  assert.equal((await loadLatestSnapshot(sameStorage, base)).version, base.version);
  const olderStorage = { async listFrom() { return []; }, async list() { return []; } };
  await assert.rejects(loadLatestSnapshot(olderStorage, base), /No Delta table was found/);
  const gapStorage = {
    async listFrom() { return [{ name: name(0) }, { name: name(2) }]; },
    async list() { return []; },
  };
  await assert.rejects(loadLatestSnapshot(gapStorage, base), /No Delta table was found/);
  const incompleteStorage = {
    async listFrom() { return [{ name: name(2) }]; },
    async list() { return []; },
    async read() { throw new Error('unexpected sparse-log read'); },
  };
  await assert.rejects(loadLatestSnapshot(incompleteStorage, base));

  const clusteredBytes = encodeCommit(0n, [
    { protocol: { minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['domainMetadata'] } },
    snapshotActions[1],
    { domainMetadata: { domain: 'delta.clustering', configuration: '{"clusteringColumns":[["id"]]}' } },
  ])[1];
  await assert.rejects(loadSnapshot({ async read() { return clusteredBytes; } }, {
    latest: 0n, commits: new Map([[0n, name(0)]]), checkpoints: [],
  }), /clustering metadata requires the clustering writer feature/);
});

test('resolves timestamps across legacy clocks and in-commit timestamp enablement', async () => {
  const legacy = committedLog([
    { version: 0n, timestamp: 100, modifiedAt: 90 },
    { version: 1n, timestamp: 80, modifiedAt: 110 },
    { version: 2n, timestamp: 120, modifiedAt: 120 },
  ]);
  assert.equal(await versionAtTimestamp(legacy.storage, legacy.index, new Date(100)), 0n);
  assert.equal(await versionAtTimestamp(legacy.storage, legacy.index, 100), 0n);
  await assert.rejects(versionAtTimestamp(legacy.storage, legacy.index, 'invalid'), /Invalid Delta timestamp/);
  await assert.rejects(versionAtTimestamp(legacy.storage, legacy.index, 89), /outside the available/);
  await assert.rejects(versionAtTimestamp(legacy.storage, legacy.index, 200), /outside the available/);

  const clock = committedLog([
    { version: 0n, timestamp: 5, inCommitTimestamp: 101 },
    { version: 1n, timestamp: 6, inCommitTimestamp: 102 },
  ]);
  const state = clockState();
  assert.equal(await versionAtTimestamp(clock.storage, clock.index, 101), 0n);
  assert.equal(await versionAtTimestamp(clock.storage, clock.index, 101, state), 0n);
  assert.equal(await versionAtTimestamp(clock.storage, clock.index, 102, state), 1n);
  await assert.rejects(versionAtTimestamp(clock.storage, clock.index, 99, state), /outside the available/);
  await assert.rejects(versionAtTimestamp(clock.storage, clock.index, 101, clockState('bad', '100')),
    /Invalid Delta in-commit timestamp enablement metadata/);
  const missingLatest = { ...legacy.index, latest: 3n };
  await assert.rejects(versionAtTimestamp(legacy.storage, missingLatest, 120), /latest Delta commit timestamp is unavailable/);

  const fallbackClock = committedLog([
    { version: 0n, timestamp: 15 },
    { version: 1n, timestamp: 20, inCommitTimestamp: 101 },
  ]);
  assert.equal(await versionAtTimestamp(fallbackClock.storage, fallbackClock.index, 15, clockState('1', '100')), 0n);

  const unordered = committedLog([
    { version: 1n, timestamp: 20 },
    { version: 0n, timestamp: 10 },
  ], { latest: 1n });
  assert.equal(await versionAtTimestamp(unordered.storage, unordered.index, 20), 1n);
});

test('uses commit, listed, or filesystem timestamps and validates transaction retention', async () => {
  const log = committedLog([{ version: 0n, timestamp: 30, inCommitTimestamp: 40 }], { stat: { modifiedAt: 20 } });
  assert.equal(await commitTimestamp(log.storage, 0n, [{ commitInfo: { timestamp: 10 } }], 15), 15);
  assert.equal(await commitTimestamp(log.storage, 0n, [{ commitInfo: { timestamp: 10 } }]), 20);
  assert.equal(await commitTimestamp({ async stat() { return undefined; } }, 0n,
    [{ commitInfo: { timestamp: 10 } }], undefined,
    { protocol: { minWriterVersion: 1 }, metadata: { configuration: {} } }), 10);
  assert.equal(await commitTimestamp(log.storage, 0n, [{ commitInfo: { inCommitTimestamp: 40 } }]), 40);
  assert.equal(await commitTimestamp(log.storage, 0n, [{ commitInfo: { inCommitTimestamp: 40 } }], undefined, clockState()), 40);
  await assert.rejects(commitTimestamp({ async stat() { return undefined; } }, 0n, []), /timestamp.*unavailable/);
  await assert.rejects(commitTimestamp(log.storage, 0n, [], undefined, clockState(undefined, 'bad')),
    /Invalid Delta in-commit timestamp enablement metadata/);

  const inactive = committedLog([{ version: 0n, timestamp: 10 }], { stat: { modifiedAt: 15 } });
  const base = { ...snapshotAfterCommit(0n, [
    { protocol: { minReaderVersion: 1, minWriterVersion: 2 } },
    { metaData: { id: 'table', schemaString: '{"type":"struct","fields":[]}', format: { provider: 'parquet', options: {} }, partitionColumns: [], configuration: {} } },
  ]), recentCommits: new Map(), };
  assert.ok(Number.isSafeInteger(await nextInCommitTimestamp(inactive.storage, base)));
  await assert.rejects(nextInCommitTimestamp({ async stat() { return undefined; }, async list() { return []; } }, base), /preceding commit modification time/);

  const cutoffMetadata = { configuration: { 'delta.setTransactionRetentionDuration': 'interval 1 day' } };
  const cutoff = transactionRetentionCutoff(cutoffMetadata);
  assert.equal(transactionRetentionCutoff({ configuration: {} }), undefined);
  assert.equal(transactionExpired({ lastUpdated: cutoff - 1n }, cutoff), true);
  assert.equal(transactionExpired({ lastUpdated: Number(cutoff + 1n) }, cutoff), false);
  assert.equal(transactionExpired({ lastUpdated: 'bad' }, cutoff), false);
  assert.equal(transactionExpired({ lastUpdated: 0 }, undefined), false);
});
