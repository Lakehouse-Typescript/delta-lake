import assert from 'node:assert/strict';
import { test } from 'node:test';
import { applyProperties, parseBooleanProperty, parseDataSkippingStatsColumns } from '../dist/properties.js';
import { parquetCodecProperty, parquetPageVersionProperty } from '../dist/parquet-write-options.js';

const protocol = {
  minWriterVersion: 7,
  writerFeatures: ['appendOnly'],
  readerFeatures: ['v2Checkpoint'],
};

test('parses Delta boolean and data-skipping properties', () => {
  assert.equal(parseBooleanProperty(undefined, 'flag'), undefined);
  assert.equal(parseBooleanProperty('TrUe', 'flag'), true);
  assert.equal(parseBooleanProperty('FALSE', 'flag'), false);
  assert.throws(() => parseBooleanProperty('yes', 'flag'), /must be true or false/);

  assert.deepEqual(parseDataSkippingStatsColumns(''), []);
  assert.deepEqual(parseDataSkippingStatsColumns('  '), []);
  assert.deepEqual(parseDataSkippingStatsColumns('id, customer.region'), [['id'], ['customer', 'region']]);
  assert.deepEqual(parseDataSkippingStatsColumns('`field.with.dot`,`a``b`.value'), [['field.with.dot'], ['a`b', 'value']]);
  assert.deepEqual(parseDataSkippingStatsColumns('`quoted name`  , next'), [['quoted name'], ['next']]);
  assert.throws(() => parseDataSkippingStatsColumns(1), /Expected Delta data-skipping/);
  assert.throws(() => parseDataSkippingStatsColumns('a..b'), /Invalid column identifier/);
  assert.throws(() => parseDataSkippingStatsColumns('bad-name'), /Invalid column identifier/);
  assert.throws(() => parseDataSkippingStatsColumns('`a`b'), /Invalid column identifier/);
  assert.throws(() => parseDataSkippingStatsColumns('a.`unfinished'), /Unterminated backtick/);
  assert.throws(() => parseDataSkippingStatsColumns('a`b'), /Invalid backtick placement/);
});

test('validates, normalizes, and removes supported table properties', () => {
  const current = { owner: 'old', 'delta.appendOnly': 'false', unused: 'value' };
  const next = applyProperties(current, protocol, {
    OWNER: 'new',
    'delta.appendOnly': 'TRUE',
    'DELTA.FEATURE.MATERIALIZEPARTITIONCOLUMNS': 'supported',
    'delta.deletedFileRetentionDuration': 'interval 1 day',
    'delta.logRetentionDuration': null,
    'delta.setTransactionRetentionDuration': 'interval 0 seconds',
    'delta.checkpointInterval': '3',
    'delta.dataSkippingNumIndexedCols': '-1',
    'delta.dataSkippingStatsColumns': '`user.name`,address.city',
    'delta.enableRowTracking': 'false',
    'delta.enableChangeDataFeed': 'true',
    'delta.checkpointPolicy': 'v2',
    [parquetCodecProperty]: 'gzip',
    [parquetPageVersionProperty]: '1.0.0',
  });
  assert.deepEqual(next, {
    owner: 'old', unused: 'value', OWNER: 'new',
    'delta.appendOnly': 'true', 'delta.feature.materializePartitionColumns': 'supported',
    'delta.deletedFileRetentionDuration': 'interval 1 day', 'delta.setTransactionRetentionDuration': 'interval 0 seconds',
    'delta.checkpointInterval': '3', 'delta.dataSkippingNumIndexedCols': '-1',
    'delta.dataSkippingStatsColumns': '`user.name`,address.city', 'delta.enableRowTracking': 'false',
    'delta.enableChangeDataFeed': 'true', 'delta.checkpointPolicy': 'v2',
    [parquetCodecProperty]: 'gzip', [parquetPageVersionProperty]: '1.0.0',
  });
  assert.deepEqual(applyProperties(next, protocol, { OWNER: null }), Object.fromEntries(Object.entries(next).filter(([key]) => key !== 'OWNER')));
  assert.equal(Object.hasOwn(applyProperties(next, protocol, {
    'delta.feature.materializePartitionColumns': null,
  }), 'delta.feature.materializePartitionColumns'), false);

  const extended = applyProperties({ custom: 'keep', 'delta.appendOnly': 'false' }, protocol, {
    custom: 'replace',
    'delta.appendOnly': 'true',
    'delta.deletedFileRetentionDuration': 'interval 2 weeks 3 hours',
    'delta.checkpointInterval': '12',
    'delta.checkpointPolicy': 'v2',
    [parquetCodecProperty]: 'zstd',
    [parquetPageVersionProperty]: '2.6.0',
  });
  assert.equal(extended.custom, 'replace');
  assert.equal(extended['delta.deletedFileRetentionDuration'], 'interval 2 weeks 3 hours');
  assert.equal(extended[parquetCodecProperty], 'zstd');
  assert.equal(extended[parquetPageVersionProperty], '2.6.0');
  assert.equal(Object.hasOwn(applyProperties(extended, protocol, { custom: null }), 'custom'), false);

  assert.throws(() => applyProperties({}, protocol, { '': 'x' }), /name must not be empty/);
  assert.throws(() => applyProperties({}, protocol, { owner: 3 }), /values must be strings or null/);
  assert.throws(() => applyProperties({}, { minWriterVersion: 1 }, { 'delta.appendOnly': 'true' }), /does not support append-only/);
  assert.throws(() => applyProperties({}, { minWriterVersion: 7 }, { 'delta.appendOnly': 'true' }), /does not support append-only/);
  assert.throws(() => applyProperties({}, { minReaderVersion: 1, minWriterVersion: 7 }, { 'delta.appendOnly': 'true' }), /does not support append-only/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.appendOnly': 'yes' }), /must be true or false/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.feature.materializePartitionColumns': 'enabled' }), /must be supported/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.deletedFileRetentionDuration': 'soon' }), /retention/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.checkpointInterval': '0' }), /positive integer/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.checkpointInterval': '1.5' }), /positive integer/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.checkpointInterval': '9007199254740992' }), /positive integer/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.dataSkippingNumIndexedCols': '-2' }), /greater than or equal to -1/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.enableRowTracking': 'sometimes' }), /must be true or false/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.enableTypeWidening': 'True' }), /must be true or false/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.enableDeletionVectors': 'yes' }), /must be true or false/);
  assert.equal(applyProperties({}, protocol, { 'delta.enableRowTracking': 'TrUe' })['delta.enableRowTracking'], 'TrUe');
  assert.throws(() => applyProperties({}, { minWriterVersion: 7, writerFeatures: [] }, { 'delta.checkpointPolicy': 'v2' }), /does not support V2/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.checkpointPolicy': 'other' }), /classic or v2/);
  assert.throws(() => applyProperties({}, protocol, { [parquetCodecProperty]: 'imaginary' }), /Unsupported Parquet write codec/);
  assert.throws(() => applyProperties({}, protocol, { [parquetPageVersionProperty]: '2.x.0' }), /Invalid Parquet page format version/);
  assert.throws(() => applyProperties({}, protocol, { 'delta.unknownSetting': 'true' }), /Unsupported Delta property change/);
});
