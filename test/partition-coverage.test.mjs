import assert from 'node:assert/strict';
import { test } from 'node:test';
import { bindPartitionKey } from '../dist/partition.js';

const field = (name, type, physical) => ({ name, type, nullable: true, metadata: {
  'delta.columnMapping.physicalName': physical,
} });

test('binds mapped and logical partition keys for files and rows', () => {
  const fields = [field('id', 'integer', 'col-id'), field('enabled', 'boolean', 'col-enabled'),
    field('label', 'string', 'col-label')];
  const mapped = bindPartitionKey(fields, 'name');
  const expected = JSON.stringify(['-12', 'true', null]);
  assert.equal(mapped.forFile({ 'col-id': '-12', 'col-enabled': 'true', 'col-label': '' }), expected);
  assert.equal(mapped.forRow({ id: -12, enabled: true, label: null }), expected);
  assert.throws(() => mapped.forFile({ 'col-id': '1' }), /Missing Delta partition value for enabled/);
  assert.throws(() => mapped.forFile({ 'col-id': 'bad', 'col-enabled': 'true', 'col-label': 'x' }), /Invalid value for Delta type integer/);

  const logical = bindPartitionKey(fields, 'none');
  assert.equal(logical.forFile({ id: '3', enabled: 'false', label: 'ready' }), JSON.stringify(['3', 'false', 'ready']));
  assert.equal(bindPartitionKey([], 'none').forFile({}), '[]');
  assert.equal(bindPartitionKey([], 'none').forRow({}), '[]');
});
