import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeActions } from '../dist/log-actions.js';

const row = '{"commitInfo":{"operation":"WRITE"}}';
const decode = bytes => decodeActions(bytes, 'sample.json');

test('Delta log accepts CRLF, blank lines and an unterminated final action', () => {
  const actions = decode(Buffer.from(row + '\r\n \t\r\n' + row));
  assert.deepEqual(actions, [JSON.parse(row), JSON.parse(row)]);
});

test('Delta log rejects non-JSON whitespace with the physical line number', () => {
  assert.throws(() => decode(Buffer.from(row + '\n\n\u00a0\n')), {
    deltaCode: 'INVALID_METADATA', message: /sample\.json at line 3/,
  });
});

test('Delta log reports malformed UTF-8 as invalid metadata', () => {
  assert.throws(() => decode(Uint8Array.of(0xff)), {
    deltaCode: 'INVALID_METADATA', message: /UTF-8 in sample\.json/,
  });
});
