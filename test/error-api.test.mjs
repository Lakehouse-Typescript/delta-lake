import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DeltaError, isDeltaError } from 'delta-typescript/errors';
import { isDeltaError as fromRoot } from 'delta-typescript';

test('DeltaError matches by class and deltaCode', () => {
  assert.equal(fromRoot, isDeltaError);
  const error = new DeltaError('COMMIT_CONFLICT', 'Write conflict');
  assert.equal(isDeltaError(error, 'other'), false);
  assert.equal(isDeltaError(error, 'other', 'COMMIT_CONFLICT'), true);
  assert.ok(isDeltaError(error, 'COMMIT_CONFLICT'));
  assert.ok(isDeltaError(error));
  assert.equal(isDeltaError({ deltaCode: 'COMMIT_CONFLICT' }), false);
  assert.equal(isDeltaError(null), false);
});
