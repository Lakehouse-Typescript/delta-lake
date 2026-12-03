import assert from 'node:assert/strict';
import { test } from 'node:test';
import { flatColumnNormalizer, flatRowNormalizer } from '../dist/flat-row-normalizer.js';

const layout = (name) => ({
  type: 'struct',
  fields: [{ name, type: 'integer', nullable: false, metadata: {} }],
});

test('uses a safe row fallback when dynamic code is unavailable and bounds generated plans', () => {
  const schema = layout('cspColumn');
  const OriginalFunction = globalThis.Function;
  let fallback;
  try {
    globalThis.Function = function () { throw new EvalError('dynamic code is disabled'); };
    fallback = flatRowNormalizer(schema);
  } finally {
    globalThis.Function = OriginalFunction;
  }
  const values = [];
  fallback({ cspColumn: 7 }, values);
  assert.deepEqual(values, [7]);

  for (let index = 0; index < 132; index++) {
    const name = `column_${index}`;
    const normalize = flatRowNormalizer(layout(name));
    const row = [];
    normalize({ [name]: index }, row);
    assert.deepEqual(row, [index]);

    const bind = flatColumnNormalizer(layout(name));
    const column = [];
    bind([column])({ [name]: index }, 0);
    assert.deepEqual(column, [index]);
  }
});
