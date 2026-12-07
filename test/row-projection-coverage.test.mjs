import assert from 'node:assert/strict';
import { test } from 'node:test';
import { projectRows } from '../dist/row-projection.js';

test('falls back when dynamic projection code is unavailable', () => {
  const original = globalThis.Function;
  try {
    globalThis.Function = class { constructor() { throw new EvalError('dynamic code is disabled'); } };
    const project = projectRows([{ name: 'value', get: () => 7 }]);
    assert.deepEqual(project(0), { value: 7 });
  } finally {
    globalThis.Function = original;
  }
});

test('reports invalid dynamic projector results', () => {
  const original = globalThis.Function;
  try {
    globalThis.Function = class { constructor() { return () => 7; } };
    assert.throws(() => projectRows([{ name: 'no-project', get: () => 1 }]), /Unable to build a Delta row projector/);

    globalThis.Function = class { constructor() { return () => () => 7; } };
    const nonRow = projectRows([{ name: 'non-row', get: () => 1 }]);
    assert.throws(() => nonRow(0), /returned a non-row value/);
  } finally {
    globalThis.Function = original;
  }
});

test('projects cached rows safely and evicts old projections', () => {
  const readers = projectRows([
    { name: '__proto__', get: (index) => index },
    { name: 'id', get: (index) => index + 1 },
  ]);
  const row = readers(4);
  assert.equal(Object.hasOwn(row, '__proto__'), true);
  assert.deepEqual(row, { ['__proto__']: 4, id: 5 });

  const cached = projectRows([
    { name: '__proto__', get: (index) => index * 2 },
    { name: 'id', get: (index) => index * 3 },
  ]);
  assert.deepEqual(cached(3), { ['__proto__']: 6, id: 9 });
  assert.deepEqual(projectRows([])(0), {});

  const manyColumns = projectRows(Array.from({ length: 129 }, (_, index) => ({
    name: `field-${index}`,
    get: (rowIndex) => rowIndex + index,
  })));
  const wide = manyColumns(1);
  assert.equal(wide['field-0'], 1);
  assert.equal(wide['field-128'], 129);

  for (let index = 0; index < 130; index++) {
    const name = `cache-entry-${index}`;
    assert.equal(projectRows([{ name, get: (value) => value + index }])(1)[name], index + 1);
  }
});
