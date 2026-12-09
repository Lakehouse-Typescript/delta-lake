import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  DeltaError,
  DeltaVersionError,
  DeltaCommitConflictError,
  DeltaCommitOutcomeUnknownError,
  UnsupportedDeltaFeatureError,
  getDeltaErrorCode,
  requireDefined,
  withDeltaErrorCode,
} from '../dist/errors.js';
import {
  assertExternalFilesAllowed,
  contentLength,
  directEntries,
  errorStatus,
  isConditionalRequestConflict,
  isMissingObject,
  isPreconditionFailure,
  listFromEntries,
  missingObjectError,
  modifiedAt,
  normalizePrefix,
  objectKey,
  rangeHeader,
  readExternalHttp,
  redactedUrl,
} from '../dist/cloud-storage-utils.js';
import { R2BindingStorage } from '../dist/r2-binding-storage.js';
import { inferSchema, s } from '../dist/schema-builder.js';

const details = (name, extra = {}) => ({
  key: name,
  size: 3,
  uploaded: new Date('2025-01-02T03:04:05.000Z'),
  ...extra,
});

function memoryBinding(seed = {}) {
  const objects = new Map(Object.entries(seed).map(([key, value]) => [key, new Uint8Array(value)]));
  const calls = { list: [], get: [], put: [], delete: [], head: [] };
  const binding = {
    async head(key) {
      calls.head.push(key);
      const bytes = objects.get(key);
      return bytes ? details(key, { size: bytes.length }) : null;
    },
    async get(key, options) {
      calls.get.push([key, options]);
      const bytes = objects.get(key);
      if (!bytes) {return null;}
      const selected = options?.range
        ? bytes.slice(options.range.offset, options.range.offset + options.range.length)
        : bytes;
      return { ...details(key, { size: bytes.length }), arrayBuffer: async () => selected.buffer.slice(selected.byteOffset, selected.byteOffset + selected.byteLength) };
    },
    async put(key, value, options) {
      calls.put.push([key, options]);
      if (options?.onlyIf && objects.has(key)) {return null;}
      objects.set(key, new Uint8Array(value));
      return details(key, { size: value.length });
    },
    async delete(key) {
      calls.delete.push(key);
      objects.delete(key);
    },
    async list(options = {}) {
      calls.list.push(options);
      const values = [...objects.entries()]
        .filter(([key]) => key.startsWith(options.prefix ?? ''))
        .map(([key, value]) => details(key, { size: value.length }));
      return { objects: values, truncated: false };
    },
  };
  return { binding, objects, calls };
}

test('maps Delta errors and preserves their codes across bundles', () => {
  const base = new DeltaError('IO_FAILURE', 'read failed', { cause: new Error('underlying') });
  assert.equal(base.name, 'DeltaError');
  assert.equal(base.cause.message, 'underlying');
  assert.equal(getDeltaErrorCode(base), 'IO_FAILURE');
  assert.equal(getDeltaErrorCode({ deltaCode: 'NOT_A_DELTA_CODE' }), undefined);
  assert.equal(getDeltaErrorCode(null), undefined);
  assert.equal(getDeltaErrorCode(new Proxy({}, { getOwnPropertyDescriptor() { throw new Error('proxy'); } })), undefined);
  assert.equal(requireDefined(0), 0);
  assert.throws(() => requireDefined(undefined), { deltaCode: 'INTERNAL_ERROR' });

  const version = new DeltaVersionError('bad version', { cause: base });
  const conflict = new DeltaCommitConflictError(12n);
  const unknown = new DeltaCommitOutcomeUnknownError(13n, 'commit-1', { cause: base });
  const unsupported = new UnsupportedDeltaFeatureError('unsupported');
  assert.deepEqual([version.name, version.deltaCode, version.cause], ['DeltaVersionError', 'VERSION_ERROR', base]);
  assert.deepEqual([conflict.name, conflict.deltaCode], ['DeltaCommitConflictError', 'COMMIT_CONFLICT']);
  assert.deepEqual([unknown.name, unknown.deltaCode, unknown.version, unknown.commitId], [
    'DeltaCommitOutcomeUnknownError', 'COMMIT_STATE_UNKNOWN', 13n, 'commit-1',
  ]);
  assert.deepEqual([unsupported.name, unsupported.deltaCode], ['UnsupportedDeltaFeatureError', 'UNSUPPORTED_FEATURE']);
  const native = withDeltaErrorCode(new TypeError('typed failure'), 'CORRUPT_DATA');
  assert.equal(native.message, 'typed failure');
  assert.equal(getDeltaErrorCode(native), 'CORRUPT_DATA');
});

test('validates and normalizes cloud object keys and prefixes', () => {
  assert.equal(normalizePrefix(), '');
  assert.equal(normalizePrefix('///warehouse/table///'), 'warehouse/table');
  assert.equal(objectKey('', 'folder/file'), 'folder/file');
  assert.equal(objectKey('warehouse', 'folder/file'), 'warehouse/folder/file');
  for (const key of ['', '/absolute', 'folder//file', './file', 'folder/../file', 'bad\\key', 'bad\0key']) {
    assert.throws(() => objectKey('table', key), { deltaCode: 'INVALID_ARGUMENT' });
  }
  for (const prefix of ['.', '..', 'table/../other', 'bad\\prefix', 'bad\0prefix']) {
    assert.throws(() => normalizePrefix(prefix), { deltaCode: 'INVALID_ARGUMENT' });
  }
});

test('normalizes cloud metadata, object errors, and range headers', () => {
  const objects = [
    { key: 'root/a', modifiedAt: new Date(10) },
    { key: 'root/sub/b', modifiedAt: new Date(20) },
    { key: 'elsewhere/c', modifiedAt: new Date(30) },
    { key: 'root/', modifiedAt: new Date(40) },
  ];
  assert.deepEqual(directEntries(objects, 'root/', (file) => file.key,
    (file) => file.modifiedAt.getTime()), [
    { name: 'a', modifiedAt: 10 },
  ]);
  assert.deepEqual(listFromEntries([{ name: '02' }, { name: '01' }, { name: '03' }], '02'), [
    { name: '02' }, { name: '03' },
  ]);

  assert.equal(errorStatus({ $metadata: { httpStatusCode: 409 }, statusCode: 500 }), 409);
  assert.equal(errorStatus({ statusCode: '404' }), 404);
  assert.equal(errorStatus({ code: 412 }), 412);
  assert.equal(errorStatus({ statusCode: 'not-status' }), undefined);
  assert.equal(errorStatus('failure'), undefined);
  assert.equal(isPreconditionFailure({ $metadata: { httpStatusCode: 412 } }), true);
  for (const value of [
    { name: 'PreconditionFailed' }, { name: 'PreconditionFailedException' },
    { code: 'PreconditionFailed' }, { code: 'conditionNotMet' }, { code: 'BlobAlreadyExists' },
  ]) {assert.equal(isPreconditionFailure(value), true);}
  assert.equal(isPreconditionFailure({ name: 'Other' }), false);
  assert.equal(isConditionalRequestConflict({ name: 'ConditionalRequestConflict', statusCode: 409 }), true);
  assert.equal(isConditionalRequestConflict({ code: 'ConditionalRequestConflict', $metadata: { httpStatusCode: 409 } }), true);
  assert.equal(isConditionalRequestConflict({ name: 'ConditionalRequestConflict', statusCode: 412 }), false);

  for (const value of [
    { statusCode: 404 }, { name: 'NotFound' }, { name: 'NoSuchKey' }, { name: 'NoSuchObject' },
    { code: 'ENOENT' }, { code: 'NotFound' }, { code: 'NoSuchKey' }, { code: 'NoSuchObject' },
  ]) {assert.equal(isMissingObject(value), true);}
  assert.equal(isMissingObject(new Error('no')), false);
  assert.equal(isMissingObject({ $metadata: 'malformed' }), false);
  const missing = missingObjectError(new Error('gone'), 'a.parquet');
  assert.equal(missing.code, 'ENOENT');
  assert.equal(missing.cause.message, 'gone');
  assert.equal(missing.deltaCode, 'FILE_NOT_FOUND');

  assert.equal(modifiedAt(new Date(0)), 0);
  assert.equal(modifiedAt(new Date(Number.NaN)), undefined);
  assert.equal(modifiedAt(12), 12);
  assert.equal(modifiedAt(Number.POSITIVE_INFINITY), undefined);
  assert.equal(modifiedAt('2025-01-01T00:00:00Z'), Date.parse('2025-01-01T00:00:00Z'));
  assert.equal(modifiedAt('invalid'), undefined);
  assert.equal(modifiedAt(null), undefined);
  assert.equal(contentLength('12'), 12);
  assert.ok(Number.isNaN(contentLength(null)));
  assert.equal(rangeHeader(), undefined);
  assert.equal(rangeHeader({ start: 2, end: 2 }), undefined);
  assert.equal(rangeHeader({ start: 2, end: 5 }), 'bytes=2-4');
  for (const range of [
    { start: -1, end: 1 }, { start: 2, end: 1 }, { start: 0.5, end: 1 },
    { start: 0, end: Number.MAX_SAFE_INTEGER + 1 },
  ]) {assert.throws(() => rangeHeader(range), { deltaCode: 'INVALID_ARGUMENT' });}
  assert.throws(() => assertExternalFilesAllowed(false), { deltaCode: 'INVALID_ARGUMENT' });
  assert.equal(assertExternalFilesAllowed(true), undefined);
  assert.equal(redactedUrl(new URL('https://user:secret@example.test/path?q=private#part')), 'https://example.test/path');
});

test('reads external HTTP objects with ranges and safe failures', async (t) => {
  let response;
  const ranges = [];
  t.mock.method(globalThis, 'fetch', async (_url, init) => {
    ranges.push(init.headers.get('range') ?? undefined);
    return response;
  });
  response = new Response('all bytes', { status: 200 });
  await assert.rejects(readExternalHttp('https://user:secret@example.test/data?q=hidden', { start: 1, end: 4 }), { deltaCode: 'INVALID_ARGUMENT' });
  assert.deepEqual(await readExternalHttp('https://example.test/data?q=hidden', { start: 1, end: 4 }), Uint8Array.from([108, 108, 32]));
  response = new Response('abc', { status: 206 });
  assert.deepEqual(await readExternalHttp('https://example.test/data', { start: 1, end: 4 }), Uint8Array.from([97, 98, 99]));
  response = new Response(null, { status: 416 });
  assert.deepEqual(await readExternalHttp('https://example.test/data', { start: 5, end: 7 }), new Uint8Array());
  response = new Response('a', { status: 206 });
  await assert.rejects(readExternalHttp('https://example.test/data', { start: 1, end: 4 }), { deltaCode: 'IO_FAILURE' });
  response = new Response(null, { status: 503 });
  await assert.rejects(readExternalHttp('https://example.test/data?q=hidden', { start: 1, end: 4 }), (error) => {
    assert.equal(error.deltaCode, 'IO_FAILURE');
    assert.doesNotMatch(error.message, /secret|hidden/);
    return true;
  });
  response = new Response(null, { status: 404 });
  await assert.rejects(readExternalHttp('https://example.test/data'), (error) => error.code === 'ENOENT');
  response = new Response('short', { status: 200 });
  await assert.rejects(readExternalHttp('https://example.test/data', { start: 10, end: 12 }), { deltaCode: 'IO_FAILURE' });
  assert.deepEqual(await readExternalHttp('https://example.test/data', { start: 0, end: 0 }), new Uint8Array());
  assert.deepEqual(ranges, [
    'bytes=1-3', 'bytes=1-3', 'bytes=5-6', 'bytes=1-3', 'bytes=1-3', undefined, 'bytes=10-11',
  ]);
  await assert.rejects(readExternalHttp('file:///outside/data'), { deltaCode: 'INVALID_ARGUMENT' });
});

test('infers Delta schema types, nested fields, and nullability', () => {
  const schema = inferSchema([{
    long: 1n,
    small: 4,
    fractional: 1.5,
    wide: 2 ** 40,
    text: 'x',
    flag: true,
    date: new Date('2025-01-01T00:00:00Z'),
    bytes: Uint8Array.of(1),
    list: [1, null],
    emptyList: [],
    nested: { a: 1, onlyFirst: 'yes' },
    map: new Map([['key', 3], ['other', null]]),
    missingHere: 'present',
  }, {
    small: 5,
    nested: { a: null, other: false },
    map: new Map([['key', 4]]),
    missingHere: null,
  }]);
  const fields = Object.fromEntries(schema.fields.map((field) => [field.name, field]));
  assert.equal(fields.long.type, 'long');
  assert.equal(fields.small.type, 'integer');
  assert.equal(fields.fractional.type, 'double');
  assert.equal(fields.wide.type, 'double');
  assert.equal(fields.text.type, 'string');
  assert.equal(fields.flag.type, 'boolean');
  assert.equal(fields.date.type, 'timestamp');
  assert.equal(fields.bytes.type, 'binary');
  assert.deepEqual(fields.list.type, { type: 'array', elementType: 'integer', containsNull: true });
  assert.deepEqual(fields.emptyList.type, { type: 'array', elementType: 'void', containsNull: true });
  assert.deepEqual(fields.nested.type, { type: 'struct', fields: [
    { name: 'a', type: 'integer', nullable: true, metadata: {} },
    { name: 'onlyFirst', type: 'string', nullable: true, metadata: {} },
    { name: 'other', type: 'boolean', nullable: true, metadata: {} },
  ] });
  assert.deepEqual(fields.map.type, {
    type: 'map', keyType: 'string', valueType: 'integer', valueContainsNull: true,
  });
  assert.equal(fields.missingHere.nullable, true);
  assert.equal(fields.long.nullable, true);

  const allNull = inferSchema([{ value: null }, {}]);
  assert.deepEqual(allNull.fields[0], { name: 'value', type: 'void', nullable: true, metadata: {} });
  assert.throws(() => inferSchema([]), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => inferSchema([null]), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => inferSchema([{ value: 1 }, { value: 'one' }]), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => inferSchema([{ value: Symbol('unsupported') }]), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => inferSchema([{ value: new Map([[null, 'value']]) }]), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => inferSchema([{ value: new Map() }]), { deltaCode: 'INVALID_ARGUMENT' });
});

test('builds typed Delta schemas and validates decimals and map keys', () => {
  assert.throws(() => s.decimal(39, 2), { deltaCode: 'INVALID_ARGUMENT' });
  assert.throws(() => s.map(s.string().nullable(), s.integer()), { deltaCode: 'INVALID_ARGUMENT' });
  const schema = s.struct({
    name: s.string(),
    optional: s.long().nullable(),
    amount: s.decimal(8, 2),
    tags: s.array(s.string().nullable()),
    lookup: s.map(s.string(), s.boolean().nullable()),
    nested: s.struct({ active: s.boolean() }),
  });
  assert.equal(schema.type, 'struct');
  assert.equal(schema.isNullable, false);
  assert.deepEqual(schema.fields.map(({ name, nullable }) => [name, nullable]), [
    ['name', false], ['optional', true], ['amount', false], ['tags', false], ['lookup', false], ['nested', false],
  ]);
  assert.equal(schema.fields[2].type, 'decimal(8,2)');
  assert.deepEqual(schema.fields[3].type, { type: 'array', elementType: 'string', containsNull: true });
  assert.deepEqual(schema.fields[4].type, {
    type: 'map', keyType: 'string', valueType: 'boolean', valueContainsNull: true,
  });
  for (const name of ['byte', 'short', 'integer', 'float', 'double', 'binary', 'date', 'timestamp', 'timestampNtz']) {
    assert.ok(s[name]());
  }
});

test('uses an R2 binding for paginated listing, reads, writes, and metadata', async () => {
  const firstPage = [details('table/dir/one'), details('table/dir/nested/two'), details('wrong/dir/three'), details('table/dir/')];
  const secondPage = [details('table/dir/two', { uploaded: 'invalid' })];
  const calls = [];
  const binding = memoryBinding({ 'table/dir/one': [1, 2, 3], 'table/dir/two': [4, 5], 'table/outside': [8] }).binding;
  binding.list = async (options) => {
    calls.push(options);
    return calls.length === 1
      ? { objects: firstPage, truncated: true, cursor: 'page-2' }
      : { objects: secondPage, truncated: false };
  };
  const storage = new R2BindingStorage({ binding, prefix: '/table/' });
  assert.deepEqual(await storage.list('dir'), [
    { name: 'one', modifiedAt: Date.parse('2025-01-02T03:04:05.000Z') }, { name: 'two' },
  ]);
  assert.deepEqual(calls, [
    { prefix: 'table/dir/', delimiter: '/' }, { prefix: 'table/dir/', delimiter: '/', cursor: 'page-2' },
  ]);
  assert.deepEqual(await storage.listFrom('dir', 'two'), [{ name: 'two' }]);
  assert.deepEqual(await storage.read('dir/one', { start: 1, end: 3 }), Uint8Array.of(2, 3));
  assert.deepEqual(await storage.read('dir/one', { start: 1, end: 1 }), new Uint8Array());
  assert.equal(await storage.stat('dir/one').then(({ size }) => size), 3);
  assert.equal(await storage.create('dir/new', Uint8Array.of(9)), true);
  assert.equal(await storage.create('dir/new', Uint8Array.of(0)), false);
  await storage.replace('dir/new', Uint8Array.of(8, 7));
  assert.deepEqual(await storage.read('dir/new'), Uint8Array.of(8, 7));
  await storage.remove('dir/new');
  binding.list = async () => ({ objects: [
    details('table/dir/one'), details('table/dir/two'), details('table/dir/nested/child'),
  ], truncated: false });
  assert.deepEqual(await Array.fromAsync(storage.walk('dir')), [
    { key: 'dir/one', modifiedAt: Date.parse('2025-01-02T03:04:05.000Z') },
    { key: 'dir/two', modifiedAt: Date.parse('2025-01-02T03:04:05.000Z') },
    { key: 'dir/nested/child', modifiedAt: Date.parse('2025-01-02T03:04:05.000Z') },
  ]);
});

test('reports R2 missing, malformed, incomplete, and aborted operations', async () => {
  const { binding, calls } = memoryBinding({ file: [1, 2, 3] });
  const storage = new R2BindingStorage({ binding });
  await assert.rejects(storage.read('missing'), { code: 'ENOENT' });
  await assert.rejects(storage.stat('missing'), { code: 'ENOENT' });
  binding.head = async () => details('file', { size: -1 });
  await assert.rejects(storage.stat('file'), { deltaCode: 'IO_FAILURE' });
  binding.head = async () => details('file', { size: 1.5 });
  await assert.rejects(storage.stat('file'), { deltaCode: 'IO_FAILURE' });
  binding.get = async () => ({ arrayBuffer: async () => Uint8Array.of(1).buffer });
  await assert.rejects(storage.read('file', { start: 0, end: 3 }), { deltaCode: 'IO_FAILURE' });
  const controller = new AbortController();
  controller.abort(new Error('cancelled before get'));
  await assert.rejects(storage.read('file', undefined, controller.signal), /cancelled before get/);
  const afterGet = new AbortController();
  binding.get = async () => {
    afterGet.abort(new Error('cancelled after get'));
    return { arrayBuffer: async () => Uint8Array.of(1).buffer };
  };
  await assert.rejects(storage.read('missing', undefined, afterGet.signal), /cancelled after get/);
  binding.list = async () => ({ objects: [details('file', { uploaded: undefined })], truncated: false });
  await assert.rejects(Array.fromAsync(storage.walk('')), { deltaCode: 'IO_FAILURE' });
  assert.ok(calls.get.length > 0);
});

test('gates external R2 reads and validates external HTTP metadata', async (t) => {
  const storage = new R2BindingStorage({ binding: memoryBinding().binding });
  await assert.rejects(storage.readExternal('https://example.test/file'), { deltaCode: 'INVALID_ARGUMENT' });
  await assert.rejects(storage.statExternal('https://example.test/file'), { deltaCode: 'INVALID_ARGUMENT' });
  let response = new Response(null, { status: 200, headers: {
    'content-length': '4', 'last-modified': '2025-01-01T00:00:00Z',
  } });
  t.mock.method(globalThis, 'fetch', async () => response);
  const allowed = new R2BindingStorage({ binding: memoryBinding().binding, allowExternalFiles: true });
  assert.deepEqual(await allowed.statExternal('https://example.test/file'), {
    size: 4, modifiedAt: Date.parse('2025-01-01T00:00:00Z'),
  });
  response = new Response(null, { status: 200, headers: { 'content-length': '4' } });
  assert.deepEqual(await allowed.statExternal('https://example.test/no-date'), { size: 4 });
  response = new Response(null, { status: 404 });
  await assert.rejects(allowed.statExternal('https://user:secret@example.test/file?q=private'), { deltaCode: 'INVALID_ARGUMENT' });
  await assert.rejects(allowed.statExternal('https://example.test/file?q=private'), (error) => {
    assert.equal(error.code, 'ENOENT');
    assert.doesNotMatch(error.message, /secret|private/);
    return true;
  });
  response = new Response(null, { status: 200 });
  await assert.rejects(allowed.statExternal('https://example.test/file'), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(allowed.readExternal('file:///outside'), { deltaCode: 'INVALID_ARGUMENT' });
});
