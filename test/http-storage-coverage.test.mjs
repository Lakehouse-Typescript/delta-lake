import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fetchWithSafeRedirects } from '../dist/http-redirect.js';
import { HttpStorage } from '../dist/http-storage.js';

function redirect(status, location, body = 'unused') {
  return new Response(body, { status, headers: location === undefined ? {} : { location } });
}

test('follows safe redirects while preserving methods and selected headers', async () => {
  const requests = [];
  const result = await fetchWithSafeRedirects(async (url, init) => {
    requests.push({ url: url.href, method: init.method, body: init.body, headers: init.headers, redirect: init.redirect });
    if (requests.length === 1) {return redirect(303, '/next');}
    return new Response('ok');
  }, new URL('https://data.example.test/start'), {
    method: 'POST', body: 'payload', headers: {
      Authorization: 'Bearer secret', 'Content-Type': 'application/json', 'Content-Encoding': 'gzip', Range: 'bytes=1-3',
    },
  }, { crossOrigin: 'strip-headers', preserveHeaders: ['range'] });
  assert.equal(await result.text(), 'ok');
  assert.equal(requests[0].method, 'POST');
  assert.equal(requests[0].body, 'payload');
  assert.equal(requests[0].redirect, 'manual');
  assert.equal(requests[1].url, 'https://data.example.test/next');
  assert.equal(requests[1].method, 'GET');
  assert.equal(requests[1].body, undefined);
  assert.equal(requests[1].headers.get('content-type'), null);
  assert.equal(requests[1].headers.get('content-encoding'), null);

  const crossOrigin = [];
  await fetchWithSafeRedirects(async (url, init) => {
    crossOrigin.push({ url: url.href, headers: new Headers(init.headers) });
    return crossOrigin.length === 1 ? redirect(307, 'https://other.example.test/file') : new Response('done');
  }, new URL('https://data.example.test/file'), {
    method: 'PUT', headers: { Authorization: 'secret', Range: 'bytes=2-4', 'X-Trace': 'trace' },
  }, { crossOrigin: 'strip-headers', preserveHeaders: ['Range'] });
  assert.equal(crossOrigin[1].headers.get('authorization'), null);
  assert.equal(crossOrigin[1].headers.get('x-trace'), null);
  assert.equal(crossOrigin[1].headers.get('range'), 'bytes=2-4');
});

test('handles redirect methods, absent locations, and cross-origin policy', async () => {
  for (const [status, firstMethod, expected] of [[301, 'POST', 'GET'], [302, 'POST', 'GET'], [307, 'POST', 'POST'], [303, 'HEAD', 'HEAD']]) {
    const methods = [];
    await fetchWithSafeRedirects(async (_url, init) => {
      methods.push(init.method);
      return methods.length === 1 ? redirect(status, '/next') : new Response('done');
    }, new URL('https://data.example.test/start'), { method: firstMethod, body: firstMethod === 'POST' ? 'body' : undefined }, {
      crossOrigin: 'reject',
    });
    assert.deepEqual(methods, [firstMethod, expected]);
  }

  const noLocation = redirect(302, undefined);
  assert.equal(await fetchWithSafeRedirects(async () => noLocation, new URL('https://data.example.test/a'), {}, {
    crossOrigin: 'reject',
  }), noLocation);
  const notRedirect = new Response('ok', { status: 200 });
  assert.equal(await fetchWithSafeRedirects(async () => notRedirect, new URL('https://data.example.test/a'), {}, {
    crossOrigin: 'reject',
  }), notRedirect);
  await assert.rejects(fetchWithSafeRedirects(async () => redirect(302, 'https://elsewhere.test/b'),
    new URL('https://data.example.test/a'), {}, { crossOrigin: 'reject' }), { deltaCode: 'IO_FAILURE' });

  let bodylessRedirects = 0;
  const bodyless = await fetchWithSafeRedirects(async () =>
    ++bodylessRedirects === 1 ? redirect(302, '/next', null) : new Response('done'),
  new URL('https://data.example.test/a'), {}, { crossOrigin: 'strip-headers' });
  assert.equal(await bodyless.text(), 'done');

  let lockedRedirects = 0;
  const lockedBody = new ReadableStream({ start(controller) {controller.enqueue(Uint8Array.of(1));} });
  const lockedResponse = redirect(302, '/next', lockedBody);
  lockedResponse.body.getReader();
  const locked = await fetchWithSafeRedirects(async () =>
    ++lockedRedirects === 1 ? lockedResponse : new Response('done'),
  new URL('https://data.example.test/a'), {}, { crossOrigin: 'strip-headers' });
  assert.equal(await locked.text(), 'done');
});

test('rejects unsafe redirect targets, opaque redirects, and redirect loops', async () => {
  const invalidTarget = redirect(302, 'http://[invalid');
  await assert.rejects(fetchWithSafeRedirects(async () => invalidTarget, new URL('https://data.example.test/a'), {}, {
    crossOrigin: 'strip-headers',
  }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(fetchWithSafeRedirects(async () => redirect(302, 'http://data.example.test/a'),
    new URL('https://data.example.test/a'), {}, { crossOrigin: 'strip-headers' }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(fetchWithSafeRedirects(async () => redirect(302, 'https://user:secret@data.example.test/a'),
    new URL('https://data.example.test/a'), {}, { crossOrigin: 'strip-headers' }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(fetchWithSafeRedirects(async () => {
    const response = redirect(302, '/next');
    Object.defineProperty(response, 'type', { value: 'opaqueredirect' });
    return response;
  }, new URL('https://data.example.test/a'), {}, { crossOrigin: 'strip-headers' }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(fetchWithSafeRedirects(async () => redirect(302, '/again'),
    new URL('https://data.example.test/a'), {}, { crossOrigin: 'strip-headers' }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(fetchWithSafeRedirects(async () => new Response('ok'),
    new URL('https://user:secret@data.example.test/a'), {}, { crossOrigin: 'strip-headers' }), { deltaCode: 'INVALID_ARGUMENT' });
});

test('validates HTTP storage keys and reads ranges, full bodies, and missing files', async () => {
  const requests = [];
  const responses = [
    new Response('bcd', { status: 206 }),
    new Response('abcdef', { status: 200 }),
    new Response(null, { status: 416 }),
    new Response('x', { status: 206 }),
    new Response(null, { status: 404, statusText: 'Not Found' }),
    new Response('x', { status: 200 }),
  ];
  const storage = new HttpStorage({
    baseUrl: 'https://data.example.test/root',
    list: async () => [{ name: '02' }, { name: '01' }, { name: '03' }],
    headers: () => ({ Authorization: 'Bearer secret' }),
    fetch: async (url, init) => {
      requests.push({ url: url.href, init });
      return responses.shift();
    },
  });
  assert.deepEqual(await storage.listFrom('_delta_log', '02'), [{ name: '02' }, { name: '03' }]);
  assert.deepEqual(await storage.read('nested/part.parquet', { start: 1, end: 4 }), new TextEncoder().encode('bcd'));
  assert.equal(requests[0].url, 'https://data.example.test/root/nested/part.parquet');
  assert.equal(requests[0].init.headers.get('range'), 'bytes=1-3');
  assert.equal(requests[0].init.headers.get('authorization'), 'Bearer secret');
  assert.deepEqual(await storage.read('file.parquet', { start: 1, end: 4 }), new TextEncoder().encode('bcd'));
  assert.deepEqual(await storage.read('file.parquet', { start: 5, end: 8 }), new Uint8Array());
  await assert.rejects(storage.read('file.parquet', { start: 1, end: 4 }), { deltaCode: 'IO_FAILURE' });
  await assert.rejects(storage.read('private.parquet'), (error) => {
    assert.equal(error.code, 'ENOENT');
    assert.doesNotMatch(error.message, /secret/);
    return true;
  });
  await assert.rejects(storage.read('file.parquet', { start: -1, end: 2 }), { deltaCode: 'INVALID_ARGUMENT' });
  await assert.rejects(storage.read('file.parquet', { start: 0, end: 2 }), /incomplete byte range/);
  const beforeEmpty = requests.length;
  assert.deepEqual(await storage.read('file.parquet', { start: 3, end: 3 }), new Uint8Array());
  assert.equal(requests.length, beforeEmpty);
  for (const key of ['', '/absolute', 'bad//path', '../outside', 'bad\\path']) {
    await assert.rejects(storage.read(key), { deltaCode: 'INVALID_ARGUMENT' });
  }
  assert.throws(() => new HttpStorage({ baseUrl: 'file:///table', list: async () => [] }), { deltaCode: 'INVALID_ARGUMENT' });
});

test('stats HTTP objects and gates external reads', async () => {
  let response = new Response(null, { status: 200, headers: {
    'content-length': '7', 'last-modified': '2025-01-01T00:00:00Z',
  } });
  const calls = [];
  const storage = new HttpStorage({
    baseUrl: 'https://data.example.test/table/',
    list: async () => [],
    headers: { Authorization: 'configured' },
    fetch: async (url, init) => {calls.push({ url: url.href, init }); return response;},
    allowExternalFiles: true,
  });
  assert.deepEqual(await storage.stat('file.parquet'), {
    size: 7, modifiedAt: Date.parse('2025-01-01T00:00:00Z'),
  });
  assert.equal(calls[0].init.method, 'HEAD');
  response = new Response('bytes', { status: 200 });
  assert.deepEqual(await storage.readExternal('https://outside.example.test/file'), new TextEncoder().encode('bytes'));
  assert.equal(calls[1].init.headers.get('authorization'), null);
  await assert.rejects(storage.readExternal('file:///outside'), { deltaCode: 'INVALID_ARGUMENT' });
  await assert.rejects(storage.statExternal('file:///outside'), { deltaCode: 'INVALID_ARGUMENT' });
  response = new Response(null, { status: 200 });
  await assert.rejects(storage.stat('missing-length'), { deltaCode: 'IO_FAILURE' });
  response = new Response(null, { status: 404 });
  await assert.rejects(storage.statExternal('https://outside.example.test/file?q=private'), (error) => {
    assert.equal(error.code, 'ENOENT');
    assert.equal(error.deltaCode, 'FILE_NOT_FOUND');
    assert.doesNotMatch(error.message, /private/);
    return true;
  });
  const disabled = new HttpStorage({ baseUrl: 'https://data.example.test', list: async () => [] });
  await assert.rejects(disabled.readExternal('https://outside.example.test/file'), { deltaCode: 'INVALID_ARGUMENT' });
  await assert.rejects(disabled.statExternal('https://outside.example.test/file'), { deltaCode: 'INVALID_ARGUMENT' });
});
