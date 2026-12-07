import { DeltaError } from './errors.js';

const redirectStatuses = new Set([301, 302, 303, 307, 308]);
const bodyHeaders = ['content-encoding', 'content-language', 'content-location', 'content-type'];

export async function discardBody(response: Response): Promise<void> {
  try {await response.body?.cancel();} catch { /* Preserve the outcome of the HTTP request. */ }
}

async function redirectTarget(response: Response, current: URL, redirects: number): Promise<URL | undefined> {
  if (response.type === 'opaqueredirect') {
    throw new DeltaError('IO_FAILURE', 'Unable to inspect HTTP redirect safely');
  }
  if (!redirectStatuses.has(response.status)) {return;}
  const location = response.headers.get('location');
  if (!location) {return;}
  if (redirects === 20) {
    await discardBody(response);
    throw new DeltaError('IO_FAILURE', 'HTTP request exceeded the redirect limit');
  }

  let next: URL;
  try {next = new URL(location, current);} catch {
    await discardBody(response);
    throw new DeltaError('IO_FAILURE', 'HTTP redirect target is not a safe HTTP URL');
  }
  if (!['http:', 'https:'].includes(next.protocol) || next.username || next.password
    || (current.protocol === 'https:' && next.protocol !== 'https:')) {
    await discardBody(response);
    throw new DeltaError('IO_FAILURE', 'HTTP redirect target is not a safe HTTP URL');
  }
  return next;
}

function stripRedirectHeaders(headers: Headers, preserved: ReadonlySet<string>): void {
  for (const name of Array.from(headers.keys())) {
    if (!preserved.has(name.toLowerCase())) {headers.delete(name);}
  }
}

function switchesToGet(status: number, method: string): boolean {
  return (status === 303 && method !== 'GET' && method !== 'HEAD')
    || ((status === 301 || status === 302) && method === 'POST');
}

export interface SafeFetchOptions {
  readonly crossOrigin: 'strip-headers' | 'reject';
  readonly preserveHeaders?: readonly string[];
}

export async function fetchWithSafeRedirects(
  fetcher: typeof fetch, url: URL, init: RequestInit, options: SafeFetchOptions,
): Promise<Response> {
  const headers = new Headers(init.headers);
  const preserved = new Set((options.preserveHeaders ?? []).map((name) => name.toLowerCase()));
  let current = new URL(url);
  let method = (init.method ?? 'GET').toUpperCase();
  let removeBody = false;

  if (current.username || current.password) {
    throw new DeltaError('INVALID_ARGUMENT', 'HTTP request URLs must not contain credentials');
  }

  for (let redirects = 0; ; redirects++) {
    const request: RequestInit = {
      ...init, method, headers, redirect: 'manual',
    };
    if (removeBody) {delete request.body;}
    const response = await fetcher(current, request);
    const next = await redirectTarget(response, current, redirects);
    if (!next) {return response;}
    if (current.origin !== next.origin) {
      if (options.crossOrigin === 'reject') {
        await discardBody(response);
        throw new DeltaError('IO_FAILURE', 'Cross-origin HTTP redirect was rejected');
      }
      stripRedirectHeaders(headers, preserved);
    }

    if (switchesToGet(response.status, method)) {
      method = 'GET';
      removeBody = true;
      for (const name of bodyHeaders) {headers.delete(name);}
    }
    await discardBody(response);
    current = next;
  }
}
