import { DeltaError } from './errors.js';
import { fetchWithSafeRedirects } from './http-redirect.js';
import type { DeltaStorage } from './storage.js';
import { DeltaTable } from './table.js';
import type { OpenOptions } from './table.js';
import type { DeltaSchema } from './schema.js';
import type { DeltaRow, DeltaWriteRow } from './schema-builder.js';
import { stageFile, stageFiles, syncPublishedDirectories } from './fs-storage.js';

type HeaderValues = ConstructorParameters<typeof Headers>[0];

export type UnityCatalogOperation = 'READ' | 'READ_WRITE';

export interface UnityCatalogTable {
  readonly table_id: string;
  readonly storage_location: string;
  readonly data_source_format?: string;
  readonly table_type?: string;
  readonly full_name?: string;
  readonly [key: string]: unknown;
}

export interface UnityCatalogCredentials {
  readonly aws_temp_credentials?: {
    readonly access_key_id: string;
    readonly secret_access_key: string;
    readonly session_token: string;
  };
  readonly azure_user_delegation_sas?: { readonly sas_token: string };
  readonly gcp_oauth_token?: { readonly oauth_token: string };
  readonly expiration_time?: number;
  readonly [key: string]: unknown;
}

export interface UnityCatalogClientOptions {
  /** Base endpoint ending in `/api/2.1/unity-catalog`, or the Unity Catalog API root. */
  readonly endpoint: string | URL;
  readonly token?: string;
  readonly headers?: HeaderValues;
  readonly fetch?: typeof fetch;
}

export type UnityCatalogStorageFactory = (
  table: UnityCatalogTable, credentials: UnityCatalogCredentials,
) => DeltaStorage | Promise<DeltaStorage>;

export interface UnityCatalogOpenOptions<Schema extends DeltaSchema = DeltaSchema> {
  readonly operation?: UnityCatalogOperation;
  readonly storage: UnityCatalogStorageFactory;
  readonly table?: OpenOptions<Schema>;
}

interface RefreshingCredentials {
  readonly credentials: UnityCatalogCredentials;
  readonly storage: DeltaStorage;
}

const refreshSkew = 30_000;
const storageMethods = new Set<PropertyKey>([
  'list', 'listFrom', 'directoryIdentity', 'read', 'create', 'replace', 'remove', 'removeBatch', 'stat', 'readExternal', 'statExternal', 'walk',
  stageFile, stageFiles, syncPublishedDirectories,
]);

type DynamicStorageMethod = (this: DeltaStorage, ...args: unknown[]) => unknown;

function isDynamicStorageMethod(value: unknown): value is DynamicStorageMethod {
  return typeof value === 'function';
}

function credentialExpiration(credentials: UnityCatalogCredentials): number | undefined {
  const time = credentials.expiration_time;
  if (typeof time !== 'number' || !Number.isFinite(time) || time <= 0) {return;}
  return time < 100_000_000_000 ? time * 1000 : time;
}

function refreshingStorage(
  initial: RefreshingCredentials,
  refresh: () => Promise<RefreshingCredentials>,
): DeltaStorage {
  let active = initial.storage;
  let expiresAt = credentialExpiration(initial.credentials);
  let pending: Promise<void> | undefined;

  const current = async (): Promise<DeltaStorage> => {
    if (expiresAt === undefined || Date.now() + refreshSkew < expiresAt) {return active;}
    if (!pending) {
      const priorExpiration = expiresAt;
      pending = refresh().then((next) => {
        active = next.storage;
        expiresAt = credentialExpiration(next.credentials);
      }).catch((error: unknown) => {
        if (priorExpiration === undefined || Date.now() >= priorExpiration) {throw error;}
      }).finally(() => {pending = undefined;});
    }
    await pending;
    return active;
  };

  return new Proxy(initial.storage, {
    get(target, property) {
      const method: unknown = Reflect.get(target, property, target);
      if (!storageMethods.has(property) || !isDynamicStorageMethod(method)) {return method;}
      if (property === 'walk') {
        return async function* (...args: Parameters<NonNullable<DeltaStorage['walk']>>) {
          const storage = await current();
          const walk = storage.walk;
          if (!walk) {throw new DeltaError('UNSUPPORTED_FEATURE', 'Unity Catalog storage factory returned storage without walk support');}
          yield* walk.apply(storage, args);
        };
      }
      return async (...args: unknown[]) => {
        const storage = await current();
          const operation: unknown = Reflect.get(storage, property, storage);
          if (!isDynamicStorageMethod(operation)) {throw new DeltaError('INTERNAL_ERROR', 'Unity Catalog storage factory changed its storage capabilities');}
        return operation.apply(storage, args);
      };
    },
  });
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function requiredString(record: Record<string, unknown>, name: string): string {
  const value = record[name];
  if (typeof value !== 'string' || !value) {throw new DeltaError('INVALID_METADATA', `Unity Catalog response omitted ${name}`);}
  return value;
}

export class UnityCatalogClient {
  readonly #endpoint: URL;
  readonly #token: string | undefined;
  readonly #headers: HeaderValues | undefined;
  readonly #fetch: typeof fetch;

  constructor({ endpoint, token, headers, fetch: fetcher = fetch }: UnityCatalogClientOptions) {
    this.#endpoint = new URL(endpoint);
    if (!['http:', 'https:'].includes(this.#endpoint.protocol)) {throw new DeltaError('INVALID_ARGUMENT', 'Unity Catalog endpoint must use HTTP or HTTPS');}
    this.#endpoint.pathname = this.#endpoint.pathname.replace(/\/+$/, '');
    if (!this.#endpoint.pathname.endsWith('/api/2.1/unity-catalog')) {
      this.#endpoint.pathname += '/api/2.1/unity-catalog';
    }
    this.#token = token;
    this.#headers = headers;
    this.#fetch = fetcher;
  }

  async getTable(fullName: string, signal?: AbortSignal): Promise<UnityCatalogTable> {
    if (fullName.split('.').length !== 3 || fullName.split('.').some((part) => !part)) {
      throw new DeltaError('INVALID_ARGUMENT', 'Unity Catalog table names must use catalog.schema.table');
    }
    const url = this.#url(`tables/${encodeURIComponent(fullName)}`);
    const payload = await this.#request(url, { method: 'GET', ...(signal === undefined ? {} : { signal }) });
    if (!isRecord(payload)) {throw new DeltaError('INVALID_METADATA', 'Unity Catalog returned an invalid table response');}
    return {
      ...payload,
      table_id: requiredString(payload, 'table_id'),
      storage_location: requiredString(payload, 'storage_location'),
    };
  }

  async getTemporaryCredentials(
    tableId: string, operation: UnityCatalogOperation = 'READ', signal?: AbortSignal,
  ): Promise<UnityCatalogCredentials> {
    if (!tableId) {throw new DeltaError('INVALID_ARGUMENT', 'Unity Catalog table ID is required');}
    const url = this.#url('temporary-table-credentials');
    const payload = await this.#request(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ table_id: tableId, operation }),
      ...(signal === undefined ? {} : { signal }),
    });
    if (!isRecord(payload)) {throw new DeltaError('INVALID_METADATA', 'Unity Catalog returned invalid temporary credentials');}
    return payload;
  }

  async resolveTable(
    fullName: string, operation: UnityCatalogOperation = 'READ', signal?: AbortSignal,
  ): Promise<{ readonly table: UnityCatalogTable; readonly credentials: UnityCatalogCredentials }> {
    const table = await this.getTable(fullName, signal);
    const credentials = await this.getTemporaryCredentials(table.table_id, operation, signal);
    return { table, credentials };
  }

  openTable<const Schema extends DeltaSchema>(
    fullName: string, options: UnityCatalogOpenOptions<Schema> & { readonly table: { readonly schema: Schema } },
  ): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;
  openTable(fullName: string, options: UnityCatalogOpenOptions): Promise<DeltaTable>;
  async openTable(fullName: string, options: UnityCatalogOpenOptions): Promise<object> {
    const operation = options.operation ?? 'READ';
    const { table, credentials } = await this.resolveTable(fullName, operation);
    if (table.data_source_format !== undefined && table.data_source_format !== 'DELTA') {
      throw new DeltaError('INVALID_OPERATION', `Unity Catalog table is ${table.data_source_format}, not DELTA`);
    }
    const initial = { credentials, storage: await options.storage(table, credentials) };
    const storage = refreshingStorage(initial, async () => {
      const nextCredentials = await this.getTemporaryCredentials(table.table_id, operation);
      return { credentials: nextCredentials, storage: await options.storage(table, nextCredentials) };
    });
    return DeltaTable.open(storage, options.table ?? {});
  }

  #url(path: string): URL {
    const url = new URL(this.#endpoint);
    url.pathname = `${this.#endpoint.pathname}/${path}`;
    return url;
  }

  async #request(url: URL, init: RequestInit): Promise<unknown> {
    const headers = new Headers(this.#headers);
    if (this.#token) {headers.set('Authorization', `Bearer ${this.#token}`);}
    for (const [name, value] of new Headers(init.headers)) {headers.set(name, value);}
    const response = await fetchWithSafeRedirects(this.#fetch, url, { ...init, headers }, { crossOrigin: 'reject' });
    if (!response.ok) {
      const detail = await response.text().catch(() => '');
      const error = new DeltaError('IO_FAILURE', `Unity Catalog request failed (${response.status}): ${detail || url}`);
      Object.assign(error, { statusCode: response.status });
      throw error;
    }
    return response.json();
  }
}
