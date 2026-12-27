import { DeltaError, requireDefined } from './errors.js';
import { md5 } from './md5.js';
import { readParquetRecords } from './parquet-file.js';
import { json, parseJson, versionNumber } from './protocol.js';
import type { Action } from './protocol.js';
import { isRecord } from './schema.js';
import type { Row } from './schema.js';
import { readStorage } from './storage.js';
import type { DeltaStorage, StorageEntry } from './storage.js';

export interface Checkpoint {
  readonly version: bigint;
  readonly files: readonly string[];
  readonly kind: 'classic' | 'uuid' | 'multipart';
}

const lastCheckpointPath = '_delta_log/_last_checkpoint';
const utf8 = new TextDecoder('utf-8', { fatal: true });
const encoder = new TextEncoder();

function checkpointChecksum(hint: Readonly<Record<string, unknown>>): string {
  const entries: [string, string][] = [];
  const quoted = (value: string) => '"' + encodeURIComponent(value).replace(/[!'()*]/g,
    (symbol) => '%' + symbol.charCodeAt(0).toString(16).toUpperCase()) + '"';
  const collect = (path: string, value: unknown): void => {
    if (Array.isArray(value)) {
      Array.from<unknown>(value).forEach((entry, index) => collect(path + '+' + index, entry));
    } else if (isRecord(value)) {
      for (const [key, entry] of Object.entries(value)) {collect(path + '+' + quoted(key), entry);}
    } else {
      entries.push([path, typeof value === 'string' ? quoted(value) : json(value)]);
    }
  };
  for (const [key, value] of Object.entries(hint)) {
    if (key !== 'checksum') {collect(quoted(key), value);}
  }
  entries.sort(([left], [right]) => {
    if (left < right) {return -1;}
    if (left > right) {return 1;}
    return 0;
  });
  const canonical = entries.map(([path, value]) => path + '=' + value).join(',');
  return md5(canonical);
}

export async function lastCheckpointVersion(storage: DeltaStorage): Promise<bigint | undefined> {
  try {
    const hint = parseJson(utf8.decode(await readStorage(storage, lastCheckpointPath)));
    if (!isRecord(hint) || typeof hint.version !== 'number' && typeof hint.version !== 'bigint') {return;}
    if (hint.checksum !== undefined && hint.checksum !== checkpointChecksum(hint)) {return;}
    return versionNumber(hint.version);
  } catch {
    // The marker is advisory. Ordinary discovery also handles missing or corrupt hints.
    return undefined;
  }
}

export async function publishLastCheckpoint(
  storage: DeltaStorage, hint: Readonly<Record<string, unknown>> & { version: bigint },
): Promise<void> {
  if (!storage.replace) {return;}
  try {
    const previous = await lastCheckpointVersion(storage);
    if (previous !== undefined && previous >= hint.version) {return;}
    const bytes = encoder.encode(json({ ...hint, checksum: checkpointChecksum(hint) }) + '\n');
    await storage.replace(lastCheckpointPath, bytes);
  } catch {
    // The immutable checkpoint remains discoverable without the marker.
  }
}

export function checkpoints(entries: readonly StorageEntry[]): Checkpoint[] {
  const single: Checkpoint[] = [];
  const multipart = new Map<string, { version: bigint; total: number; entries: Map<number, string> }>();

  for (const { name } of entries) {
    const classic = /^(\d{20})\.checkpoint\.parquet$/.exec(name);
    if (classic) {
      single.push({ version: BigInt(requireDefined(classic[1])), files: [name], kind: 'classic' });
      continue;
    }
    const uuid = /^(\d{20})\.checkpoint\.[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}\.(?:json|parquet)$/i.exec(name);
    if (uuid) {
      single.push({ version: BigInt(requireDefined(uuid[1])), files: [name], kind: 'uuid' });
      continue;
    }
    const part = /^(\d{20})\.checkpoint\.(\d{10})\.(\d{10})\.parquet$/.exec(name);
    if (!part) {continue;}
    const total = Number(part[3]);
    const index = Number(part[2]);
    if (total < 1 || index < 1 || index > total) {continue;}
    const key = `${part[1]}.${part[3]}`;
    const group = multipart.get(key) ?? { version: BigInt(requireDefined(part[1])), total, entries: new Map<number, string>() };
    group.entries.set(index, name);
    multipart.set(key, group);
  }

  for (const { version, total, entries } of multipart.values()) {
    if (entries.size === total) {
      single.push({ version, files: [...entries].sort(([a], [b]) => a - b).map(([, name]) => name), kind: 'multipart' });
    }
  }
  return single.sort((a, b) => {
    if (a.version === b.version) {return requireDefined(a.files[0]).localeCompare(requireDefined(b.files[0]));}
    return a.version > b.version ? -1 : 1;
  });
}

export async function loadCheckpoint(
  storage: DeltaStorage, checkpoint: Checkpoint, decodeLines: (bytes: Uint8Array, name: string) => Action[],
  normalize: (row: Row) => Action,
): Promise<Action[]> {
  const actions: Action[] = [];
  for (const filename of checkpoint.files) {
    const path = `_delta_log/${filename}`;
    if (filename.endsWith('.json')) {
      for (const action of decodeLines(await readStorage(storage, path), path)) {actions.push(action);}
    } else {
      for (const row of await readParquetRecords(storage, path)) {actions.push(normalize(row));}
    }
  }
  const metadata = actions.filter((action) => action.checkpointMetadata);
  const sidecars = actions.flatMap((action) => action.sidecar ? [action.sidecar] : []);
  if (checkpoint.kind === 'uuid' || metadata.length > 0 || sidecars.length > 0) {
    if (metadata.length !== 1 || versionNumber(requireDefined(requireDefined(metadata[0]).checkpointMetadata).version) !== checkpoint.version) {
      throw new DeltaError('INVALID_METADATA', 'Invalid V2 Delta checkpoint metadata');
    }
    if (checkpoint.kind === 'multipart' || !actions.some(({ protocol }) => protocol?.readerFeatures?.includes('v2Checkpoint'))) {
      throw new DeltaError('INVALID_METADATA', 'V2 Delta checkpoint requires the v2Checkpoint reader feature and a single checkpoint file');
    }
    if (sidecars.length && actions.some(({ add, remove }) => add || remove)) {
      throw new DeltaError('INVALID_METADATA', 'V2 Delta checkpoint mixes inline file actions and sidecars');
    }
  }

  const seen = new Set<string>();
  for (const { path } of sidecars) {
    const name = checkpointSidecarName(path);
    if (seen.has(name)) {throw new DeltaError('INVALID_METADATA', 'Duplicate Delta checkpoint sidecar');}
    seen.add(name);
    const rows = await readParquetRecords(storage, `_delta_log/_sidecars/${encodeURIComponent(name)}`);
    for (const row of rows) {
      const action = normalize(row);
      if (!action.add && !action.remove) {throw new DeltaError('INVALID_METADATA', 'Expected a file action in a Delta checkpoint sidecar');}
      actions.push(action);
    }
  }
  return actions;
}

export function checkpointSidecarName(path: string): string {
  // Sidecars are local to this checkpoint directory even when the log stores a URI.
  const encodedName = path.slice(path.lastIndexOf('/') + 1);
  const name = decodeURIComponent(encodedName);
  if (!/^[^/\\\0]+\.parquet$/i.test(name)) {throw new DeltaError('INVALID_METADATA', `Invalid Delta checkpoint sidecar: ${path}`);}
  return name;
}
