import assert from 'node:assert/strict';
import { cpus, tmpdir } from 'node:os';
import { mkdtemp, readFile, readdir, rm, stat } from 'node:fs/promises';
import { join } from 'node:path';

function positiveInteger(value, name, fallback) {
  const parsed = value === undefined ? fallback : Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new Error(`${name} must be a positive safe integer`);
  }
  return parsed;
}

async function packageVersion(path) {
  const metadata = JSON.parse(await readFile(path, 'utf8'));
  return metadata.version;
}

async function measureTable(path) {
  const totals = {
    files: 0,
    bytes: 0,
    dataFiles: 0,
    dataBytes: 0,
    transactionLogFiles: 0,
    transactionLogBytes: 0,
    metadataFiles: 0,
    metadataBytes: 0,
  };

  async function visit(directory, insideLog) {
    for (const entry of await readdir(directory, { withFileTypes: true })) {
      const entryPath = join(directory, entry.name);
      if (entry.isDirectory()) {
        await visit(entryPath, insideLog || entry.name === '_delta_log');
      } else if (entry.isFile()) {
        const bytes = (await stat(entryPath)).size;
        totals.files++;
        totals.bytes += bytes;
        if (insideLog) {
          totals.transactionLogFiles++;
          totals.transactionLogBytes += bytes;
        } else if (entry.name.endsWith('.parquet')) {
          totals.dataFiles++;
          totals.dataBytes += bytes;
        } else {
          totals.metadataFiles++;
          totals.metadataBytes += bytes;
        }
      }
    }
  }

  await visit(path, false);
  return totals;
}

function rowsFrom(start, count) {
  return Array.from({ length: count }, (_, offset) => {
    const id = start + offset;
    return {
      transfer_id: BigInt(id),
      source_id: BigInt(id % 125_000),
      destination_id: BigInt((id * 37 + 11) % 125_000),
      amount_cents: BigInt((id * 13) % 100_000),
      currency: ['USD', 'EUR', 'GBP', 'JPY'][id % 4],
      event_type: ['authorization', 'capture', 'refund', 'settlement'][Math.floor(id / 4) % 4],
    };
  });
}

const rowCount = positiveInteger(process.argv[2], 'rowCount', 900_000);
const chunkSize = positiveInteger(process.argv[3], 'chunkSize', 50_000);
const maxRowsPerFile = positiveInteger(process.argv[4], 'maxRowsPerFile', 100_000);
const rowGroupSizeBytes = 128 * 1024 * 1024;
const pageSizeBytes = 1024 * 1024;
const pageRowLimit = 20_000;
const icebergEntry = new URL('../../iceberg-typescript/dist/entrypoints/table.js', import.meta.url);
const deltaEntry = new URL('../dist/index.js', import.meta.url);
const { LocalTable } = await import(icebergEntry.href);
const { createTable } = await import(deltaEntry.href);
const icebergPackageVersion = await packageVersion(new URL('../../iceberg-typescript/package.json', import.meta.url));
const deltaPackageVersion = await packageVersion(new URL('../package.json', import.meta.url));
const root = await mkdtemp(join(tmpdir(), 'lakehouse-storage-benchmark-'));

const icebergSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'transfer_id', type: 'long', required: true },
    { id: 2, name: 'source_id', type: 'long', required: true },
    { id: 3, name: 'destination_id', type: 'long', required: true },
    { id: 4, name: 'amount_cents', type: 'long', required: true },
    { id: 5, name: 'currency', type: 'string', required: true },
    { id: 6, name: 'event_type', type: 'string', required: true },
  ],
};
const deltaSchema = {
  type: 'struct',
  fields: [
    { name: 'transfer_id', type: 'long', nullable: false, metadata: {} },
    { name: 'source_id', type: 'long', nullable: false, metadata: {} },
    { name: 'destination_id', type: 'long', nullable: false, metadata: {} },
    { name: 'amount_cents', type: 'long', nullable: false, metadata: {} },
    { name: 'currency', type: 'string', nullable: false, metadata: {} },
    { name: 'event_type', type: 'string', nullable: false, metadata: {} },
  ],
};

async function verifyRows(iceberg, delta) {
  let icebergRows = 0;
  for await (const _row of iceberg.scan({ columns: ['transfer_id'] })) {icebergRows++;}
  let deltaRows = 0;
  for await (const batch of delta.scanColumnar({ columns: ['transfer_id'], batchSize: 16_384 })) {
    deltaRows += batch.rowCount;
  }
  assert.equal(icebergRows, rowCount);
  assert.equal(deltaRows, rowCount);
}

async function runProfile(name, matchedSettings) {
  const profilePath = join(root, name);
  const icebergPath = join(profilePath, 'iceberg');
  const deltaPath = join(profilePath, 'delta');
  const icebergProperties = matchedSettings ? {
    'write.parquet.compression-codec': 'snappy',
    'write.parquet.page-version': 'v2',
    'write.parquet.row-group-size-bytes': String(rowGroupSizeBytes),
    'write.parquet.page-size-bytes': String(pageSizeBytes),
    'write.parquet.page-row-limit': String(pageRowLimit),
  } : undefined;
  const deltaProperties = matchedSettings ? {
    'delta.parquet.compression.codec': 'snappy',
    'delta.parquet.format.version': '2.0.0',
    'delta.parquet.row-group-size-bytes': String(rowGroupSizeBytes),
    'delta.parquet.page-size-bytes': String(pageSizeBytes),
    'delta.parquet.page-row-limit': String(pageRowLimit),
  } : undefined;

  let iceberg = await LocalTable.create(icebergPath, icebergSchema, {
    formatVersion: 2,
    ...(icebergProperties === undefined ? {} : { properties: icebergProperties }),
  });
  let delta = await createTable(deltaPath, deltaSchema, { rows: [] });
  if (deltaProperties !== undefined) {delta = await delta.setProperties(deltaProperties);}

  const started = performance.now();
  for (let start = 0; start < rowCount; start += chunkSize) {
    const batch = rowsFrom(start, Math.min(chunkSize, rowCount - start));
    iceberg = await iceberg.append(batch, { maxRowsPerFile });
    delta = await delta.append(batch, { maxRowsPerFile });
  }
  const writeElapsedMs = Math.round(performance.now() - started);
  await verifyRows(iceberg, delta);

  return {
    settings: matchedSettings ? {
      compression: 'snappy',
      pageVersion: 2,
      rowGroupSizeBytes,
      pageSizeBytes,
      pageRowLimit,
      maxRowsPerFile,
    } : { writerDefaults: true, maxRowsPerFile },
    writeElapsedMs,
    tables: {
      iceberg: await measureTable(icebergPath),
      delta: await measureTable(deltaPath),
    },
  };
}

try {
  const defaults = await runProfile('defaults', false);
  const matched = await runProfile('matched', true);
  console.log(JSON.stringify({
    status: 'passed',
    runtime: process.version,
    platform: `${process.platform}-${process.arch}`,
    cpuModel: cpus()[0]?.model,
    versions: { iceberg: icebergPackageVersion, delta: deltaPackageVersion },
    workload: { rowCount, chunkSize, maxRowsPerFile },
    profiles: { defaults, matched },
  }, null, 2));
} finally {
  await rm(root, { recursive: true, force: true });
}
