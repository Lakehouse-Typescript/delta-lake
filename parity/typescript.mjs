import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { createTable, DeltaCommitOutcomeUnknownError, FileStorage, openTable } from '../dist/index.js';

function predicate([operation, column, value]) {
  return (row) => {
    if (operation === 'isnull') {return row[column] === null;}
    if (row[column] == null) {return false;}
    const expected = typeof row[column] === 'bigint' ? BigInt(value) : value;
    if (operation === 'eq') {return row[column] === expected;}
    if (operation === 'ge') {return row[column] >= expected;}
    throw new Error(`Unknown parity predicate: ${operation}`);
  };
}

async function streamAppend(path, { rows, transaction, interrupt }) {
  const failure = new Error('Interrupted stream');
  let consumed = false;
  let staged = false;
  class InterruptedStorage extends FileStorage {
    async create(key, bytes) {
      const created = await super.create(key, bytes);
      if (created && interrupt === 'after' && /^_delta_log\/\d{20}\.json$/.test(key)) {throw failure;}
      return created;
    }
  }
  function* batches() {
    consumed = true;
    for (const row of rows) {
      yield { rowCount: 1, columns: Object.fromEntries(Object.entries(row).map(([key, value]) => [key, [value]])) };
      if (interrupt === 'before' && staged) {throw failure;}
    }
  }
  const table = await openTable(new InterruptedStorage(path));
  try {
    const next = await table.appendBatches(batches(), {
      transaction, maxRowsPerFile: 1, onProgress: () => {staged = true;},
    });
    return { version: next.version, consumed };
  } catch (error) {
    if (error === failure) {return { interrupted: 'before', staged };}
    if (error instanceof DeltaCommitOutcomeUnknownError && error.cause === failure) {
      return { interrupted: 'after', version: error.version };
    }
    throw error;
  }
}

async function run({ op, path, ...args }) {
  if (op === 'stream_append') {return streamAppend(path, args);}
  if (op === 'create') {
    await createTable(path, args.schema, {
      rows: args.rows, partitionBy: args.partitions, appendOnly: args.appendOnly, changeDataFeed: args.cdf,
      deletionVectors: args.deletionVectors,
      name: args.name, description: args.description, maxRowsPerFile: args.maxRowsPerFile,
    });
    return;
  }
  if (op === 'snapshot') {
    const table = await openTable(path, {
      version: args.version, timestamp: args.timestamp, allowExternalFiles: args.allowExternalFiles,
    });
    const result = { version: table.version };
    if (args.schema) {result.schema = table.schema.fields.map(({ name, type, nullable }) => [name, type, nullable]);}
    if (args.metadata) {result.metadata = {
      partitions: table.metadata.partitionColumns, name: table.metadata.name ?? null,
      description: table.metadata.description ?? null, properties: table.metadata.configuration,
    };}
    if (args.files) {result.files = table.files().map(({ path, partitionValues }) => [path, partitionValues]);}
    if (args.rows !== false) {result.rows = await table.read({
      columns: args.columns, where: args.predicate && predicate(args.predicate), limit: args.limit,
    });}
    return result;
  }
  const table = await openTable(path);
  switch (op) {
    case 'append':
      return (await table.append(args.rows, { transaction: args.transaction ?? undefined, maxRowsPerFile: args.maxRowsPerFile })).version;
    case 'concurrent_append':
      return Promise.all(args.batches.map(async (rows) => (await table.append(rows)).version));
    case 'overwrite':
      return (await table.overwrite(args.rows, {
        ...(args.predicate && { where: predicate(args.predicate) }), dynamicPartitions: args.dynamic,
        schema: args.schema, partitionBy: args.partitions,
      })).version;
    case 'delete':
      return (await table.delete({ where: args.predicate ? predicate(args.predicate) : () => true })).version;
    case 'update':
      return (await table.update({ where: predicate(args.predicate), values: (row) => {
        const { field, add } = args.expression;
        return { [field]: typeof row[field] === 'bigint' ? row[field] + BigInt(add) : row[field] + add };
      } })).version;
    case 'merge':
      return (await table.merge(args.rows, {
        keys: args.keys, whenMatched: args.matched, whenNotMatched: args.unmatched,
      })).version;
    case 'merge_clauses':
      return (await table.merge(args.rows, { ...args.options, sourceSchema: args.schema })).version;
    case 'add_columns':
      return (await table.addColumns(args.fields)).version;
    case 'history':
      return (await table.history({ limit: args.limit })).map(({ version, operation }) => [version, operation]);
    case 'checkpoint':
      return table.checkpoint();
    case 'transaction':
      return table.transactionVersion(args.appId) ?? null;
    case 'changes': {
      const rows = await Array.fromAsync(table.changes(args.start, args.end));
      return rows.map(({ _commit_timestamp, ...row }) => ({
        ...row, _commit_timestamp: Number.isFinite(_commit_timestamp.getTime()),
      }));
    }
    case 'compact':
      return (await table.optimize()).version;
    case 'restore':
      return (await table.restore(args.version)).version;
    case 'set_properties':
      return (await table.setProperties(args.properties)).version;
    case 'vacuum':
      return table.vacuumDryRun({ retentionHours: args.hours, enforceRetention: args.enforce });
    default:
      throw new Error(`Unknown TypeScript parity operation: ${op}`);
  }
}

function parse(_key, value) {
  if (value && typeof value === 'object' && '$long' in value) {return BigInt(value.$long);}
  return value;
}

function serialize(_key, value) {
  if (typeof value === 'bigint') {return JSON.rawJSON(value.toString());}
  if (value instanceof Map) {return Object.fromEntries(value);}
  if (value instanceof Uint8Array) {return { $binary: Buffer.from(value).toString('base64') };}
  return value;
}

export async function respond(line) {
  try {
    const value = await run(JSON.parse(line, parse));
    return JSON.stringify({ ok: true, value: value ?? null }, serialize);
  } catch (error) {
    return JSON.stringify({
      ok: false, name: error.name, message: error.message, cause: error.cause?.message,
    });
  }
}

if (import.meta.main ?? process.argv[1] === fileURLToPath(import.meta.url)) {
  for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
    console.log(await respond(line));
  }
}
