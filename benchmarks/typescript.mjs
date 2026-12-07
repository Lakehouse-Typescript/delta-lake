import { createHash } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { createInterface } from 'node:readline';
import { createTable, openTable } from '../dist/index.js';

function canonical(value) {
  if (typeof value === 'bigint' || typeof value === 'number' && Number.isInteger(value)) {return String(value);}
  if (value instanceof Uint8Array) {return { binary: Buffer.from(value).toString('base64') };}
  if (Array.isArray(value)) {return value.map(canonical);}
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonical(value[key])]));
  }
  return value;
}

function fingerprint(rows, columns) {
  const values = rows.map((row) => JSON.stringify(columns.map((column) => canonical(row[column]))));
  values.sort();
  const hash = createHash('sha256');
  for (const row of values) {hash.update(row).update('\n');}
  return [values.length, hash.digest('hex')];
}

async function execute({ kind, path, table, schema, scanColumns, caseSpec, rows, vectors, storageOptions }) {
  const { limit, where, version } = caseSpec;
  switch (kind) {
    case 'open': {
      const opened = await openTable(path, { ...storageOptions, version });
      return [opened.schema.fields.map(({ name }) => name), Number(opened.version)];
    }
    case 'history': return (await table.history({ limit })).map(({ version, operation }) => [Number(version), operation]);
    case 'files': return table.files().map(({ path }) => path).sort();
    case 'read': return table.read({ columns: scanColumns, where, limit });
    case 'create': await createTable(path, schema, { ...storageOptions, rows, columnar: vectors }); return;
    case 'append': await table.appendColumnar(vectors); return;
    case 'overwrite':
      if (vectors) {await table.overwriteColumnar(vectors);}
      else {await table.overwrite(rows, { dynamicPartitions: true });}
      return;
    case 'delete': await table.delete({ where }); return;
    case 'update': await table.update({ where, values: (row) => ({ value: row.value + 17n }) }); return;
    case 'merge': await table.merge(rows, { keys: ['id'] }); return;
    case 'evolve': await table.addColumns([{ name: 'campaign', type: 'string', nullable: true, metadata: {} }]); return;
    case 'checkpoint': await table.checkpoint(); return;
    case 'compact': await table.optimize({ copyRowGroups: true }); return;
    case 'vacuum': return (await table.vacuumDryRun({ retentionHours: 0, enforceRetention: false })).sort();
    case 'restore': await table.restore(version); return;
    default: throw new Error(`Unknown workload kind ${kind}`);
  }
}

let prepared;
for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
  try {
    const request = JSON.parse(line);
    if (request.command === 'prepare') {
      const { kind } = request.caseSpec;
      const storageOptions = { syncWrites: request.syncWrites ?? false };
      const table = kind === 'open' || kind === 'create' ? undefined : await openTable(request.path, storageOptions);
      let vectors;
      if (request.inputColumns !== undefined) {
        const columns = Object.fromEntries(request.schema.fields.map(({ name, type }) => {
          const values = request.inputColumns[name];
          const signedInt32 = (type === 'integer' || type === 'long')
            && values.every((value) => typeof value === 'number' && (value | 0) === value);
          return [name, signedInt32 ? Int32Array.from(values) : values];
        }));
        vectors = { rowCount: request.rowCount, columns };
      }
      prepared = { ...request, kind, table, vectors, storageOptions };
      console.log(JSON.stringify({ ok: true }));
    } else if (request.command === 'measure') {
      const start = performance.now();
      const result = await execute(prepared);
      const ms = performance.now() - start;
      const value = prepared.kind === 'read' ? fingerprint(result, prepared.scanColumns) : result;
      console.log(JSON.stringify({ ok: true, ms, value }));
    } else {
      throw new Error(`Unknown benchmark command ${request.command}`);
    }
  } catch (error) {
    console.log(JSON.stringify({ ok: false, error: error.stack }));
  }
}
