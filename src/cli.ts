#!/usr/bin/env node
import { realpathSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DeltaError } from './errors.js';
import { DeltaTable } from './table.js';

function jsonValue(_key: string, value: unknown): unknown {
  if (typeof value === 'bigint') {return value.toString();}
  if (value instanceof Date) {return value.toISOString();}
  return value;
}

export async function main(args = process.argv.slice(2)): Promise<void> {
  const [command, ...operands] = args;
  const includeVacuumPreview = operands.includes('--vacuum-preview');
  const positional = operands.filter((argument) => argument !== '--vacuum-preview');
  const [location, ...unexpected] = positional;
  if (command !== 'inspect' || !location || unexpected.length) {
    throw new DeltaError('INVALID_ARGUMENT', 'Usage: delta-lake inspect <table-path> [--vacuum-preview]');
  }
  const table = await DeltaTable.open(location);
  const [history, vacuumPreview] = await Promise.all([
    table.history({ limit: 20 }),
    includeVacuumPreview ? table.vacuumDryRun() : Promise.resolve(null),
  ]);
  const report = {
    location,
    version: table.version,
    schema: table.schema,
    history,
    files: table.files(),
    vacuumPreview,
  };
  process.stdout.write(`${JSON.stringify(report, jsonValue, 2)}\n`);
}

function isDirectInvocation(): boolean {
  const entry = process.argv[1];
  if (!entry) {return false;}
  try {return realpathSync(resolve(entry)) === fileURLToPath(import.meta.url);}
  catch {return false;}
}

if (isDirectInvocation()) {
  void main().catch((error: unknown) => {
    process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
    process.exitCode = 1;
  });
}
