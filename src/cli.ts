#!/usr/bin/env node
import packageMetadata from '../package.json' with { type: 'json' };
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
  if (args.length === 1 && args[0] === '--version') {
    console.log(packageMetadata.version);
    return;
  }
  const invokedName = process.argv[1]?.split(/[\\/]/).pop();
  const cliName = invokedName === 'delta-ts' || invokedName === 'delta-typescript'
    ? invokedName
    : 'delta';
  const usage = `Usage: ${cliName} inspect <table-path> [--vacuum-preview]`;
  const [command, ...operands] = args;
  const isHelp = (arg: string) => arg === '--help' || arg === '-h';
  if (command === 'help' || (command && isHelp(command)) ||
      (command === 'inspect' && operands.some(isHelp))) {
    process.stdout.write(`${usage}

Inspect a Delta table and print a JSON report.

Options:
  --vacuum-preview  Preview eligible files and keep them intact
  -h, --help        Show this help
  --version         Print the installed version

Example:
  ${cliName} inspect ./warehouse/events --vacuum-preview
`);
    return;
  }
  if (command !== 'inspect') {
    const reason = command ? `Unknown command ${JSON.stringify(command)}` : 'Expected a command';
    throw new DeltaError('INVALID_ARGUMENT', `${reason}.\n${usage}`);
  }
  const unknown = operands.find((arg) => arg.startsWith('-') && arg !== '--vacuum-preview');
  if (unknown) {
    throw new DeltaError('INVALID_ARGUMENT', `Unknown option ${unknown}.\n${usage}`);
  }
  const includeVacuumPreview = operands.includes('--vacuum-preview');
  const [location, ...unexpected] = operands.filter((arg) => arg !== '--vacuum-preview');
  if (!location || unexpected.length) {
    throw new DeltaError('INVALID_ARGUMENT', `Expected one table path.\n${usage}`);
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
