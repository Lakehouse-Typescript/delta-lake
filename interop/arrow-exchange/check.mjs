import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const cwd = fileURLToPath(new URL('.', import.meta.url));
const iceberg = process.env.ICEBERG_PACKAGE ?? 'iceberg-typescript@>=0.11.1';
execFileSync(process.execPath, [
  process.env.npm_execpath, 'install', '--no-save', '--no-audit', '--no-fund', '--ignore-scripts', iceberg,
], { cwd, stdio: 'inherit' });
await import('./run.mjs');
