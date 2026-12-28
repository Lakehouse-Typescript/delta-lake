import { requireDefined } from './errors.js';
import { parseJsonNumberSource } from './json-number-source.js';
import { serializePartition } from './schema.js';

export class StatsNumber {
  constructor(readonly value: number, readonly source: string) {}
}

export function jsonStats(text: string, purpose: 'scan' | 'checkpoint'): unknown {
  try {
    // Scan bounds accept ordinary safe integers. Keep the original numeric
    // text for decimals, exponents, potentially unsafe integers and checkpoints.
    if (purpose === 'scan' && !/\d{16}|\d[.eE]/.test(text)) {return JSON.parse(text);}
    return parseJsonNumberSource(text, (value, source) => new StatsNumber(value, source));
  } catch {
    return undefined;
  }
}

export function rawJsonStatistics(text: string): unknown {
  return parseJsonNumberSource(text, (_value, source) => JSON.rawJSON(source));
}

export function decimalStatsText(value: string, scale: number): string | undefined {
  const parts = /^(-?)(\d+)(?:\.(\d+))?(?:e([+-]?\d+))?$/i.exec(value);
  if (!parts) {return;}
  const [, sign, integer, fraction = '', exponent = '0'] = parts;
  const digits = (requireDefined(integer) + fraction).replace(/^0+/, '') || '0';
  const shift = Number(exponent) + scale - fraction.length;
  if (digits === '0') {return '0';}
  if (Math.abs(shift) > digits.length + 38) {return;}
  let unscaled: string;
  if (shift >= 0) {
    unscaled = digits + '0'.repeat(shift);
  } else {
    const excess = -shift;
    if (excess > digits.length || !/^0*$/.test(digits.slice(-excess))) {return;}
    unscaled = digits.slice(0, -excess);
  }
  const padded = unscaled.padStart(scale + 1, '0');
  return scale ? sign + padded.slice(0, -scale) + '.' + padded.slice(-scale) : sign + padded;
}

export function timestampStatsText(value: unknown, type: 'timestamp' | 'timestamp_ntz'): string | undefined {
  return serializePartition(value, { name: '', type, nullable: true, metadata: {} })?.replace(' ', 'T');
}
