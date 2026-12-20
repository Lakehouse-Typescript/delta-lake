import { tokens, type Token } from './expression-tokens.js';
import { own, type DeltaSchema, type Row } from './schema.js';

interface JoinKey {
  source: string;
  target: string;
  nullSafe: boolean;
}

type SourceEntry = readonly [number, Row];

function fieldName(token: Token | undefined): string | undefined {
  return token?.kind === 'word' || token?.kind === 'name' ? token.text : undefined;
}

function joinKey(parts: readonly Token[], offset: number, source: DeltaSchema, target: DeltaSchema): JoinKey | undefined {
  const left = fieldName(parts[offset])?.toLowerCase();
  const right = fieldName(parts[offset + 4])?.toLowerCase();
  const leftName = fieldName(parts[offset + 2]);
  const rightName = fieldName(parts[offset + 6]);
  const operator = parts[offset + 3];
  if (!leftName || !rightName || !operator || !joinSyntax(parts, offset, left, right, operator)) {return;}
  const sourceName = left === 'source' ? leftName : rightName;
  const targetName = left === 'target' ? leftName : rightName;
  const sourceField = source.fields.find(({ name }) => name.toLowerCase() === sourceName.toLowerCase());
  const targetField = target.fields.find(({ name }) => name.toLowerCase() === targetName.toLowerCase());
  if (!sourceField || !targetField || typeof sourceField.type !== 'string' || sourceField.type !== targetField.type
    || ['binary', 'variant', 'void'].includes(sourceField.type)) {return;}
  return { source: sourceField.name, target: targetField.name, nullSafe: operator.text === '<=>' };
}

function joinSyntax(parts: readonly Token[], offset: number, left: string | undefined, right: string | undefined, operator: Token): boolean {
  const aliases = left === 'source' && right === 'target' || left === 'target' && right === 'source';
  const conjunction = offset === 0 || parts[offset - 1]?.kind === 'word' && parts[offset - 1]?.text.toLowerCase() === 'and';
  return aliases && conjunction && parts[offset + 1]?.text === '.' && parts[offset + 5]?.text === '.'
    && operator.kind === 'symbol' && ['=', '==', '<=>'].includes(operator.text);
}

function joinKeys(sql: string, source: DeltaSchema, target: DeltaSchema): JoinKey[] | undefined {
  const parts = tokens(sql);
  if (parts.length % 8 !== 7) {return;}
  const keys: JoinKey[] = [];
  for (let offset = 0; offset < parts.length; offset += 8) {
    const key = joinKey(parts, offset, source, target);
    if (!key) {return;}
    keys.push(key);
  }
  return keys;
}

const surrogate = /[\uD800-\uDFFF]/;
const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { ignoreBOM: true });

function keyFor(row: Row, keys: readonly JoinKey[], side: 'source' | 'target'): string | null | undefined {
  const values: string[] = [];
  for (const key of keys) {
    const value = own(row, key[side]);
    if (value == null) {
      if (!key.nullSafe) {return;}
      values.push('null');
    } else if (typeof value === 'string') {
      values.push(`s${surrogate.test(value) ? decoder.decode(encoder.encode(value)) : value}`);
    } else if (typeof value === 'number') {values.push(`n${value}`);}
    else if (typeof value === 'bigint') {values.push(`b${value}`);}
    else if (typeof value === 'boolean') {values.push(`v${value}`);}
    else {return null;}
  }
  return JSON.stringify(values);
}

export function mergeCandidates(sql: string, sourceSchema: DeltaSchema, targetSchema: DeltaSchema, source: readonly Row[]) {
  const entries = source.map((row, index): SourceEntry => [index, row]);
  const keys = joinKeys(sql, sourceSchema, targetSchema);
  if (!keys) {return (_target: Row): readonly SourceEntry[] => entries;}
  const index = new Map<string, SourceEntry[]>();
  for (const entry of entries) {
    const key = keyFor(entry[1], keys, 'source');
    if (key === null) {return (_target: Row): readonly SourceEntry[] => entries;}
    if (key === undefined) {continue;}
    const group = index.get(key);
    if (group) {group.push(entry);}
    else {index.set(key, [entry]);}
  }
  return (target: Row): readonly SourceEntry[] => {
    const key = keyFor(target, keys, 'target');
    if (key === null) {return entries;}
    return key === undefined ? [] : index.get(key) ?? [];
  };
}
