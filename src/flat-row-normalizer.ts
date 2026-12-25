import { DeltaError, requireDefined } from './errors.js';
import { projectRows } from './row-projection.js';
import { compileGeneratedFunction } from './generated-function.js';
import { isRowRecord, maxLong, minLong, normalizeField, normalizeValue, rowNormalizer } from './schema.js';
import type { DeltaSchema, Row } from './schema.js';

type Normalize = (row: Row, values: unknown[]) => void;
type ColumnBinder = (columns: unknown[][]) => (row: Row, at: number) => void;

const rowPlans = new Map<string, Normalize | undefined>();
const columnPlans = new Map<string, ColumnBinder | undefined>();

function compile(schema: DeltaSchema, toColumns: true): ColumnBinder | undefined;
function compile(schema: DeltaSchema, toColumns: false): Normalize | undefined;
function compile(schema: DeltaSchema, toColumns: boolean): ColumnBinder | Normalize | undefined {
  // Quote schema names so generated readers can only access literal properties.
  const names = schema.fields.map(({ name }) => name);
  const reads = schema.fields.map(({ name, type, nullable }, index) => {
    const key = JSON.stringify(name);
    const value = `value${index}`;
    const number = `typeof ${value} === 'number'`;
    let valid = 'false';
    if (type === 'long') {
      valid = `(${number} && Number.isSafeInteger(${value})) || (typeof ${value} === 'bigint' && ${value} >= lower && ${value} <= upper)`;
    } else if (type === 'integer') {valid = `${number} && (${value} | 0) === ${value}`;}
    else if (type === 'string') {valid = `typeof ${value} === 'string'`;}
    const normalized = nullable ? `(${value} == null ? null : coerce(${value}, ${JSON.stringify(type)}, true))`
      : `coerce(${value}, ${JSON.stringify(type)}, false)`;
    const result = `${valid} ? ${value} : ${normalized}`;
    return `
      slot = ${index};
      const ${value} = hasOwn(row, ${key}) ? row[${key}] : undefined;
      ${toColumns ? `column${index}[at] = ${result};` : `values[${index}] = ${result};`}
    `;
  });
  const keyChecks = names.map((name, index) => `keys[${index}] !== ${JSON.stringify(name)}`).join(' || ');
  const body = `
      if (!isRowRecord(row)) throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta row object');
      const keys = Object.keys(row);
      if (keys.length !== names.length${keyChecks ? ` || ${keyChecks}` : ''}) {
        for (const key of keys) if (!known.has(key)) throw new DeltaError('INVALID_ARGUMENT', 'Unknown Delta column: ' + key);
      }
      let slot = 0;
      try {
        ${reads.join('\n')}
      } catch (error) {
        throw new DeltaError('INVALID_ARGUMENT', 'Column ' + names[slot] + ': ' + (error instanceof Error ? error.message : String(error)), { cause: error });
      }
  `;
  const bind = names.map((_, index) => `const column${index} = columns[${index}];`).join('\n');
  const createFactory = compileGeneratedFunction(
    ['DeltaError', 'coerce', 'hasOwn', 'lower', 'upper', 'isRowRecord'], `
      const names = ${JSON.stringify(names)};
      const known = new Set(names);
      return ${toColumns ? `(columns) => { ${bind} return (row, at) => { ${body} }; }` : `(row, values) => { ${body} }`};
    `,
  );
  if (!createFactory) {return;}
  const generated: unknown = Reflect.apply(
    createFactory, undefined, [DeltaError, normalizeValue, Object.hasOwn, minLong, maxLong, isRowRecord],
  );
  if (typeof generated !== 'function') {return;}
  if (toColumns) {
    return (columns: unknown[][]) => {
      const normalize: unknown = Reflect.apply(generated, undefined, [columns]);
      if (typeof normalize !== 'function') {throw new DeltaError('INTERNAL_ERROR', 'Unable to build Delta column normalizer');}
      return (row: Row, at: number) => {Reflect.apply(normalize, undefined, [row, at]);};
    };
  }
  return (row, values) => {Reflect.apply(generated, undefined, [row, values]);};
}

function keyFor(schema: DeltaSchema): string | undefined {
  if (schema.fields.length > 16) {return;}
  const key = JSON.stringify(schema.fields.map(({ name, type, nullable }) => [name, type, nullable]));
  if (key.length <= 2048) {return key;}
}

export function flatColumnNormalizer(schema: DeltaSchema): ColumnBinder | undefined {
  const key = keyFor(schema);
  if (key === undefined) {return;}
  if (!columnPlans.has(key)) {
    if (columnPlans.size >= 128) {columnPlans.delete(requireDefined(columnPlans.keys().next().value));}
    columnPlans.set(key, compile(schema, true));
  }
  return columnPlans.get(key);
}

export function flatRowNormalizer(schema: DeltaSchema): Normalize {
  const key = keyFor(schema);
  if (key !== undefined && !rowPlans.has(key)) {
    if (rowPlans.size >= 128) {rowPlans.delete(requireDefined(rowPlans.keys().next().value));}
    rowPlans.set(key, compile(schema, false));
  }
  const plan = key !== undefined ? rowPlans.get(key) : undefined;
  if (plan) {return plan;}

  const known = new Set(schema.fields.map(({ name }) => name));
  return (row, values) => {
    if (!isRowRecord(row)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a Delta row object');}
    for (const name of Object.keys(row)) {if (!known.has(name)) {throw new DeltaError('INVALID_ARGUMENT', `Unknown Delta column: ${name}`);}}
    for (let column = 0; column < schema.fields.length; column++) {values[column] = normalizeField(row, requireDefined(schema.fields[column]), true);}
  };
}

export function normalizeReplacement(schema: DeltaSchema): (row: Row) => Row {
  if (schema.fields.length > 16 || schema.fields.some(({ type }) => type !== 'long' && type !== 'integer' && type !== 'string')) {
    return rowNormalizer(schema);
  }
  const values = new Array<unknown>(schema.fields.length);
  const normalize = flatRowNormalizer(schema);
  const row = projectRows(schema.fields.map(({ name }, index) => ({ name, get: () => values[index] })));
  return (input) => {
    normalize(input, values);
    return row(0);
  };
}
