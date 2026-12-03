import { DeltaError, requireDefined } from './errors.js';
import { isRecord, setRowValue } from './schema.js';
import type { Row } from './schema.js';

type ValueAt = (index: number) => unknown;
type RowAt = (index: number) => Row;
type RowFactory = (readers: readonly ValueAt[]) => RowAt;

const factories = new Map<string, RowFactory | undefined>();

export function projectRows(columns: readonly { name: string; get: ValueAt }[]): RowAt {
  const key = JSON.stringify(columns.map(({ name }) => name));
  if (!factories.has(key)) {
    let factory: RowFactory | undefined;
    if (columns.length <= 128) {
      // Column names are quoted property literals. The generated code only calls readers by position.
      const entries = columns.map(({ name }, slot) => {
        const property = name === '__proto__' ? '["__proto__"]' : JSON.stringify(name);
        return `${property}: readers[${slot}](index)`;
      });
      try {
        const generated: unknown = new Function('readers', `return (index) => ({${entries.join(',')}});`);
        if (typeof generated === 'function') {
          factory = (readers) => {
            const project: unknown = Reflect.apply(generated, undefined, [readers]);
            if (typeof project !== 'function') {throw new DeltaError('INTERNAL_ERROR', 'Unable to build a Delta row projector');}
            return (index) => {
              const row: unknown = Reflect.apply(project, undefined, [index]);
              if (!isRecord(row)) {throw new DeltaError('INTERNAL_ERROR', 'Delta row projector returned a non-row value');}
              return row;
            };
          };
        }
      } catch (error) {
        if (!(error instanceof EvalError)) {throw error;}
      }
    }
    if (factories.size >= 128) {factories.delete(requireDefined(factories.keys().next().value));}
    factories.set(key, factory);
  }
  const factory = factories.get(key);
  if (factory) {return factory(columns.map(({ get }) => get));}
  return (index) => {
    const row: Row = {};
    for (const { name, get } of columns) {setRowValue(row, name, get(index));}
    return row;
  };
}
