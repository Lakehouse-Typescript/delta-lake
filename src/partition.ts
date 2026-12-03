import { DeltaError } from './errors.js';
import { physicalName, type AddFile, type ColumnMappingMode } from './protocol.js';
import { own, parsePartition, serializePartition, type DeltaField, type Row } from './schema.js';

export function bindPartitionKey(fields: readonly DeltaField[], mode: ColumnMappingMode) {
  const columns = fields.map((field) => ({ field, name: physicalName(field, mode) }));
  return {
    forFile(values: AddFile['partitionValues']): string {
      return JSON.stringify(columns.map(({ field, name }) => {
        if (!Object.hasOwn(values, name) || values[name] === undefined) {
          throw new DeltaError('INVALID_ARGUMENT', `Missing Delta partition value for ${field.name}`);
        }
        return serializePartition(parsePartition(values[name], field), field);
      }));
    },
    forRow(row: Row): string {
      return JSON.stringify(columns.map(({ field }) => serializePartition(own(row, field.name), field)));
    },
  };
}
