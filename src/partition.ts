import { DeltaError } from './errors.js';
import { physicalName, type AddFile, type ColumnMappingMode } from './protocol.js';
import { own, parsePartition, serializePartition, type DeltaField, type Row } from './schema.js';

export function serializePartitionForWrite(value: unknown, field: DeltaField): string | null {
  const encoded = serializePartition(value, field);
  // Delta readers interpret empty binary partition values as SQL null.
  if (encoded === null && value !== null) {
    throw new DeltaError('INVALID_ARGUMENT', `Delta cannot distinguish an empty partition value from null for ${field.name}`);
  }
  return encoded;
}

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
      return JSON.stringify(columns.map(({ field }) => serializePartitionForWrite(own(row, field.name), field)));
    },
  };
}
