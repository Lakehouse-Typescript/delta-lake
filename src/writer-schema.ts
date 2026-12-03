import { DeltaError } from './errors.js';
import { randomUUID } from 'node:crypto';
import { maximumColumnId, physicalName } from './protocol.js';
import { own, serializePartition } from './schema.js';
import type { AddFile, ColumnMappingMode } from './protocol.js';
import type { DeltaField, DeltaSchema, DeltaType, Row } from './schema.js';

export const changeField: DeltaField = { name: '_change_type', type: 'string', nullable: false, metadata: {} };

export const changeColumns = new Set(['_change_type', '_commit_version', '_commit_timestamp']);

export function checkChangeColumns(schema: DeltaSchema): void {
  if (schema.fields.some((field) => changeColumns.has(field.name.toLowerCase()))) {
    throw new DeltaError('INVALID_OPERATION', 'Reserved Change Data Feed column in table schema');
  }
}

export function assignMapping(schema: DeltaSchema, maxId: number): { schema: DeltaSchema; maxId: number } {
  const visit = (type: DeltaType): DeltaType => {
    if (typeof type === 'string') {return type;}
    if (type.type === 'array') {return { ...type, elementType: visit(type.elementType) };}
    if (type.type === 'map') {return { ...type, keyType: visit(type.keyType), valueType: visit(type.valueType) };}
    return { type: 'struct', fields: type.fields.map((field) => {
      if (maxId === maximumColumnId) {throw new DeltaError('INVALID_OPERATION', 'Delta column IDs are exhausted');}
      const id = ++maxId;
      return {
        ...field,
        metadata: { ...field.metadata, 'delta.columnMapping.id': id, 'delta.columnMapping.physicalName': `col-${randomUUID()}` },
        type: visit(field.type),
      };
    }) };
  };
  const mapped = visit(schema);
  if (typeof mapped === 'string' || mapped.type !== 'struct') {
    throw new DeltaError('INTERNAL_ERROR', 'Delta column mapping changed the schema root type');
  }
  return { schema: mapped, maxId };
}

export function checkFieldNames(schema: DeltaSchema, mapped: boolean): void {
  const visit = (type: DeltaType): void => {
    if (typeof type === 'string') {return;}
    if (type.type === 'array') {visit(type.elementType);}
    else if (type.type === 'map') {
      visit(type.keyType);
      visit(type.valueType);
    } else {
      for (const field of type.fields) {
        if (/[\0]/.test(field.name) || !mapped && /[ ,;{}()\n\t=]/.test(field.name) || !mapped && field.name === '__proto__') {
          throw new DeltaError('INVALID_OPERATION', `Invalid Delta write column name: ${field.name}`);
        }
        visit(field.type);
      }
    }
  };
  visit(schema);
}

export function partitionValuesFor(
  row: Row, partitions: readonly DeltaField[], mapping: ColumnMappingMode,
): AddFile['partitionValues'] {
  return Object.fromEntries(partitions.map((field) => [
    physicalName(field, mapping), serializePartition(own(row, field.name), field),
  ]));
}
