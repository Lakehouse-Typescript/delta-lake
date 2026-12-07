import { DeltaError } from './errors.js';
import { decimalType, validateSchema } from './schema.js';
import type { DeltaField, DeltaSchema, DeltaType } from './schema.js';

function writeBehavior(field: DeltaField): string {
  const metadata = field.metadata;
  if (metadata['delta.identity.allowExplicitInsert'] === false) {return 'identity always';}
  if (metadata['delta.identity.allowExplicitInsert'] === true) {return 'identity by default';}
  if (metadata.CURRENT_DEFAULT !== undefined) {return 'default';}
  if (metadata['delta.generationExpression'] !== undefined) {return 'generated';}
  return 'ordinary';
}

function mismatch(
  expected: DeltaType, actual: DeltaType, path: string, allowExtraFields: boolean,
): string | undefined {
  if (typeof expected === 'string' && typeof actual === 'string') {
    if (expected === actual) {return;}
    const left = decimalType(expected);
    const right = decimalType(actual);
    if (left && right && left.precision === right.precision && left.scale === right.scale) {return;}
    return `${path} has type ${actual}, expected ${expected}`;
  }
  if (typeof expected === 'string' || typeof actual === 'string' || expected.type !== actual.type) {
    return `${path} has a different Delta type`;
  }
  if (expected.type === 'array' && actual.type === 'array') {
    const element = `${path}.element`;
    return expected.containsNull === actual.containsNull ? mismatch(expected.elementType, actual.elementType, element, allowExtraFields)
      : `${element} has different nullability`;
  }
  if (expected.type === 'map' && actual.type === 'map') {
    const value = `${path}.value`;
    if (expected.valueContainsNull !== actual.valueContainsNull) {return `${value} has different nullability`;}
    return mismatch(expected.keyType, actual.keyType, `${path}.key`, allowExtraFields)
      ?? mismatch(expected.valueType, actual.valueType, value, allowExtraFields);
  }
  if (expected.type === 'struct' && actual.type === 'struct') {
    return fieldMismatch(expected, actual, path, allowExtraFields);
  }
}

function fieldMismatch(expected: DeltaSchema, actual: DeltaSchema, path: string, allowExtraFields: boolean): string | undefined {
  const fields = new Map(actual.fields.map((field) => [field.name, field]));
  for (const field of expected.fields) {
    const name = `${path}[${JSON.stringify(field.name)}]`;
    const found = fields.get(field.name);
    if (!found) {return `${name} is missing`;}
    if (field.nullable !== found.nullable) {return `${name} has different nullability`;}
    if (writeBehavior(field) !== writeBehavior(found)) {return `${name} has different write behavior`;}
    const difference = mismatch(field.type, found.type, name, allowExtraFields);
    if (difference) {return difference;}
    fields.delete(field.name);
  }
  if (!allowExtraFields && fields.size) {
    return `${path} contains unexpected columns: ${[...fields.keys()].map((name) => JSON.stringify(name)).join(', ')}`;
  }
}

export function assertSnapshotSchema(actual: DeltaSchema, expected: DeltaSchema): void {
  validateSchema(expected);
  const difference = fieldMismatch(expected, actual, 'schema', false);
  if (difference) {throw new DeltaError('INVALID_OPERATION', `Delta schema mismatch: ${difference}`);}
}

export function canRebaseSchema(expected: DeltaSchema, actual: DeltaSchema): boolean {
  return expected === actual || fieldMismatch(expected, actual, 'schema', true) === undefined;
}
