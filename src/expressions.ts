import { DeltaError, requireDefined } from './errors.js';
import { bindCompare, checkConstraint, compile, coerceValue, sqlType, sqlValue, validateAssignment } from './expression-parser.js';
import type { Expression, SqlValue } from './expression-parser.js';
export { checkConstraint };
import type { Metadata, Protocol } from './protocol.js';
import {
  checkRow, maxLong, minLong, normalizeValue, own, setRowValue,
  type DeltaField, type DeltaSchema, type DeltaType, type Row
} from './schema.js';

export const DEFAULT = Symbol('Delta DEFAULT');
const identityRowSymbol: unique symbol = Symbol('Delta identity row');

export interface WriteExpressions {
  insert(row: Row): Row;
  update(previous: Row, patch: Readonly<Row>): Row;
  preserve(row: Row): Row;
  identitySchema(): DeltaSchema | undefined;
}

const identityMetadataKeys = new Set([
  'delta.identity.start', 'delta.identity.step', 'delta.identity.allowExplicitInsert', 'delta.identity.highWaterMark',
]);

export function hasIdentityMetadata(type: DeltaType): boolean {
  if (typeof type === 'string') {return false;}
  if (type.type === 'array') {return hasIdentityMetadata(type.elementType);}
  if (type.type === 'map') {return hasIdentityMetadata(type.keyType) || hasIdentityMetadata(type.valueType);}
  return type.fields.some((field) => Object.keys(field.metadata).some((key) => key.startsWith('delta.identity.'))
    || hasIdentityMetadata(field.type));
}

function identityLong(value: unknown, name: string, column: string): bigint {
  let result: bigint | undefined;
  if (typeof value === 'bigint') {result = value;}
  else if (typeof value === 'number' && Number.isSafeInteger(value)) {result = BigInt(value);}
  if (result === undefined || result < minLong || result > maxLong) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta identity ${name} on ${column}`);
  }
  return result;
}

function supports(protocol: Protocol, feature: string, legacy: number): boolean {
  return protocol.minWriterVersion === 7 ? protocol.writerFeatures?.includes(feature) === true
    : protocol.minWriterVersion >= legacy;
}

function invariantSql(value: unknown): unknown {
  if (typeof value !== 'string') {throw new DeltaError('INVALID_ARGUMENT', 'Invalid Delta invariant expression');}
  return own(own(JSON.parse(value), 'expression'), 'expression');
}

interface IdentityDefinition {
  start: bigint;
  step: bigint;
  allowExplicitInsert: boolean;
  highWaterMark?: bigint;
  generatedHighWaterMark?: bigint;
}

interface GeneratedDefinition {
  readonly field: DeltaField;
  readonly expression: Expression;
  readonly references: ReadonlySet<string>;
}

interface WriteMetadata {
  readonly defaults: Map<string, SqlValue>;
  readonly generated: Map<string, GeneratedDefinition>;
  readonly identities: Map<string, IdentityDefinition>;
  readonly checks: ((row: Row) => void)[];
}

interface WriteMetadataContext extends WriteMetadata {
  readonly protocol: Protocol;
  readonly metadata: Metadata;
  readonly schema: DeltaSchema;
  readonly partitionColumns: ReadonlySet<string>;
}

function collectIdentity(field: DeltaField, path: readonly string[], name: string, context: WriteMetadataContext): void {
  const { metadata } = field;
  const keys = Object.keys(metadata).filter((key) => key.startsWith('delta.identity.'));
  if (!keys.length) {return;}
  if (!supports(context.protocol, 'identityColumns', 6)) {throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported Delta identity column: ${name}`);}
  if (path.length || field.type !== 'long' || context.partitionColumns.has(field.name)) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta identity column: ${name}`);
  }
  if (keys.some((key) => !identityMetadataKeys.has(key))) {throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported Delta identity metadata on ${name}`);}
  const required = ['delta.identity.start', 'delta.identity.step', 'delta.identity.allowExplicitInsert'];
  if (required.some((key) => !Object.hasOwn(metadata, key))
    || keys.some((key) => key !== 'delta.identity.highWaterMark' && !required.includes(key))) {
    throw new DeltaError('INVALID_METADATA', `Inconsistent Delta identity metadata on ${name}`);
  }
  if (Object.hasOwn(metadata, 'CURRENT_DEFAULT') || Object.hasOwn(metadata, 'delta.generationExpression')) {
    throw new DeltaError('INVALID_ARGUMENT', `Delta identity column cannot have a default or generated expression: ${name}`);
  }
  const start = identityLong(metadata['delta.identity.start'], 'start', name);
  const step = identityLong(metadata['delta.identity.step'], 'step', name);
  if (step === 0n) {throw new DeltaError('INVALID_ARGUMENT', `Delta identity step cannot be zero: ${name}`);}
  const allowExplicitInsert = metadata['delta.identity.allowExplicitInsert'];
  if (typeof allowExplicitInsert !== 'boolean') {throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta identity allowExplicitInsert on ${name}`);}
  const highWaterMark = Object.hasOwn(metadata, 'delta.identity.highWaterMark')
    ? identityLong(metadata['delta.identity.highWaterMark'], 'highWaterMark', name) : undefined;
  const beforeStart = highWaterMark !== undefined && (step > 0n ? highWaterMark < start : highWaterMark > start);
  if (highWaterMark !== undefined && !beforeStart && (highWaterMark - start) % step !== 0n) {
    throw new DeltaError('INVALID_ARGUMENT', `Invalid Delta identity highWaterMark on ${name}`);
  }
  context.identities.set(field.name, {
    start, step, allowExplicitInsert,
    ...(highWaterMark === undefined ? {} : { highWaterMark }),
  });
}

function collectInvariant(field: DeltaField, name: string, context: WriteMetadataContext): void {
  const expression = field.metadata['delta.invariants'];
  if (expression === undefined) {return;}
  if (!supports(context.protocol, 'invariants', 2)) {throw new DeltaError('INVALID_METADATA', `Delta protocol does not enable column invariant ${name}`);}
  context.checks.push(checkConstraint(invariantSql(expression), context.schema, name));
}

function collectDefault(field: DeltaField, path: readonly string[], name: string, context: WriteMetadataContext): void {
  const source = field.metadata.CURRENT_DEFAULT;
  if (source === undefined) {return;}
  if (path.length || typeof field.type !== 'string' || !supports(context.protocol, 'allowColumnDefaults', 8)) {
    throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported Delta default column: ${name}`);
  }
  if (context.identities.has(field.name)) {throw new DeltaError('INVALID_ARGUMENT', `Delta identity column cannot have a default: ${name}`);}
  const compiled = compile(source, context.schema, `default column ${name}`);
  if (compiled.references.size) {throw new DeltaError('INVALID_ARGUMENT', `Delta default expression references another column: ${name}`);}
  validateAssignment(compiled.expression, field.type);
  const value = coerceValue(compiled.expression.read({}), field.type);
  normalizeValue(value, field.type, field.nullable);
  context.defaults.set(field.name, value);
}

function collectGenerated(field: DeltaField, path: readonly string[], name: string, context: WriteMetadataContext): void {
  const source = field.metadata['delta.generationExpression'];
  if (source === undefined) {return;}
  if (path.length || typeof field.type !== 'string' || field.type === 'binary' || field.type === 'variant'
    || !supports(context.protocol, 'generatedColumns', 4)) {
    throw new DeltaError('UNSUPPORTED_FEATURE', `Unsupported Delta generated column: ${name}`);
  }
  if (context.identities.has(field.name)) {throw new DeltaError('INVALID_ARGUMENT', `Delta identity column cannot have a generated expression: ${name}`);}
  if (context.defaults.has(field.name)) {throw new DeltaError('INVALID_ARGUMENT', `Delta column has both a default and a generated expression: ${name}`);}
  const compiled = compile(source, context.schema, `generated column ${name}`);
  validateAssignment(compiled.expression, field.type);
  context.generated.set(field.name, { field, ...compiled });
}

function visitMetadataType(type: DeltaType, path: readonly string[], context: WriteMetadataContext): void {
  if (typeof type === 'string') {return;}
  if (type.type === 'array') {visitMetadataType(type.elementType, [...path, 'element'], context); return;}
  if (type.type === 'map') {
    visitMetadataType(type.keyType, [...path, 'key'], context);
    visitMetadataType(type.valueType, [...path, 'value'], context);
    return;
  }
  for (const field of type.fields) {
    const fieldPath = [...path, field.name];
    const name = fieldPath.join('.');
    collectIdentity(field, path, name, context);
    collectInvariant(field, name, context);
    collectDefault(field, path, name, context);
    collectGenerated(field, path, name, context);
    visitMetadataType(field.type, fieldPath, context);
  }
}

function collectWriteMetadata(protocol: Protocol, metadata: Metadata, schema: DeltaSchema): WriteMetadata {
  const context: WriteMetadataContext = {
    protocol, metadata, schema,
    defaults: new Map<string, SqlValue>(), generated: new Map<string, GeneratedDefinition>(),
    identities: new Map<string, IdentityDefinition>(), checks: [],
    partitionColumns: new Set(metadata.partitionColumns),
  };
  for (const [name, sql] of Object.entries(metadata.configuration)) {
    if (!name.startsWith('delta.constraints.')) {continue;}
    if (!supports(protocol, 'checkConstraints', 3)) {throw new DeltaError('INVALID_METADATA', `Delta protocol does not enable CHECK constraint ${name}`);}
    context.checks.push(checkConstraint(sql, schema, name.slice('delta.constraints.'.length)));
  }
  visitMetadataType(schema, [], context);
  return context;
}

export function bindWriteExpressions(protocol: Protocol, metadata: Metadata, schema: DeltaSchema): WriteExpressions | undefined {
  const { defaults, generated, identities, checks } = collectWriteMetadata(protocol, metadata, schema);
  if (!defaults.size && !generated.size && !identities.size && !checks.length) {return;}
  const order: NonNullable<ReturnType<typeof generated.get>>[] = [];
  const active = new Set<string>();
  const seen = new Set<string>();
  function generate(name: string): void {
    const item = generated.get(name);
    if (!item || seen.has(name)) {return;}
    if (active.has(name)) {throw new DeltaError('INVALID_ARGUMENT', `Circular Delta generated expression on column ${name}`);}
    active.add(name);
    for (const dependency of item.references) {generate(dependency);}
    active.delete(name);
    seen.add(name);
    order.push(item);
  }
  for (const name of generated.keys()) {generate(name);}

  const fields = schema.fields.filter((field) => !generated.has(field.name));
  const names = new Set(schema.fields.map((field) => field.name));
  const equality = order.map(({ field }) => bindCompare(
    { type: sqlType(field.type), read: (row) => sqlValue(own(row, 'expected')) },
    { type: sqlType(field.type), read: (row) => sqlValue(own(row, 'supplied')) },
    '<=>',
  ));

  function normalize(field: DeltaField, value: unknown): unknown {
    try {
      return normalizeValue(value, field.type, field.nullable);
    } catch (error) {
      throw new DeltaError('INVALID_ARGUMENT', `Column ${field.name}: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
    }
  }

  function markIdentityRow(row: Row): Row {
    if (identities.size) {Object.defineProperty(row, identityRowSymbol, { value: true, configurable: true, enumerable: true });}
    return row;
  }

  function nextIdentityValue(name: string, identity: NonNullable<ReturnType<typeof identities.get>>): bigint {
    const previous = identity.generatedHighWaterMark ?? identity.highWaterMark;
    const beforeStart = previous !== undefined && (identity.step > 0n
      ? previous < identity.start : previous > identity.start);
    const value = previous === undefined || beforeStart ? identity.start : previous + identity.step;
    if (value < minLong || value > maxLong) {throw new DeltaError('INVALID_OPERATION', `Delta identity values are exhausted: ${name}`);}
    identity.generatedHighWaterMark = value;
    return value;
  }

  function updateIdentityValue(field: DeltaField, patch: Readonly<Row>, previous: Row | undefined, provided: boolean): unknown {
    const value = own(previous, field.name);
    if (provided && normalize(field, patch[field.name]) !== value) {
      throw new DeltaError('INVALID_ARGUMENT', `Delta identity column cannot be updated: ${field.name}`);
    }
    return value;
  }

  function run(patch: Readonly<Row>, previous: Row | undefined, mode: 'insert' | 'update' | 'preserve'): Row {
    checkRow(patch, names);
    const result: Row = {};
    const trustedIdentityValues = Object.getOwnPropertyDescriptor(patch, identityRowSymbol)?.value === true;
    for (const field of fields) {
      const provided = Object.hasOwn(patch, field.name) && patch[field.name] !== undefined;
      const identity = identities.get(field.name);
      if (identity) {
        let value: unknown;
        if (mode === 'update') {
          value = updateIdentityValue(field, patch, previous, provided);
        } else if (mode === 'preserve' || trustedIdentityValues) {
          value = provided ? patch[field.name] : own(previous, field.name);
        } else if (!provided || patch[field.name] === DEFAULT) {
          value = nextIdentityValue(field.name, identity);
        } else {
          if (!identity.allowExplicitInsert) {
            throw new DeltaError('INVALID_ARGUMENT', `Explicit insert into Delta identity column is not allowed: ${field.name}`);
          }
          value = patch[field.name];
        }
        setRowValue(result, field.name, normalize(field, value));
        continue;
      }
      let value = provided ? patch[field.name] : own(previous, field.name);
      if (value === DEFAULT || !provided && previous === undefined) {
        if (defaults.has(field.name)) {value = defaults.get(field.name);}
        else if (value === DEFAULT) {value = null;}
      }
      setRowValue(result, field.name, normalize(field, value));
    }
    for (const [index, { field, expression }] of order.entries()) {
      const value = normalize(field, coerceValue(expression.read(result), sqlType(field.type)));
      if (Object.hasOwn(patch, field.name) && patch[field.name] !== DEFAULT && patch[field.name] !== undefined) {
        const supplied = normalize(field, patch[field.name]);
        if (requireDefined(equality[index]).read({ expected: value, supplied }) !== true) {
          throw new DeltaError('INVALID_ARGUMENT', `Delta generated column does not match its expression: ${field.name}`);
        }
      }
      setRowValue(result, field.name, value);
    }
    for (const check of checks) {check(result);}
    return markIdentityRow(result);
  }

  function identitySchema(): DeltaSchema | undefined {
    let changed = false;
    const fields = schema.fields.map((field) => {
      const identity = identities.get(field.name);
      if (!identity || identity.generatedHighWaterMark === undefined) {return field;}
      changed = true;
      return { ...field, metadata: { ...field.metadata, 'delta.identity.highWaterMark': identity.generatedHighWaterMark } };
    });
    return changed ? { ...schema, fields } : undefined;
  }

  return {
    insert: (row) => run(row, undefined, 'insert'),
    update: (previous, patch) => run(patch, previous, 'update'),
    preserve: (row) => run(row, row, 'preserve'),
    identitySchema,
  };
}
