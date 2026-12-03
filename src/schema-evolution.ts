import { DeltaError, requireDefined } from './errors.js';
import { DEFAULT } from './expressions.js';
import { canWiden, columnMapping, columnMappingMaxId } from './protocol.js';
import type { Metadata, Protocol } from './protocol.js';
import { checkRow, decimalType, isRecord, normalizeField, own, setRowValue, validateSchema } from './schema.js';
import type { DeltaField, DeltaSchema, DeltaType, Row } from './schema.js';
import { assignMapping } from './writer.js';

export type ColumnPath = string | readonly string[];

interface BoundType {
  readonly type: DeltaType;
  apply(value: unknown, previous?: unknown, patchOnly?: boolean): unknown;
}

interface SourceSchemaPlan {
  readonly schema: DeltaSchema;
  readonly configuration: Metadata['configuration'];
  readonly sourceColumns: ReadonlyMap<string, string>;
  normalize(row: Row): Row;
  project(row: Row): Row;
  merge(previous: Row, row: Row): Row;
}

const sameValue = (value: unknown) => value;

function requireSchema(type: DeltaType): DeltaSchema {
  if (typeof type === 'string' || type.type !== 'struct') {
    throw new DeltaError('INTERNAL_ERROR', 'Schema evolution changed the Delta schema root type');
  }
  return type;
}

function requireMap(value: unknown): Map<unknown, unknown> {
  if (!(value instanceof Map)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected a map during Delta schema evolution');}
  return value;
}

function requireRow(value: unknown): Row {
  if (!isRecord(value)) {throw new DeltaError('INTERNAL_ERROR', 'Schema evolution produced a non-row value');}
  return value;
}

function typeChanges(value: unknown): unknown[] {
  if (value === undefined) {return [];}
  if (!Array.isArray(value)) {throw new DeltaError('INVALID_METADATA', 'Invalid Delta type change metadata');}
  return Array.from<unknown>(value);
}

function samePrimitive(target: string, source: string): boolean {
  if (target === source) {return true;}
  const left = decimalType(target);
  const right = decimalType(source);
  return left !== undefined && right !== undefined && left.precision === right.precision && left.scale === right.scale;
}

function sourceField(field: DeltaField): DeltaField {
  const metadata = Object.fromEntries(Object.entries(field.metadata).filter(([name]) =>
    !name.startsWith('delta.columnMapping.') && name !== 'delta.typeChanges'));
  if (Object.keys(metadata).some((name) => name === 'CURRENT_DEFAULT' || name === 'delta.generationExpression'
    || name === 'delta.invariants' || name.startsWith('delta.identity.'))) {
    throw new DeltaError('INVALID_OPERATION', `Schema evolution cannot introduce write expressions on ${field.name}`);
  }
  const clean = (type: DeltaType): DeltaType => {
    if (typeof type === 'string') {return type;}
    if (type.type === 'array') {return { ...type, elementType: clean(type.elementType) };}
    if (type.type === 'map') {return { ...type, keyType: clean(type.keyType), valueType: clean(type.valueType) };}
    return { ...type, fields: type.fields.map(sourceField) };
  };
  return { ...field, metadata, type: clean(field.type) };
}

export function planSourceSchema(
  target: DeltaSchema, source: DeltaSchema, protocol: Protocol, metadata: Metadata,
): SourceSchemaPlan {
  validateSchema(source);
  const mapped = columnMapping(protocol, metadata) !== 'none';
  const configuration = { ...metadata.configuration };
  let nextId = mapped ? columnMappingMaxId(metadata, target) : 0;
  const assignNewFields = (schema: DeltaSchema): DeltaSchema => {
    if (!mapped) {return schema;}
    const assigned = assignMapping(schema, nextId);
    nextId = assigned.maxId;
    configuration['delta.columnMapping.maxColumnId'] = String(nextId);
    return assigned.schema;
  };
  const addField = (incoming: DeltaField): DeltaField =>
    requireDefined(assignNewFields({ type: 'struct', fields: [{ ...sourceField(incoming), nullable: true }] }).fields[0]);

  function assignNewType(type: DeltaType): DeltaType {
    if (typeof type === 'string') {return type;}
    if (type.type === 'array') {return { ...type, elementType: assignNewType(type.elementType) };}
    if (type.type === 'map') {return { ...type, keyType: assignNewType(type.keyType), valueType: assignNewType(type.valueType) };}
    return assignNewFields({ ...type, fields: type.fields.map(sourceField) });
  }

  function bindType(current: DeltaType, incoming: DeltaType, path: string): BoundType {
    if (typeof current === 'string' && typeof incoming === 'string' && samePrimitive(current, incoming)) {
      return { type: current, apply: sameValue };
    }
    if (current === 'void') {return { type: assignNewType(incoming), apply: sameValue };}
    if (typeof current !== 'string' && typeof incoming !== 'string') {
      if (current.type === 'struct' && incoming.type === 'struct') {return bindStruct(current, incoming, path);}
      if (current.type === 'array' && incoming.type === 'array') {
        const item = bindType(current.elementType, incoming.elementType, `${path}.element`);
        return {
          type: item.type === current.elementType ? current : { ...current, elementType: item.type },
          apply: (value) => {
            if (value == null) {return value;}
            if (!Array.isArray(value)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected an array during Delta schema evolution');}
            return value.map((element: unknown) => item.apply(element));
          },
        };
      }
      if (current.type === 'map' && incoming.type === 'map') {
        const key = bindType(current.keyType, incoming.keyType, `${path}.key`);
        const value = bindType(current.valueType, incoming.valueType, `${path}.value`);
        if (key.type !== current.keyType) {throw new DeltaError('INVALID_OPERATION', `Schema evolution cannot change map keys at ${path}`);}
        return {
          type: value.type === current.valueType ? current : { ...current, valueType: value.type },
          apply: (input) => input == null ? input : new Map(Array.from(requireMap(input),
            ([k, v]) => [key.apply(k), value.apply(v)])),
        };
      }
    }
    throw new DeltaError('INVALID_OPERATION', `Incompatible source schema at ${path}`);
  }

  function bindStruct(current: DeltaSchema, incoming: DeltaSchema, path: string): BoundType & { type: DeltaSchema } {
    const fields = [...current.fields];
    const positions = new Map(current.fields.map(({ name }, index) => [name.toLowerCase(), index]));
    const columns = incoming.fields.map((source) => {
      const position = positions.get(source.name.toLowerCase());
      if (position === undefined) {
        fields.push(addField(source));
        return { source: source.name, target: source.name, apply: sameValue };
      }
      const target = requireDefined(fields[position]);
      const bound = bindType(target.type, source.type, path ? `${path}.${target.name}` : target.name);
      if (bound.type !== target.type) {fields[position] = { ...target, type: bound.type };}
      return { source: source.name, target: target.name, apply: bound.apply };
    });
    const type = fields.length === current.fields.length && fields.every((field, index) => field === current.fields[index])
      ? current : { ...current, fields };
    return {
      type,
      apply(value, previous, patchOnly) {
        if (value == null) {return value;}
        const result: Row = {};
        if (!patchOnly && previous != null) {
          if (!isRecord(previous)) {throw new DeltaError('INVALID_ARGUMENT', 'Expected an existing row during Delta schema evolution');}
          Object.assign(result, previous);
        }
        for (const column of columns) {
          const supplied = own(value, column.source);
          if (supplied === undefined) {continue;}
          setRowValue(result, column.target, supplied === DEFAULT ? supplied : column.apply(supplied, own(previous, column.target)));
        }
        return result;
      },
    };
  }

  const bound = bindStruct(target, source, '');
  const targetNames = new Map(bound.type.fields.map(({ name }) => [name.toLowerCase(), name]));
  const names = new Set(source.fields.map(({ name }) => name));
  return {
    schema: bound.type,
    configuration,
    sourceColumns: new Map(source.fields.map(({ name }) => [name, requireDefined(targetNames.get(name.toLowerCase()))])),
    // Keep the validated source names until overlay, since nested names can differ by case too.
    normalize(row) {
      checkRow(row, names);
      const normalized: Row = {};
      for (const field of source.fields) {
        const value = own(row, field.name);
        if (value !== undefined) {setRowValue(normalized, field.name, value === DEFAULT ? value : normalizeField(row, field));}
      }
      return normalized;
    },
    project: (row) => requireRow(bound.apply(row)),
    merge: (previous, row) => requireRow(bound.apply(row, previous, true)),
  };
}

export function columnPath(path: ColumnPath): readonly string[] {
  const segments = typeof path === 'string' ? [path] : path;
  if (segments.length === 0 || segments.some((name) => typeof name !== 'string' || !name)) {
    throw new DeltaError('INVALID_ARGUMENT', 'A Delta column path must contain one or more names');
  }
  return segments;
}

export function editColumn(
  schema: DeltaSchema, path: readonly string[], edit: (field: DeltaField) => DeltaField | undefined,
): DeltaSchema {
  const visit = (type: DeltaType, depth: number): DeltaType => {
    const name = requireDefined(path[depth]);
    if (typeof type !== 'string') {
      if (type.type === 'struct') {
        const index = type.fields.findIndex((field) => field.name === name);
        if (index !== -1) {
          const fields = [...type.fields];
          const field = requireDefined(fields[index]);
          const changed = depth === path.length - 1 ? edit(field) : { ...field, type: visit(field.type, depth + 1) };
          fields.splice(index, 1, ...(changed ? [changed] : []));
          if (fields.length === 0) {throw new DeltaError('INVALID_OPERATION', 'Cannot drop the last field of a Delta struct');}
          return { ...type, fields };
        }
      } else if (depth + 1 < path.length) {
        if (type.type === 'array' && name === 'element') {return { ...type, elementType: visit(type.elementType, depth + 1) };}
        if (type.type === 'map') {
          if (name === 'key') {return { ...type, keyType: visit(type.keyType, depth + 1) };}
          if (name === 'value') {return { ...type, valueType: visit(type.valueType, depth + 1) };}
        }
      }
    }
    throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${path.join('.')}`);
  };
  return requireSchema(visit(schema, 0));
}

export function widenColumnType(
  schema: DeltaSchema, path: readonly string[], target: string, allowWidening: boolean,
): DeltaSchema {
  validateSchema({ type: 'struct', fields: [{ name: 'value', type: target, nullable: true, metadata: {} }] });
  const widen = (field: DeltaField, containerPath: readonly string[]): DeltaField => {
    let change: { fromType: string; toType: string; fieldPath?: string } | undefined;
    const visit = (type: DeltaType, index: number): DeltaType => {
      if (index === containerPath.length) {
        if (typeof type !== 'string') {throw new DeltaError('INVALID_OPERATION', `Cannot widen a complex Delta type at ${path.join('.')}`);}
        if (samePrimitive(type, target)) {return type;}
        if (type === 'void') {return target;}
        if (!allowWidening || !canWiden(type, target, false)) {
          throw new DeltaError('INVALID_OPERATION', `Cannot widen Delta column ${path.join('.')} from ${type} to ${target}`);
        }
        change = { fromType: type, toType: target, ...(containerPath.length ? { fieldPath: containerPath.join('.') } : {}) };
        return target;
      }
      const name = requireDefined(containerPath[index]);
      if (typeof type !== 'string') {
        if (type.type === 'array' && name === 'element') {return { ...type, elementType: visit(type.elementType, index + 1) };}
        if (type.type === 'map') {
          if (name === 'key') {return { ...type, keyType: visit(type.keyType, index + 1) };}
          if (name === 'value') {return { ...type, valueType: visit(type.valueType, index + 1) };}
        }
      }
      throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${path.join('.')}`);
    };
    const type = visit(field.type, 0);
    if (type === field.type) {return field;}
    const previous = field.metadata['delta.typeChanges'];
    const priorChanges = typeChanges(previous);
    const metadata = change ? { ...field.metadata, 'delta.typeChanges': [...priorChanges, change] } : field.metadata;
    return { ...field, type, metadata };
  };

  function endOfContainers(type: DeltaType, start: number): number {
    let nested = type;
    let end = start;
    while (end < path.length && typeof nested !== 'string' && nested.type !== 'struct') {
      const component = requireDefined(path[end]);
      if (nested.type === 'array' && component === 'element') {nested = nested.elementType;}
      else if (nested.type === 'map' && component === 'key') {nested = nested.keyType;}
      else if (nested.type === 'map' && component === 'value') {nested = nested.valueType;}
      else {throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${path.join('.')}`);}
      end++;
    }
    return end;
  }

  function walk(type: DeltaType, depth: number): DeltaType {
    const name = requireDefined(path[depth]);
    if (typeof type !== 'string') {
      if (type.type === 'struct') {
        const index = type.fields.findIndex((field) => field.name === name);
        if (index !== -1) {
          const field = requireDefined(type.fields[index]);
          const end = endOfContainers(field.type, depth + 1);
          const changed = end === path.length ? widen(field, path.slice(depth + 1)) : { ...field, type: walk(field.type, depth + 1) };
          if (changed === field) {return type;}
          const fields = [...type.fields];
          fields[index] = changed;
          return { ...type, fields };
        }
      } else if (type.type === 'array' && name === 'element') {return { ...type, elementType: walk(type.elementType, depth + 1) };}
      else if (type.type === 'map') {
        if (name === 'key') {return { ...type, keyType: walk(type.keyType, depth + 1) };}
        if (name === 'value') {return { ...type, valueType: walk(type.valueType, depth + 1) };}
      }
    }
    throw new DeltaError('INVALID_OPERATION', `Unknown Delta column: ${path.join('.')}`);
  }
  return requireSchema(walk(schema, 0));
}
