import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  UnsupportedDeltaFeatureError, checkReader, checkWriter, columnMapping, columnMappingMaxId,
  protocolWithFeatures, readSchema,
} from '../dist/protocol.js';

const field = (name, type, nullable = true, metadata = {}) => ({ name, type, nullable, metadata });
const schema = (...fields) => ({ type: 'struct', fields });
const metadata = (layout, configuration = {}) => ({
  id: 'table', format: { provider: 'parquet', options: {} }, schemaString: JSON.stringify(layout),
  partitionColumns: [], configuration,
});

test('validates feature pairs and recursively reads mapped and widened schemas', () => {
  assert.throws(() => checkReader({ minReaderVersion: 1, minWriterVersion: 1, readerFeatures: [] }), /reader features require reader version 3/);
  assert.throws(() => checkReader({ minReaderVersion: 3, minWriterVersion: 7, readerFeatures: [], writerFeatures: ['variantType'] }), /variantType requires both/);

  const variant = schema(field('value', 'variant'));
  assert.throws(() => readSchema({ minReaderVersion: 3, minWriterVersion: 7, readerFeatures: [], writerFeatures: [] }, metadata(variant)), UnsupportedDeltaFeatureError);
  assert.throws(() => checkWriter({ minReaderVersion: 1, minWriterVersion: 2 }, metadata(variant), variant, false), UnsupportedDeltaFeatureError);

  const mapped = schema(field('items', {
    type: 'array', containsNull: true, elementType: { type: 'map', keyType: 'string', valueType: schema(
      field('count', 'integer', true, { 'delta.columnMapping.id': 4 }),
    ), valueContainsNull: true },
  }, true, { 'delta.columnMapping.id': 1 }));
  assert.equal(columnMappingMaxId(metadata(mapped, { 'delta.columnMapping.maxColumnId': '2' }), mapped), 4);

  const changes = schema(field('nested', {
    type: 'array', containsNull: true, elementType: { type: 'map', keyType: 'string', valueType: schema(
      field('count', 'long', true, { 'delta.typeChanges': [{ fromType: 'integer', toType: 'long' }] }),
    ), valueContainsNull: true },
  }));
  assert.deepEqual(readSchema({ minReaderVersion: 3, minWriterVersion: 7,
    readerFeatures: ['typeWidening'], writerFeatures: ['typeWidening'] }, metadata(changes)), changes);
  const preview = schema(field('nested', { type: 'map', keyType: 'string', valueType: schema(
    field('amount', 'decimal(3,0)', true, { 'delta.typeChanges': [{ fromType: 'byte', toType: 'decimal(3,0)' }] }),
  ), valueContainsNull: true }));
  assert.deepEqual(readSchema({ minReaderVersion: 3, minWriterVersion: 7,
    readerFeatures: ['typeWidening-preview'], writerFeatures: ['typeWidening-preview'] }, metadata(preview)), preview);
});

test('covers protocol defaults and Variant feature validation boundaries', () => {
  const legacy = { minReaderVersion: 1, minWriterVersion: 2 };
  assert.deepEqual(protocolWithFeatures(legacy), {
    minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ['appendOnly', 'invariants'],
  });
  assert.equal(columnMapping({ minReaderVersion: 2, minWriterVersion: 2 }, metadata(schema())), 'none');
  assert.equal(columnMappingMaxId(metadata(schema()), schema()), 0);

  assert.throws(() => checkReader({ minReaderVersion: 3, minWriterVersion: 7,
    readerFeatures: ['variantType'], writerFeatures: ['variantType', 'variantShredding'],
  }), /variantShredding requires both/);
  assert.throws(() => readSchema(legacy, metadata(schema(), { 'delta.enableVariantShredding': 'enabled' })), /Invalid Delta boolean property/);
  assert.throws(() => readSchema(legacy, metadata(schema(), { 'delta.enableVariantShredding': 'true' })), /requires the variantShredding reader and writer features/);
  assert.throws(() => checkWriter({ minReaderVersion: 1, minWriterVersion: 7 }, metadata(schema()), schema(), false), /writer features require writer version 7/);
  assert.throws(() => checkWriter(legacy, metadata(schema(), { 'delta.enableVariantShredding': 'true' }), schema(), false), /Variant shredding requires/);
});
