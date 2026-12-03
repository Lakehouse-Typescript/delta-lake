import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decompressSnappyBlock } from '../dist/snappy-read.js';
import { prepareDataWriter, readParquetRecords } from '../dist/parquet.js';
import { compressOnWorker, hasIdleCompressionWorker, prepareCompressionWorkers } from '../dist/snappy-workers.js';

async function waitForWorker() {
  const deadline = Date.now() + 3_000;
  while (!hasIdleCompressionWorker() && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  return hasIdleCompressionWorker();
}

test('uses an idle Snappy worker for medium-sized inputs when available', async () => {
  assert.equal(compressOnWorker(new Uint8Array(256 * 1024 - 1)), undefined);
  assert.equal(compressOnWorker(new Uint8Array(2 * 1024 * 1024 + 1)), undefined);
  assert.equal(compressOnWorker(new Uint8Array(256 * 1024)), undefined);
  prepareCompressionWorkers();
  prepareCompressionWorkers();

  const bytes = Uint8Array.from({ length: 256 * 1024 }, (_, index) => index % 251);
  if (await waitForWorker()) {
    const pending = compressOnWorker(bytes);
    assert.ok(pending);
    const compressed = await pending;
    assert.ok(compressed instanceof Uint8Array);
    assert.deepEqual(decompressSnappyBlock(compressed, bytes.byteLength), bytes);
    assert.equal(hasIdleCompressionWorker(), true);

    const uncloneable = new Proxy(bytes, {
      get(target, key) {
        if (key === 'byteLength' || key === 'buffer' || key === 'byteOffset') {return Reflect.get(target, key, target);}
        if (key === 'subarray') {return target.subarray.bind(target);}
        return Reflect.get(target, key, target);
      },
    });
    const fallback = await compressOnWorker(uncloneable);
    assert.deepEqual(decompressSnappyBlock(fallback, bytes.byteLength), bytes);
  }

  const values = Array.from({ length: 34_000 }, (_, index) => `label-${String(index).padStart(8, '0')}`);
  const writer = prepareDataWriter([{ name: 'label', type: 'string', nullable: false, metadata: {} }], 'none', undefined,
    { codec: 'SNAPPY', pageVersion: 2 });
  const encoded = await writer.encodeParallel([values], values.length);
  const rows = await readParquetRecords({ read: async () => encoded.bytes }, 'parallel.parquet');
  assert.equal(rows.length, values.length);
  assert.equal(rows[0].label, values[0]);
  assert.equal(rows.at(-1).label, values.at(-1));
});
