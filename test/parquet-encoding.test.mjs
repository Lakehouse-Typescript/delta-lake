import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parquetMetadata } from './parquet-utils.mjs';
import { readParquetRecords, writeDataRows } from '../dist/parquet.js';

const fields = [
  { name: 'id', type: 'long', nullable: false, metadata: {} },
  { name: 'label', type: 'string', nullable: true, metadata: {} },
];

test('writes and reads Delta Parquet with both data page versions', async () => {
  const rows = [
    { id: 9_007_199_254_740_993n, label: '雪' },
    { id: 9_007_199_254_740_994n, label: null },
  ];
  for (const pageVersion of [1, 2]) {
    const encoded = writeDataRows(rows, fields, 'none', undefined, {
      codec: 'UNCOMPRESSED', pageVersion,
    });
    const metadata = parquetMetadata(encoded.bytes);
    assert.equal(metadata.created_by, 'delta-lake-ts');
    for (const { meta_data: column } of metadata.row_groups[0].columns) {
      assert.ok(column.encoding_stats.every(({ page_type }) => page_type === (pageVersion === 1 ? 'DATA_PAGE' : 'DATA_PAGE_V2')));
    }
    const storage = {
      async read(_key, range) {
        return range ? encoded.bytes.subarray(range.start, range.end) : encoded.bytes;
      },
    };
    assert.deepEqual(await readParquetRecords(storage, 'part.parquet'), rows);
  }
});
