import type { RecordBatch } from 'apache-arrow/recordbatch';
import type { TypeMap } from 'apache-arrow/type';

export type ArrowBatch = RecordBatch<TypeMap>;
