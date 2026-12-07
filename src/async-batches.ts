export async function* mapInBatches<Input, Output>(
  values: Iterable<Input, void, unknown>, batchSize: number, map: (value: Input) => Promise<Output>, end = Infinity,
): AsyncGenerator<Output[], void, unknown> {
  if (!Number.isSafeInteger(batchSize) || batchSize < 1) {throw new RangeError('Batch size must be a positive safe integer');}
  const limit = Number.isNaN(end) ? 0 : Math.trunc(end);
  const batch: Input[] = [];
  let consumed = 0;
  const iterator = values[Symbol.iterator]();
  while (consumed < limit) {
    const next = iterator.next();
    if (next.done) {break;}
    batch.push(next.value);
    consumed++;
    if (batch.length < batchSize) {continue;}
    const results = await Promise.all(batch.map(map));
    batch.length = 0;
    yield results;
  }
  if (batch.length) {
    const results = await Promise.all(batch.map(map));
    batch.length = 0;
    yield results;
  }
}
