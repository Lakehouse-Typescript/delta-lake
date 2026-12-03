import { requireDefined } from './errors.js';
import { parentPort } from 'node:worker_threads';
import { compressSnappy } from './snappy-compress.js';

const port = requireDefined(parentPort);
port.on('message', (input: Uint8Array) => {
  const compressed = compressSnappy(input);
  const buffer = compressed.buffer;
  if (buffer instanceof ArrayBuffer) {
    port.postMessage(compressed, [buffer]);
  } else {
    const transferable = new ArrayBuffer(compressed.byteLength);
    const bytes = new Uint8Array(transferable);
    bytes.set(compressed);
    port.postMessage(bytes, [transferable]);
  }
});
port.postMessage(null);
