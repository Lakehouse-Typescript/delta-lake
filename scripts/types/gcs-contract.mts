import type { Storage } from '@google-cloud/storage';
import { GcsStorage, type GcsClient, type GcsFile } from '../../src/gcs.js';
import type { DeltaStorage } from '../../src/index.js';

declare const sdk: Storage;
declare const file: GcsFile;

const client: GcsClient = {
  bucket() {
    return {
      file: () => file,
      getFiles: async ({ prefix }) => [[file].filter((item) => item.name.startsWith(prefix))],
    };
  },
};

export const adapters: DeltaStorage[] = [
  new GcsStorage({ bucket: 'table' }),
  new GcsStorage({ bucket: 'table', client: sdk }),
  new GcsStorage({ bucket: 'table', client }),
];

// @ts-expect-error Clients must support listing and file access.
new GcsStorage({ bucket: 'table', client: { bucket: () => ({}) } });
