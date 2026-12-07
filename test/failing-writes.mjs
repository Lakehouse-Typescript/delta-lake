import { stageFile, stageFiles, syncPublishedDirectories } from '../dist/fs-storage.js';

export function failingWrites(target) {
  return new Proxy(target, {
    get(base, property) {
      if (property === 'create') {return async () => {throw new Error('injected storage write failure');};}
      if (property === stageFile || property === stageFiles || property === syncPublishedDirectories) {return undefined;}
      const value = Reflect.get(base, property, base);
      return typeof value === 'function' ? value.bind(base) : value;
    },
  });
}
