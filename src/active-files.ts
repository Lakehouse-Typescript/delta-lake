import { Map as PersistentMap, OrderedMap } from 'immutable';
import { DeltaError } from './errors.js';
import type { AddFile } from './protocol.js';

export class ActiveFiles implements Iterable<[string, AddFile], void, unknown> {
  constructor(
    private readonly files = OrderedMap<string, AddFile>(),
    private readonly pathCounts = PersistentMap<string, number>(),
    private readonly duplicatePaths = 0,
    private readonly deletionVectors = 0,
  ) {}

  get size(): number {return this.files.size;}

  get(key: string): AddFile | undefined {return this.files.get(key);}

  has(key: string): boolean {return this.files.has(key);}

  set(key: string, file: AddFile): ActiveFiles {
    const previous = this.files.get(key);
    const vectors = this.deletionVectors + Number(Boolean(file.deletionVector)) - Number(Boolean(previous?.deletionVector));
    const files = this.files.set(key, file);
    if (previous?.path === file.path) {return new ActiveFiles(files, this.pathCounts, this.duplicatePaths, vectors);}
    const withoutPrevious = previous ? this.delete(key) : this;
    const count = withoutPrevious.pathCounts.get(file.path, 0);
    return new ActiveFiles(files, withoutPrevious.pathCounts.set(file.path, count + 1),
      withoutPrevious.duplicatePaths + Number(count === 1), vectors);
  }

  delete(key: string): ActiveFiles {
    const file = this.files.get(key);
    if (!file) {return this;}
    const count = this.pathCounts.get(file.path, 1);
    const counts = count === 1 ? this.pathCounts.delete(file.path) : this.pathCounts.set(file.path, count - 1);
    return new ActiveFiles(this.files.delete(key), counts,
      this.duplicatePaths - Number(count === 2), this.deletionVectors - Number(Boolean(file.deletionVector)));
  }

  validate(allowsDeletionVectors: boolean): void {
    if (this.duplicatePaths > 0) {
      for (const [path, count] of this.pathCounts) {
        if (count > 1) {throw new DeltaError('INVALID_METADATA', `Multiple active Delta file actions for ${path}`);}
      }
    }
    if (this.deletionVectors > 0 && !allowsDeletionVectors) {
      throw new DeltaError('INVALID_METADATA', 'A Delta file has a deletion vector without the required reader feature');
    }
  }

  *values(): Generator<AddFile, void, unknown> {
    for (const file of this.files.values()) {yield file;}
  }

  *[Symbol.iterator](): Generator<[string, AddFile], void, unknown> {
    for (const pair of this.files) {yield pair;}
  }
}
