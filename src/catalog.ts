import { CatalogStorage } from './catalog-storage.js';
import { DeltaError } from './errors.js';
import { DeltaTable, type OpenOptions } from './table.js';
import type { DeltaCatalog } from './catalog-types.js';
import type { DeltaSchema } from './schema.js';
import type { DeltaRow, DeltaWriteRow } from './schema-builder.js';

export interface CatalogOpenOptions<Schema extends DeltaSchema = DeltaSchema> extends OpenOptions<Schema> {
  readonly signal?: AbortSignal;
}

export function openCatalogTable<const Schema extends DeltaSchema>(
  catalog: DeltaCatalog, name: string, options: CatalogOpenOptions<Schema> & { readonly schema: Schema },
): Promise<DeltaTable<DeltaRow<Schema>, DeltaWriteRow<Schema>>>;
export function openCatalogTable(catalog: DeltaCatalog, name: string, options?: CatalogOpenOptions): Promise<DeltaTable>;
export async function openCatalogTable(catalog: DeltaCatalog, name: string, options: CatalogOpenOptions = {}): Promise<object> {
  const storage = await CatalogStorage.open(catalog, name, options.signal);
  const table = await DeltaTable.open(storage, options);
  if (!table.protocol.readerFeatures?.includes('catalogManaged')) {
    throw new DeltaError('INVALID_OPERATION', 'The resolved Delta table is not catalog-managed');
  }
  return table;
}
