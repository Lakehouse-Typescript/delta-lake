# Changelog

## Unreleased

### New adapter

- Add the read-only `deltaSource()` SQL adapter at `delta-typescript/sql` for
  querying Delta snapshots with `iceberg-sql`.
- Preserve exact decimal coefficients, 64-bit integers, and timestamp values
  when SQL reads a Delta snapshot.

### Other changes

- Report append and overwrite progress through `onProgress` callbacks.
- Write zoned timestamps from an ISO string, an exact `bigint`, or a `Date`.
- Push supported SQL predicates into Delta scans while retaining SQL-side
  filtering for exact query results.
- Classify missing storage files as `FILE_NOT_FOUND` and retain the underlying
  read error as `cause`.
- Wrap other storage read failures as `IO_FAILURE` and retain the original
  error as `cause`.

## 0.2.0

- Add typed table APIs, projected row reads, and columnar read results.
- Add typed row predicates, SQL filters, and time-zone-aware timestamp-to-date filters.
- Improve Variant preservation and Parquet, cloud storage, and maintenance handling.
- Use option objects for updates, deletes, and history; standardize metadata cleanup previews on `metadataCleanupDryRun()`.
- See the [0.2.0 upgrade guide](./docs/upgrade-0.2.0.md) for the updated call shapes.

## Package capabilities

- Create and open tables, then append, replace, update, delete, or merge rows.
- Read selected columns and filter rows with predicates or SQL strings.
- Infer schemas, read and write columnar data, and compact table files.
- Use local files, S3, Cloudflare R2, Google Cloud Storage, Azure Blob Storage,
  or HTTP storage. Read tables from browsers and edge runtimes.
- Work with change data feed, deletion vectors, row tracking, type widening,
  Variant values, clustering, and V2 checkpoints.
- Read table history and changes, restore earlier versions, and run maintenance
  operations.
