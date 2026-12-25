# Changelog

## Unreleased

- Stream and materialize projected Parquet columns directly, including
  filtered reads and deletion vectors.
- Reuse eligible staged files when transactional appends retry a commit.
- Observe append conflicts, backoff, snapshot refreshes and file reuse with
  the optional `onRetry` callback.

## 0.5.0 — 2026-12-21

- Exchange Arrow record batches between Iceberg and Delta tables, including
  schema evolution and nested values.
- Add configurable Parquet write options and strengthen table property checks.
- Export stable Delta error definitions through `delta-typescript/errors`.
- Support Node.js 22.15 and later.

## 0.4.0 — 2026-12-20

### Breaking changes

- Use `append()` and `overwrite()` for row or column batches. These replace
  `appendColumnar()` and `overwriteColumnar()`.
- Use `ColumnarBatch` in place of `ColumnarAppend`.

### Table operations

- Add ordered, conditional MERGE clauses with SQL join and assignment expressions.
- Open catalog-managed tables through a provider-neutral commit adapter.
- Stream columnar batches through `scanColumnar()` and `appendBatches()`.
- Read persisted operation metrics with `operationMetrics()`.
- Validate the requested restore schema before publishing the commit.

### New adapter

- Add the read-only `deltaSource()` SQL adapter at `delta-typescript/sql` for
  querying Delta snapshots with `iceberg-sql`.
- Preserve exact decimal coefficients, 64-bit integers, and timestamp values
  when SQL reads a Delta snapshot.

### Other changes

- Accept rows and column vectors through `append()` and `overwrite()`.
- Support column vectors for all Delta schema types and change-enabled tables.
- Replan row mutations with an opt-in `retries` count.
- Read Delta log compaction files when reconstructing snapshots.
- Return integral history `readVersion` values as `bigint` consistently.
- Honor write cancellation during staging and report create progress.
- Skip files excluded by overwrite predicates using Delta file statistics.
- Report append and overwrite progress through `onProgress` callbacks.
- Write zoned timestamps from an ISO string, an exact `bigint`, or a `Date`.
- Push supported SQL predicates into Delta scans while retaining SQL-side
  filtering for exact query results.
- Classify missing storage files as `FILE_NOT_FOUND` and retain the underlying
  read error as `cause`.
- Wrap other storage read failures as `IO_FAILURE` and retain the original
  error as `cause`.
- Use lower-bound-only dependency ranges for runtime, optional, peer, and
  development dependencies.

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
