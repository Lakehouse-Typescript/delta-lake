# Delta TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

## Read and write tables

- Define a typed schema or infer one from sample rows, then append, update, delete or merge data.
- Select columns and apply predicates before reading rows or column vectors.
- Append Arrow record batches with `appendArrowBatches`, including batches streamed from Iceberg.

## Work with table history

- Inspect committed versions, follow the change data feed and restore an earlier version.
- Compact Parquet files and use checkpoints to manage the transaction log.

## Choose storage

- Use local paths, S3, R2, Google Cloud Storage or Azure Blob Storage.
- Read from HTTP storage and use the browser entry point for web applications.

[Quick start](README.md#quick-start) · [Choose a storage provider](README.md#choose-a-storage-provider) · [Usage guide](docs/guide.md)
