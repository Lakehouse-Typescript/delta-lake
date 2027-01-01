# Benchmarks

The benchmark compares this library with Spark Delta and delta-rs across 50
table operations. It verifies each result and records all timing samples.
Spark Delta runs in a long-lived JVM worker through its Java API; this keeps
Py4J and Python out of the timed operation. Spark and Delta versions come from
the pinned dependencies in `parity/requirements.txt`. The older PySpark adapter
is still available as `--engine spark-delta`.

Timers include the operation itself, including collecting read results. They
exclude worker startup, fixture setup, input conversion, and result validation.
Each engine gets an independent clone of the same fixture for writes, and the
benchmark rotates engine order between trials. Reports include the runtime
versions, write profile, warmup count, samples, and result fingerprints.
Reports mark TypeScript wins against Spark Delta Java separately from wins
against both Java and delta-rs.
The [archived report](./results.json) contains results from the buffered-write
profile. The full JVM-native comparison run is saved in
[results-jvm.json](./results-jvm.json).

## Requirements and setup

Use Node.js 24, Python 3.12, and Java 21. Choose a local path for temporary
tables. From the package directory, install the project and Python
dependencies:

```sh
npm ci
npm run build
python3.12 -m venv .parity-env
.parity-env/bin/python -m pip install -r parity/requirements.txt
mkdir -p .benchmark-tables
```

## Run a benchmark

Run five trials after two warmups and save the report as JSON:

```sh
SPARK_LOCAL_IP=127.0.0.1 .parity-env/bin/python benchmarks/run.py \
  --trials 5 --warmups 2 \
  --work-dir .benchmark-tables --report benchmark-results.json
```

The `--work-dir` option places temporary table data on the filesystem you
want to measure. The benchmark cleans up tables after each run.

## Select workloads and runtime

Use `--typescript-runtime bun` or `--typescript-runtime deno` to measure Bun
or Deno. The default TypeScript profile uses buffered writes, with `syncWrites`
disabled; add `--sync-writes` to measure synced writes. Use `--case 40` to run
the workload whose ID starts with `40`; repeat `--case` to select more than
one workload. Use `--engine` to select implementations; the default compares
TypeScript, delta-rs, and the JVM-native Spark Delta worker.

For example, run 20 selected workloads with a single delta-rs reader:

```sh
SPARK_LOCAL_IP=127.0.0.1 .parity-env/bin/python benchmarks/run.py \
  --trials 5 --warmups 2 --rust-read-engine datafusion \
  --case 02 --case 04 --case 11 --case 13 --case 15 --case 17 --case 19 \
  --case 21 --case 23 --case 28 --case 34 --case 36 --case 39 --case 40 \
  --case 42 --case 43 --case 44 --case 45 --case 47 --case 48 \
  --work-dir .benchmark-tables --report benchmark-results.json
```

## Delta and Iceberg storage comparison

Build `iceberg-typescript` in its sibling workspace directory, then run this
benchmark from the Delta package directory:

```sh
npm run bench:lakehouse-storage -- 900000 50000 100000
```

The arguments set row count, append chunk size, and maximum rows per data file.
The report verifies both table row counts and compares each package's writer
defaults with a profile that uses the same Snappy codec, DataPageV2, row-group
size, page size, page row limit, and per-file row cap. It reports data-file
bytes separately from table metadata and transaction-log bytes.

Two runs on 900,000 integer-heavy transfer rows produced 18 data files per
table. The aligned profile measured 8,240,182 Delta Parquet bytes and 8,248,768
Iceberg Parquet bytes. The Delta writer defaults measured 10,847,185 Parquet
bytes for the same rows. Payload sizes were stable across those runs.

For full operation-by-operation checks and cross-reader results, see the
[parity suite guide](../parity/README.md).

## History and small-file scans

Build the package and run `node benchmarks/history-scan.mjs`. Set `COMMITS`,
`FILES`, and `RUNS` to change the fixture size and sample count. The report
includes elapsed time, CPU time, storage calls, filesystem operations, JSON
decodes, and heap change for history limits and row and columnar scans. Both scan paths are checked
against the fixture before measurement. The fixture uses local files and buffered
writes, so results reflect the filesystem used by the temporary directory.

For sampled CPU and heap profiles, run the following after building.

```sh
profile_dir=$(mktemp -d)
COMMITS=200 FILES=200 RUNS=1 node --cpu-prof --heap-prof \
  --cpu-prof-dir "$profile_dir" --heap-prof-dir "$profile_dir" \
  benchmarks/history-scan.mjs
```

The profiles cover the whole process, including fixture creation. Heap changes
are measured between samples and can vary with garbage collection. The heap
profile provides sampled allocation attribution. `deltaActions` counts JSON
parses whose top-level key identifies a Delta action. Parquet pages use binary
decoding and are outside that count.

A local Node 24 comparison with 200 commits, 200 single-row files, and three
samples per operation produced these median elapsed times. The same benchmark
was run against the repository baseline and the working tree.

| Operation | Baseline | Working tree |
| --- | ---: | ---: |
| History, 1 entry | 7.946 ms | 1.576 ms |
| History, 20 entries | 7.548 ms | 1.210 ms |
| Full history | 16.408 ms | 9.312 ms |
| Row scan | 35.737 ms | 28.516 ms |
| Columnar scan | 47.446 ms | 47.389 ms |

The limited-history calls reduced filesystem `lstat` operations from 1,607 to
207 and `stat` operations from 200 to zero. Full history recorded 274 Delta
action JSON parses in each build. Both scan paths opened 200 data files in this
fixture. Timings vary with hardware, filesystem, and system load.

## Filtered scans

After building, run `node benchmarks/filtered-scan.mjs`. Set `BASELINE` to
another checkout's built `dist/index.js` to alternate builds on the same table.
Each case runs twice to warm up, then collects `RUNS` samples (default 5).

The benchmark reads IDs from 500,000 rows across 100 local Parquet files.
The same prefix selects 1% of rows in either one file or all 100 files.
Two more filters match every row. Each sample records elapsed time, CPU time,
files and bytes read, then verifies every ID. A separate case times equality
filter planning over 20,000 uncached file statistics using metadata alone.
The final case projects one column from an in-memory Parquet file with
65,536 rows and a 1 KiB row group target.

## Callback filters

Run `node benchmarks/callback-scan.mjs` after building. Set `BASELINE` to
another build's `dist/index.js` to compare both on the same local files.
Each case alternates build order, warms up twice and reports `RUNS` timed
samples (default 5). The default `ROWS=200000` fixture has ten files.

The filter keeps seven of every eight IDs. The benchmark checks every ID
after timing row reads, the browser entry point under Node, columnar reads
and a stream with 3,001 rows per batch. The SQL case evaluates a remainder
expression. Unfiltered rows and a bound columnar predicate serve as controls.

## MERGE

After building, run `node --expose-gc benchmarks/merge.mjs`. Set `BASELINE` to
another checkout's built `dist/index.js` to alternate between both builds
on copies of the same tables. The defaults are `ROWS=120000` and `RUNS=5`.

The fixture has six columns and even IDs. Each sparse merge uses 100 keys
within the file bounds and one new ID. The `sql-filtered` case combines an
ID equality with a target `IN` filter and a grouped `OR` condition. Dense
merges update half the rows.
The benchmark times only the merge, skips one warmup per build, and reports
wall time, CPU time, Parquet reads, bytes read and file writes reported by
the writer, including discarded writes. Each run reopens the table to check
row IDs, states and operation metrics. Local writes use buffered storage.

## Sequential local commits

After building, run `node benchmarks/sequential-commits.mjs > commits.jsonl`.
Each checkpoint interval (10, 50 and 100) gets a fresh table and 1,000
single-row appends. Each JSON line records elapsed milliseconds, bytes read
and checkpoint reads. Every 100 versions the script also measures a fresh
table open, log listing and checkpoint decoding separately. Fresh opens
share the operating system file cache.
