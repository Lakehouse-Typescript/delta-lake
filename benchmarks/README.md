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

For full operation-by-operation checks and cross-reader results, see the
[parity suite guide](../parity/README.md).
