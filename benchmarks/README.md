# Benchmarks

The benchmark compares this library with Spark and delta-rs across table
operations. It records timing samples and checks operation results. The
[archived report](./results.json) contains results from the buffered-write
profile.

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

Run three trials after one warmup and save the report as JSON:

```sh
SPARK_LOCAL_IP=127.0.0.1 .parity-env/bin/python benchmarks/run.py \
  --trials 3 --warmups 1 \
  --work-dir .benchmark-tables --report benchmark-results.json
```

The `--work-dir` option places temporary table data on the filesystem you
want to measure. The benchmark cleans up tables after each run.

## Select workloads and runtime

Use `--typescript-runtime bun` or `--typescript-runtime deno` to measure Bun
or Deno. Add `--sync-writes` to measure synced writes. Use `--case 40` to run
the workload whose ID starts with `40`; repeat `--case` to select more than
one workload. Use `--engine` to select which implementations run.

For full operation-by-operation checks and cross-reader results, see the
[parity suite guide](../parity/README.md).
