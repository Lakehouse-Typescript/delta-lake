# Delta Lake operation parity

The parity suite runs 51 Delta Lake operations against this TypeScript
library, Apache Spark with Delta Lake, and delta-rs. Each case is described
in [operations.json](./operations.json).

The runner compares rows and schemas. It also checks table versions, history,
transaction IDs, and file actions when they affect a result. For write cases,
it opens the produced tables with the other readers. The
[local report](./results.json) records all outcomes and cross-reader checks.

The suite uses Delta Spark 4.4.1 with Spark 4.2.0 and delta-rs 1.7.0. Its
fixtures include classic multipart checkpoints, V2 checkpoints and sidecars,
deletion vectors, column mapping, and type widening. See the
[Delta protocol](https://github.com/delta-io/delta/blob/05def10a0559467e4b0fd2b3f9b449c3b161c9ec/PROTOCOL.md),
[Delta Lake documentation](https://docs.delta.io/), and
[delta-rs operations](https://delta-io.github.io/delta-rs/latest/api/delta_table/)
for reference.

## Requirements

Use Node.js 24, Python 3.12, Java 21, and Cargo. Choose a local directory for
temporary tables. From the package directory, install the TypeScript and
Python dependencies:

```sh
npm ci
npm run build
python3.12 -m venv .parity-env
.parity-env/bin/python -m pip install -r parity/requirements.txt
```

## Get the reference fixtures

The suite reads fixtures from pinned Delta Lake and Delta Kernel Rust
checkouts. Clone them into the package directory and set their paths:

```sh
git clone --filter=blob:none https://github.com/delta-io/delta.git .parity-fixtures/delta
git -C .parity-fixtures/delta checkout aba4738795166d483555e0bac1ad191c542df8c4
git clone --filter=blob:none https://github.com/delta-io/delta-kernel-rs.git .parity-fixtures/kernel
git -C .parity-fixtures/kernel checkout defa9892d62ba72930034ede2e71070763250ef9

export DELTA_PARITY_JAVA_FIXTURES="$PWD/.parity-fixtures/delta/kernel/kernel-defaults/src/test/resources"
export DELTA_PARITY_RUST_FIXTURES="$PWD/.parity-fixtures/kernel/kernel/tests/data"
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$PWD/.parity-env/bin/python"
cargo build --locked --manifest-path parity/kernel-oracle/Cargo.toml
```

## Run the suite

Run all cases and save a JSON report:

```sh
.parity-env/bin/python parity/run.py --report parity/results.json
```

The runner creates temporary table folders for the run and removes them when
it finishes. Use these options to select a runtime, case, or engine:

```sh
.parity-env/bin/python parity/run.py --typescript-runtime bun
.parity-env/bin/python parity/run.py --typescript-runtime deno
.parity-env/bin/python parity/run.py --case 33
.parity-env/bin/python parity/run.py --engine typescript
```

`--case` accepts an operation ID or prefix. Repeat it to select multiple
cases. The default TypeScript runtime is Node.js. Set
`DELTA_PARITY_KERNEL_BIN` to use an oracle binary built in a different
directory.

To use Spark jars already downloaded from Maven Central, set
`DELTA_PARITY_SPARK_JARS` to a comma-separated list of absolute paths for the
Delta Spark and Delta Storage jars. On Linux, set `DELTA_PARITY_SNAPPY_DIR`
to the directory containing the host-compatible `libsnappyjava.so` when the
Spark package includes both Snappy variants.

## How to read the results

The type-widening cases use readers suited to each fixture. The stable table
is checked with TypeScript, Spark, and Rust Kernel 0.30.1. The legacy preview
fixture is checked with TypeScript and Rust Kernel. The oracle also reads
tables written by TypeScript.

The adapters express equivalent operations in each engine's API. For example,
the Spark adapter uses dynamic partition overwrite directly, while the
delta-rs adapter builds the matching predicate from incoming partition
values. The report compares table behavior; generated paths, physical file
sizes, and unrelated commit metadata can vary by engine.

## Check mixed writers locally

After building the package and installing the Python dependencies, run the
shared-table scenarios with the Spark settings above. Each run creates its
own temporary tables.

```sh
.parity-env/bin/python parity/mixed_writers.py
.parity-env/bin/python parity/mixed_writers.py --skip-spark --typescript-runtime bun
```

The recovery scenario interrupts a TypeScript append after staging and again
after publication. A delta-rs writer adds a column, appends rows and writes a
checkpoint. The check verifies file cleanup, exact 64-bit transaction versions,
and a single copy of each row after replay.

The Spark scenario alternates TypeScript and Spark deletes on one Parquet
file. TypeScript, Spark and delta-rs compare the live rows, schema and change
feed across inline deletion vectors, sidecars and checkpoints. Use
`--skip-spark` for the recovery scenario alone.
