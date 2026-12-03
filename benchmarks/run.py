"""Run and verify the same Delta workloads on TypeScript, delta-rs, and Spark Delta."""
import argparse
from base64 import b64encode
from collections import defaultdict
from contextlib import ExitStack
from decimal import Decimal
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import platform
import subprocess
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
from deltalake import DeltaTable, Field, QueryBuilder, WriterProperties, write_deltalake

from fixtures import BASE, build, clone, delta_schema, dump, flat


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "parity"))
from references import SparkReference, column_schema, relative, sql_literal, typescript_command

COMPARE = {"eq": "=", "neq": "!=", "lt": "<", "lte": "<=", "gt": ">", "gte": ">="}
CHANGES = {"create", "append", "overwrite", "delete", "update", "merge", "evolve", "checkpoint", "compact", "restore"}
WRITER = WriterProperties(compression="SNAPPY")
ENGINES = ("typescript", "delta-rs", "spark-delta")


def sql(test):
    if test is None:
        return None
    op = test["op"]
    if op in ("and", "or"):
        return "(" + f" {op.upper()} ".join(sql(term) for term in test["predicates"]) + ")"
    column = "`" + test["column"] + "`"
    if op == "is-null":
        return f"{column} IS NULL"
    if op == "in":
        return f'{column} IN ({", ".join(map(sql_literal, test["values"]))})'
    return f'{column} {COMPARE[op]} {sql_literal(test["value"])}'


def expression(test):
    if test is None:
        return None
    op = test["op"]
    if op in ("and", "or"):
        first, *rest = map(expression, test["predicates"])
        for term in rest:
            first = first & term if op == "and" else first | term
        return first
    column = ds.field(test["column"])
    if op == "is-null":
        return column.is_null()
    if op == "in":
        return column.isin(test["values"])
    return getattr(column, "__" + op.replace("neq", "ne").replace("lte", "le").replace("gte", "ge") + "__")(test["value"])


def canonical(value):
    if type(value) is int or isinstance(value, Decimal):
        return str(value)
    if isinstance(value, bytes):
        return {"binary": b64encode(value).decode("ascii")}
    if hasattr(value, "asDict"):
        value = value.asDict()
    if isinstance(value, dict):
        return {key: canonical(value[key]) for key in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [canonical(item) for item in value]
    return value


def fingerprint(rows, columns):
    values = sorted(dump([canonical(row[column]) for column in columns]) for row in rows)
    digest = hashlib.sha256()
    for value in values:
        digest.update(value.encode("utf-8") + b"\n")
    return [len(values), digest.hexdigest()]


class Workload:
    def __init__(self, case, fixture):
        self.case = case
        self.kind = case["kind"]
        self.fixture = fixture
        self.condition = sql(case.get("where"))
        self.expression = expression(case.get("where"))
        self.limit = case.get("limit")
        self.version = case.get("version")
        self.schema = BASE if fixture is None else fixture.rows.schema
        self.columns = case.get("columns", self.schema.names)
        self.input = flat(case["rows"], 0 if self.kind in {"create", "merge"} else 1_000_000,
                          spread=self.kind == "merge" or case.get("spread", False)) if "rows" in case else None
        if self.kind == "merge":
            half = len(self.input) // 2
            self.input = pa.concat_tables([self.input.slice(0, half), flat(len(self.input) - half, 1_000_000)])
            self.input = self.input.set_column(BASE.get_field_index("value"), "value", pc.add(self.input["value"], 991))
        self.expected_rows = None
        self.expected_version = None
        self.expected = self.compute_expected()

    def compute_expected(self):
        table = self.fixture.rows if self.fixture else None
        if self.kind == "open":
            if self.version is None:
                return [self.schema.names, self.fixture.version]
            return [[name for name in self.schema.names if name != "note"], self.version]
        if self.kind == "history":
            return [[n, "CREATE TABLE" if n == 0 else "WRITE"]
                    for n in range(self.fixture.version, self.fixture.version - self.limit, -1)]
        if self.kind == "files":
            return sorted(add["path"] for add in self.fixture.adds)
        if self.kind == "vacuum":
            return sorted(self.fixture.obsolete)
        if self.kind == "read":
            rows = table if self.expression is None else table.filter(self.expression)
            rows = rows.select(self.columns).slice(0, self.limit)
            return fingerprint(rows.to_pylist(), self.columns)

        self.expected_version = 0 if self.kind == "create" else self.fixture.version + int(self.kind != "checkpoint")
        if self.kind == "create":
            self.expected_rows = self.input
        elif self.kind == "append":
            self.expected_rows = pa.concat_tables([table, self.input])
        elif self.kind == "overwrite":
            if self.expression is not None:
                keep = ~self.expression | ds.field("region").is_null()
                self.expected_rows = pa.concat_tables([table.filter(keep), self.input])
            else:
                self.expected_rows = self.input
        elif self.kind == "delete":
            self.expected_rows = table.filter(~self.expression)
        elif self.kind == "update":
            selected = table.filter(self.expression)
            updated = selected.set_column(BASE.get_field_index("value"), "value", pc.add(selected["value"], 17))
            keep = ~self.expression | ds.field("region").is_null()
            self.expected_rows = pa.concat_tables([table.filter(keep), updated])
        elif self.kind == "merge":
            self.expected_rows = pa.concat_tables([table.filter(~ds.field("id").isin(self.input["id"].to_pylist())), self.input])
        elif self.kind == "evolve":
            self.expected_rows = table.append_column("campaign", pa.nulls(len(table), type=pa.string()))
        else:
            self.expected_rows = self.fixture.previous if self.kind == "restore" else table
        return fingerprint(self.expected_rows.to_pylist(), self.expected_rows.column_names)

    def verify(self, actual, path):
        if self.kind in CHANGES:
            table = DeltaTable(str(path))
            if table.version() != self.expected_version:
                raise ValueError(f"Expected version {self.expected_version}, got {table.version()}")
            if self.kind == "checkpoint":
                checkpoints = list((path / "_delta_log").glob("*.checkpoint.parquet"))
                if len(checkpoints) != 1:
                    raise ValueError(f"Expected one classic checkpoint, got {checkpoints}")
                # In this private trial clone, removing JSON proves the checkpoint can open by itself.
                for commit in (path / "_delta_log").glob("*.json"):
                    commit.unlink()
                table = DeltaTable(str(path))
            if self.kind == "compact" and len(table.file_uris()) >= len(self.fixture.adds):
                raise ValueError("Compaction did not reduce the active file count")
            if column_schema(json.loads(table.schema().to_json())) != column_schema(delta_schema(self.expected_rows.schema)):
                raise ValueError("Committed schema differs from oracle")
            columns = self.expected_rows.column_names
            rows = table.to_pyarrow_table(engine="datafusion").to_pylist()
            actual = fingerprint(rows, columns)
        if actual != self.expected:
            raise ValueError(f"Result differs from oracle: {repr(actual)[:180]} != {repr(self.expected)[:180]}")


class TypeScriptBench:
    def __init__(self, runtime, sync_writes):
        self.sync_writes = sync_writes
        self.process = subprocess.Popen(typescript_command(runtime, HERE / "typescript.mjs"), stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, text=True, encoding="utf-8")

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=15)

    def request(self, command, **args):
        self.process.stdin.write(dump({"command": command, "syncWrites": self.sync_writes, **args}) + "\n")
        self.process.stdin.flush()
        line = self.process.stdout.readline()
        if not line:
            raise RuntimeError(f"TypeScript worker exited with status {self.process.poll()}")
        response = json.loads(line)
        if not response["ok"]:
            raise RuntimeError(response["error"])
        return response

    def measure(self, job, path):
        columnar = (job.kind == "append" or job.kind == "overwrite" and not job.case.get("where")
                    or job.kind == "create" and len(job.input) > 0)
        input_data = {"rowCount": len(job.input), "inputColumns": job.input.to_pydict()} if columnar else {
            "rows": job.input.to_pylist() if job.input is not None else None
        }
        self.request("prepare", caseSpec=job.case, path=str(path), scanColumns=job.columns,
                     schema=delta_schema(job.schema), **input_data)
        result = self.request("measure")
        return result["ms"], result.get("value")


def time(operation, normalize=lambda value: value):
    start = perf_counter_ns()
    value = operation()
    return (perf_counter_ns() - start) / 1_000_000, normalize(value)


class RustBench:
    def measure(self, job, path, read_engine):
        kind = job.kind
        if kind == "open":
            def open_schema():
                table = DeltaTable(str(path), version=job.version)
                return [[field.name for field in table.schema().fields], table.version()]
            return time(open_schema)
        if kind == "create":
            if len(job.input) == 0:
                from deltalake import Schema
                schema = Schema.from_json(dump(delta_schema(job.schema)))
                return time(lambda: DeltaTable.create(str(path), schema))
            return time(lambda: write_deltalake(str(path), job.input, writer_properties=WRITER))
        table = DeltaTable(str(path))
        if kind == "read":
            def read():
                if job.limit is not None and read_engine == "datafusion":
                    query = "SELECT " + ", ".join(f"\"{col}\"" for col in job.columns) + " FROM bench"
                    if job.condition:
                        query += " WHERE " + job.condition.replace("`", "\"")
                    stream = QueryBuilder().register("bench", table).execute(query + f" LIMIT {job.limit}")
                    result = pa.RecordBatchReader.from_stream(stream).read_all()
                elif read_engine == "pyarrow":
                    dataset = table.to_pyarrow_dataset(file_pruning_predicate=job.condition)
                    scan = dataset.scanner(columns=job.columns, filter=job.expression)
                    result = scan.to_table() if job.limit is None else scan.head(job.limit)
                else:
                    result = table.to_pyarrow_table(columns=job.columns, filters=job.condition, engine="datafusion")
                return result.to_pylist()
            return time(read, lambda rows: fingerprint(rows, job.columns))
        if kind == "history":
            return time(lambda: [[entry["version"], entry["operation"]] for entry in table.history(job.limit)])
        if kind == "files":
            return time(lambda: sorted(relative(path, uri) for uri in table.file_uris()))
        if kind in {"append", "overwrite"}:
            return time(lambda: write_deltalake(table, job.input, mode=kind, predicate=job.condition,
                                                writer_properties=WRITER))
        if kind == "delete":
            return time(lambda: table.delete(job.condition, writer_properties=WRITER))
        if kind == "update":
            return time(lambda: table.update(updates={"value": "value + 17"}, predicate=job.condition,
                                             writer_properties=WRITER))
        if kind == "merge":
            return time(lambda: table.merge(job.input, "target.id = source.id", source_alias="source",
                                            target_alias="target", writer_properties=WRITER)
                        .when_matched_update_all().when_not_matched_insert_all().execute())
        if kind == "evolve":
            return time(lambda: table.alter.add_columns(Field("campaign", "string", nullable=True)))
        if kind == "checkpoint":
            return time(table.create_checkpoint)
        if kind == "compact":
            return time(lambda: table.optimize.compact(writer_properties=WRITER))
        if kind == "vacuum":
            return time(lambda: sorted(relative(path, uri) for uri in table.vacuum(
                retention_hours=0, enforce_retention_duration=False, dry_run=True, full=True)))
        if kind == "restore":
            return time(lambda: table.restore(job.version))
        raise ValueError(kind)


class SparkBench(SparkReference):
    def measure(self, job, path):
        kind = job.kind
        if kind == "open":
            def open_schema():
                reader = self.spark.read.format("delta")
                if job.version is not None:
                    reader = reader.option("versionAsOf", job.version)
                table = reader.load(str(path))
                return table.schema.fieldNames(), table

            def verify_snapshot(opened):
                columns, table = opened
                if job.version is not None:
                    # The history fixture appends exactly the same number of rows at every version.
                    rows_per_version = len(job.fixture.rows) // (job.fixture.version + 1)
                    count, partial = divmod(table.count(), rows_per_version)
                    if partial:
                        raise ValueError("Historical snapshot has a partial commit")
                    return [columns, count - 1]
                log = self.spark._jvm.org.apache.spark.sql.delta.DeltaLog.forTable(self.spark._jsparkSession, str(path))
                return [columns, log.snapshot().version()]

            return time(open_schema, verify_snapshot)
        if kind == "read" or kind == "files":
            data = self.spark.read.format("delta").load(str(path))
            if kind == "files":
                return time(lambda: sorted(relative(path, uri) for uri in data.inputFiles()))

            def read():
                projected = data.where(job.condition) if job.condition else data
                projected = projected.select(*job.columns)
                return (projected.limit(job.limit) if job.limit is not None else projected).collect()
            return time(read, lambda rows: fingerprint(rows, job.columns))
        if kind == "create" and len(job.input) == 0:
            return time(lambda: self.create(path, delta_schema(job.schema)))
        if kind in {"create", "append", "overwrite", "merge"}:
            source = self.dataframe(job.input.to_pylist(), delta_schema(job.schema))
        if kind in {"create", "append", "overwrite"}:
            def write():
                writer = source.write.format("delta").mode("error" if kind == "create" else kind)
                writer = writer.option("compression", "snappy")
                if job.condition:
                    writer = writer.option("replaceWhere", job.condition)
                writer.save(str(path))
            return time(write)
        if kind == "checkpoint":
            table = self.spark._jvm.org.apache.spark.sql.delta.DeltaLog.forTable(self.spark._jsparkSession, str(path))
            return time(lambda: table.checkpoint())
        if kind == "vacuum":
            return time(lambda: self.vacuum(path, 0, False))
        if kind == "evolve":
            query = f"ALTER TABLE {self.location(path)} ADD COLUMNS (campaign STRING)"
            return time(lambda: self.spark.sql(query).collect())
        table = self.table(path)
        if kind == "history":
            return time(lambda: [[entry["version"], entry["operation"]] for entry in table.history(job.limit).collect()])
        if kind == "delete":
            return time(lambda: table.delete(job.condition))
        if kind == "update":
            return time(lambda: table.update(condition=job.condition, set={"value": "value + 17"}))
        if kind == "merge":
            return time(lambda: table.alias("target").merge(source.alias("source"), "target.id = source.id")
                        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        if kind == "compact":
            return time(lambda: table.optimize().executeCompaction())
        if kind == "restore":
            return time(lambda: table.restoreToVersion(job.version))
        raise ValueError(kind)


def run(args, root, catalog):
    selected = [case for case in catalog if not args.case or any(case["id"].startswith(prefix) for prefix in args.case)]
    if not selected:
        raise ValueError("No matching workloads")
    fixtures = build(root / "fixtures", {case["fixture"] for case in selected if "fixture" in case})
    engines = args.engine or ENGINES
    build_digest = hashlib.sha256()
    if "typescript" in engines:
        for file in sorted((HERE.parent / "dist").glob("*.js")):
            build_digest.update(file.name.encode("utf-8") + b"\0" + file.read_bytes())
    reference_versions = {"delta-rs": version("deltalake"), "spark": version("pyspark"),
                          "spark-delta": version("delta-spark"), "pyarrow": version("pyarrow")}
    if "typescript" in engines:
        reference_versions[args.typescript_runtime] = subprocess.check_output(
            [args.typescript_runtime, "--version"], text=True).splitlines()[0]
    report = {"versions": reference_versions, "host": platform.platform(), "trials": args.trials,
              "typescriptProfile": {"syncWrites": args.sync_writes, "appendInput": "prepared column vectors",
                                    "populatedCreateInput": "prepared column vectors",
                                    "wholeTableOverwriteInput": "prepared column vectors",
                                    "largePageCodec": "zstd level -3",
                                    "compaction": "copy compatible row groups",
                                    "smallFileLayout": "one row group for flat files up to 4096 rows"},
              "typescriptRuntime": args.typescript_runtime if "typescript" in engines else None,
              "typescriptBuildSha256": build_digest.hexdigest() if "typescript" in engines else None,
              "warmups": args.warmups, "rustReadEngines": args.rust_read_engine, "workloads": [],
              "fixtures": {name: {"rows": len(fixture.rows), "version": fixture.version, "files": len(fixture.adds),
                                  "parquetBytes": sum(add["size"] for add in fixture.adds)}
                           for name, fixture in fixtures.items()}}
    with ExitStack() as stack:
        refs = {}
        if "typescript" in engines:
            refs["typescript"] = TypeScriptBench(args.typescript_runtime, args.sync_writes)
            stack.callback(refs["typescript"].close)
        if "delta-rs" in engines:
            refs["delta-rs"] = RustBench()
        if "spark-delta" in engines:
            refs["spark-delta"] = SparkBench(root)
            stack.callback(refs["spark-delta"].close)
        for index, case in enumerate(selected):
            job = Workload(case, fixtures.get(case.get("fixture")))
            variants = [(engine, None) for engine in engines]
            if job.kind == "read" and "delta-rs" in engines:
                variants.remove(("delta-rs", None))
                variants.extend(("delta-rs", reader) for reader in args.rust_read_engine)
            times, errors = defaultdict(list), {}
            for trial in range(args.warmups + args.trials):
                offset = (index + trial) % len(variants)
                for engine, reader in variants[offset:] + variants[:offset]:
                    label = engine if reader is None else f"{engine}/{reader}"
                    if label in errors:
                        continue
                    path = job.fixture.path if job.fixture and job.kind not in CHANGES | {"open"} else clone(
                        job.fixture, root / f"{case['id']}-{label.replace('/', '-')}-{trial}",
                        buffered=engine == "typescript" and job.kind in CHANGES and not args.sync_writes)
                    try:
                        ref = refs[engine]
                        ms, actual = ref.measure(job, path, reader) if engine == "delta-rs" else ref.measure(job, path)
                        job.verify(actual, path)
                        if trial >= args.warmups:
                            times[label].append(ms)
                    except Exception as error:
                        errors[label] = str(error)[:2000]
                        if args.fail_fast:
                            raise
            medians = {label: median(samples) for label, samples in times.items() if len(samples) == args.trials}
            rust = min((ms for label, ms in medians.items() if label.startswith("delta-rs")), default=None)
            ts, spark = medians.get("typescript"), medians.get("spark-delta")
            win = ts < min(rust, spark) if None not in (ts, rust, spark) and not errors else None
            report["workloads"].append({"id": case["id"], "kind": job.kind, "medianMs": medians,
                                        "samplesMs": times, "errors": errors, "fasterThanBoth": win,
                                        "verifiedResults": {label: len(samples) for label, samples in times.items()},
                                        "rowFingerprint": job.expected if job.kind in CHANGES | {"read"} else None})
            indicators = ", ".join(f"{label} {ms:.2f} ms" for label, ms in medians.items())
            print(f"{case['id']} {'WIN' if win else 'MISS' if win is False else 'UNRANKED'} {indicators}", flush=True)
            for label, error in errors.items():
                print(f"  {label}: {error.splitlines()[0]}", flush=True)
            if args.report:
                args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    complete = sum(item["fasterThanBoth"] is not None for item in report["workloads"])
    faster = sum(item["fasterThanBoth"] is True for item in report["workloads"])
    print(f"{faster}/{complete} comparable workloads faster than both, {len(selected) - complete} unranked", flush=True)
    return not any(item["errors"] for item in report["workloads"]) and (
        not args.require_wins or faster == len(catalog))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", action="append", help="Select workload ID prefixes (repeatable)")
    parser.add_argument("--typescript-runtime", choices=["node", "bun", "deno"], default="node")
    parser.add_argument("--engine", choices=ENGINES, action="append")
    parser.add_argument("--rust-read-engine", choices=("datafusion", "pyarrow"), action="append",
                        help="Select reference read APIs. By default the faster of both sets the Rust baseline.")
    parser.add_argument("--sync-writes", action=argparse.BooleanOptionalAction, default=False)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--warmups", type=int, default=2)
    parser.add_argument("--work-dir", type=Path, help="Directory under which to stage temporary tables")
    parser.add_argument("--report", type=Path, help="Write samples and verified results as JSON")
    parser.add_argument("--fail-fast", action="store_true")
    parser.add_argument("--require-wins", action="store_true", help="Exit successfully only if all 50 workloads win")
    args = parser.parse_args()
    if args.trials < 1 or args.warmups < 0:
        parser.error("Expected positive trials and non-negative warmups")
    args.rust_read_engine = args.rust_read_engine or ["datafusion", "pyarrow"]
    catalog = json.loads((HERE / "workloads.json").read_text(encoding="utf-8"))
    if len(catalog) != 50 or len({item["id"] for item in catalog}) != 50:
        raise ValueError("Expected 50 unique workloads")
    with TemporaryDirectory(prefix="delta-bench-", dir=args.work_dir) as temp:
        success = run(args, Path(temp), catalog)
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
