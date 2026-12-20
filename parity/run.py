import argparse
import json
import os
import shutil
import sys
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

from cases import BASE, BASE_ROWS, FIXTURE_CASES, NEW, SORTED, rejected, row, run_case, setup
from references import HERE, KernelReference, RustReference, SparkReference, TypeScriptReference

WRITES = {
    "01-create-empty", "02-create-with-data", "03-create-partitioned", "04-create-cdf",
    "05-create-append-only", "15-read-nested", "16-read-exact-numerics", "17-read-timestamp-ntz",
    "19-list-active-files", "20-checkpoint-classic", "29-append", "30-concurrent-append",
    "31-idempotent-append", "32-overwrite", "33-overwrite-predicate", "34-overwrite-dynamic-partitions",
    "37-overwrite-schema", "38-add-nullable-column", "39-delete-predicate", "40-delete-all",
    "41-update-expression", "42-merge-upsert", "43-merge-delete", "44-merge-composite",
    "45-cdf-insert", "46-cdf-rewrite", "47-compact", "48-restore", "49-set-properties", "51-merge-clauses",
}


def seeds(temp, rust):
    result = {name: temp / name for name in ("base", "partitioned", "cdf", "history", "checkpoint")}
    rust.create(result["base"], BASE, BASE_ROWS)
    rust.create(result["partitioned"], BASE, BASE_ROWS, partitions=["region"])
    rust.create(result["cdf"], BASE, BASE_ROWS, cdf=True)
    shutil.copytree(result["base"], result["history"])
    rust.append(result["history"], [NEW])
    rust.append(result["history"], [row(6, 60)])
    shutil.copytree(result["history"], result["checkpoint"])
    # Generate the earlier checkpoint, then require the reader to replay the final JSON commit.
    from deltalake import DeltaTable
    table = DeltaTable(str(result["checkpoint"]), version=1)
    table.create_checkpoint()
    (result["checkpoint"] / "_delta_log" / "00000000000000000000.json").unlink()
    for kind in ("java", "rust"):
        value = os.environ.get(f"DELTA_PARITY_{kind.upper()}_FIXTURES")
        if value:
            result[kind] = Path(value).resolve()
    return result


def main():
    parser = argparse.ArgumentParser(description="Run the Delta Lake operation parity suite.")
    parser.add_argument("--case", action="append", help="Case ID or prefix. Repeat to select several.")
    parser.add_argument("--typescript-runtime", choices=["node", "bun", "deno"], default="node")
    parser.add_argument("--engine", choices=["typescript", "spark-delta", "delta-rs"], action="append")
    parser.add_argument("--report", type=Path, help="Write JSON evidence into this file.")
    parser.add_argument("--no-cross-read", action="store_true", help="Skip additional interoperability checks while debugging.")
    args = parser.parse_args()

    manifest = json.loads((HERE / "operations.json").read_text())
    if len(manifest) != 51 or len({case["id"] for case in manifest}) != 51:
        raise RuntimeError("The operation manifest must define 51 unique case IDs")
    selected = [case for case in manifest if not args.case or any(case["id"].startswith(prefix) for prefix in args.case)]
    if not selected:
        parser.error("No matching operation IDs")

    requested = set(args.engine or ["typescript", "spark-delta", "delta-rs"])
    evidence = []
    started = monotonic()
    with TemporaryDirectory(prefix="delta-parity-", dir=os.environ.get("DELTA_PARITY_TMP")) as directory:
        temp = Path(directory)
        rust = RustReference()
        engines = {}
        kernel = None
        try:
            if "typescript" in requested:
                engines["typescript"] = TypeScriptReference(args.typescript_runtime)
            if "delta-rs" in requested:
                engines["delta-rs"] = rust
            if "spark-delta" in requested:
                engines["spark-delta"] = SparkReference(temp)
            kernel_binary = Path(os.environ.get(
                "DELTA_PARITY_KERNEL_BIN", HERE / "kernel-oracle" / "target" / "debug" / "delta-kernel-parity-oracle",
            )).resolve()
            if kernel_binary.is_file():
                kernel = KernelReference(kernel_binary)
            fixtures = seeds(temp, rust)
            if "spark-delta" in engines and any(case["id"] == "28-read-type-widening" for case in selected):
                fixtures["widening"] = temp / "widening"
                engines["spark-delta"].widening_fixture(fixtures["widening"])

            for case in selected:
                case_id = case["id"]
                record = {"id": case_id, "results": {}}
                paths = {}
                advanced = {}
                for name, engine in engines.items():
                    target = temp / "tables" / name / case_id
                    target.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        setup(case_id, target, fixtures)
                        result = run_case(case_id, engine, target)
                        if case_id in FIXTURE_CASES:
                            advanced[name] = SORTED(result)
                        record["results"][name] = "pass"
                        paths[name] = target
                    except Exception as error:
                        message = f"{type(error).__name__}: {error}"
                        if (case_id == "28-read-type-widening" and name == "delta-rs" and kernel
                                and "unsupported table features required" in message.lower()):
                            try:
                                advanced["rust-kernel"] = SORTED(run_case(case_id, kernel, target))
                                record["results"][name] = f"Rust Kernel passed; delta-rs reported {message}"
                            except Exception as fallback:
                                record["results"][name] = f"FAIL {message}; Rust Kernel: {fallback}"
                        else:
                            record["results"][name] = f"FAIL {message}"
                if len(advanced) > 1:
                    streams = list(advanced.items())
                    first_name, first_rows = streams[0]
                    for other_name, other_rows in streams[1:]:
                        if first_rows != other_rows:
                            first_diff = next(((a, b) for a, b in zip(first_rows, other_rows) if a != b), None)
                            record["results"]["row comparison"] = (
                                f"FAIL {first_name} and {other_name} returned different rows; first difference: {first_diff!r}"
                            )
                if case_id == "28-read-type-widening" and "widening" in fixtures:
                    preview = {key: value for key, value in fixtures.items() if key != "widening"}
                    for name, engine in engines.items():
                        target = temp / "tables" / name / "28-preview"
                        try:
                            setup(case_id, target, preview)
                            if name == "spark-delta":
                                rejected(lambda: engine.call("snapshot", target),
                                         ("delta_unsupported_type_change_in_schema",))
                                record["results"]["preview spark-delta"] = "unsupported legacy decimal widening rejected as expected"
                            else:
                                try:
                                    run_case(case_id, engine, target)
                                    record["results"][f"preview {name}"] = "pass"
                                except Exception as error:
                                    if name != "delta-rs" or not kernel or "unsupported table features" not in str(error).lower():
                                        raise
                                    run_case(case_id, kernel, target)
                                    record["results"][f"preview {name}"] = f"Rust Kernel passed; delta-rs reported {error}"
                        except Exception as error:
                            record["results"][f"preview {name}"] = f"FAIL {type(error).__name__}: {error}"
                if not args.no_cross_read and case_id in WRITES and "typescript" in engines and "typescript" in paths:
                    for name, target in paths.items():
                        if name == "typescript":
                            continue
                        other = engines[name]
                        ts = engines["typescript"]
                        try:
                            for location in (paths["typescript"], target):
                                left = ts.call("snapshot", location, schema=True)
                                right = other.call("snapshot", location, schema=True)
                                for result in (left, right):
                                    result["rows"] = SORTED(result["rows"])
                                assert left == right, f"version, schema, or rows differ on {location.parent.name} table: {left!r} != {right!r}"
                            record["results"][f"cross-read {name}"] = "pass"
                        except Exception as error:
                            record["results"][f"cross-read {name}"] = f"FAIL {type(error).__name__}: {error}"
                    if kernel:
                        try:
                            location = paths["typescript"]
                            ts_value = engines["typescript"].call("snapshot", location, schema=True)
                            kernel_value = kernel.call("snapshot", location, schema=True)
                            for result in (ts_value, kernel_value):
                                result["rows"] = SORTED(result["rows"])
                            assert ts_value == kernel_value, "Rust Kernel read differs on TypeScript table"
                            record["results"]["cross-read rust-kernel"] = "pass"
                        except Exception as error:
                            record["results"]["cross-read rust-kernel"] = f"FAIL {type(error).__name__}: {error}"
                evidence.append(record)
                failures = [(key, value) for key, value in record["results"].items() if value.startswith("FAIL")]
                print(f"{case_id} {'FAIL' if failures else 'PASS'}", flush=True)
                for key, value in failures:
                    print(f"  {key}: {value}", flush=True)
        finally:
            if args.report:
                args.report.parent.mkdir(parents=True, exist_ok=True)
                versions = {"delta-rs": version("deltalake")}
                if "spark-delta" in engines:
                    versions.update({"spark-delta": version("delta-spark"), "spark": version("pyspark")})
                if kernel:
                    versions["rust-kernel"] = "0.30.1"
                report = {
                    "referenceVersions": versions, "engines": list(engines),
                    "typescriptRuntime": args.typescript_runtime if "typescript" in engines else None,
                    "elapsedSeconds": round(monotonic() - started, 1), "operations": evidence,
                }
                args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")
            for engine in [*engines.values(), kernel]:
                if hasattr(engine, "close"):
                    engine.close()
    passed = sum(not any(status.startswith("FAIL") for status in case["results"].values()) for case in evidence)
    print(f"{passed}/{len(evidence)} selected operations passed on {', '.join(engines)}.")
    return 0 if passed == len(evidence) else 1


if __name__ == "__main__":
    sys.exit(main())
