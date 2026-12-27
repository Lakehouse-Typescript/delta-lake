"""Exercise recovery on a shared log, using the local parity dependencies."""

import argparse
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from cases import BASE, expectation, field, row, struct
from references import RustReference, SparkReference, TypeScriptReference, column_schema, log_actions


EXTRA = field("source", "string")
EVOLVED = struct(*BASE["fields"], EXTRA)


def check_state(readers, path, version, schema, expected):
    for reader in readers:
        actual = reader.call("snapshot", path, schema=True)
        expectation(f"{reader.name} version", version, actual["version"])
        expectation(f"{reader.name} schema", column_schema(schema), actual["schema"])
        rows = sorted(actual["rows"], key=lambda item: item["id"])
        expectation(f"{reader.name} row count", len(expected), len(rows))
        for index, (want, got) in enumerate(zip(expected, rows)):
            expectation(f"{reader.name} row {index}", want, got)


def recovery(ts, rust, path):
    transaction = {"appId": "orders", "version": 2**53 + 1}
    first = row(1, 10)
    rust.create(path, BASE, [first], cdf=True)
    before = set(path.rglob("*.parquet"))
    result = ts.call("stream_append", path, rows=[row(2, 20)], transaction=transaction, interrupt="before")
    expectation("interrupted after staging", {"interrupted": "before", "staged": True}, result)
    expectation("staged files cleaned", before, set(path.rglob("*.parquet")))
    expectation("transaction still pending", None, rust.transaction(path, transaction["appId"]))
    check_state([ts, rust], path, 0, BASE, [first])

    rust.add_columns(path, [EXTRA])
    competing = dict(row(3, 30), source="rust")
    rust.append(path, [competing])
    resumed = dict(row(2, 20), source="stream")
    result = ts.call("stream_append", path, rows=[resumed], transaction=transaction, interrupt="after")
    expectation("lost publish response", {"interrupted": "after", "version": 3}, result)
    expectation("published marker", transaction["version"], rust.transaction(path, transaction["appId"]))
    rust.checkpoint(path)
    result = ts.call("stream_append", path, rows=[resumed], transaction=transaction)
    expectation("skip committed producer", {"version": 3, "consumed": False}, result)
    next_txn = dict(transaction, version=transaction["version"] + 1)
    last = dict(row(4, 40), source="rust")
    rust.append(path, [last], transaction=next_txn)
    expectation("read Rust marker", next_txn["version"], ts.call("transaction", path, appId=transaction["appId"]))
    check_state([ts, rust], path, 4, EVOLVED, [dict(first, source=None), resumed, competing, last])
    for reader in (ts, rust):
        changes = reader.call("changes", path, start=3, end=4)
        expectation(f"{reader.name} inserts", [(3, 2, "insert"), (4, 4, "insert")],
                    sorted((r["_commit_version"], r["id"], r["_change_type"]) for r in changes))
    print("Interrupted append, schema evolution and transaction replay passed", flush=True)


def vector_kind(path, version):
    return next(action["add"]["deletionVector"]["storageType"] for action in log_actions(path, version)
                if "deletionVector" in action.get("add", {}))


def deletion_vectors(ts, rust, spark, path):
    readers = [ts, rust, spark]
    rows = [row(i, i * 10) for i in range(4096)]
    ts.call("create", path, schema=BASE, rows=rows, deletionVectors=True, cdf=True)
    ts.call("delete", path, predicate=["eq", "id", 1])
    expectation("inline vector", "i", vector_kind(path, 1))
    check_state(readers, path, 1, BASE, [r for r in rows if r["id"] != 1])

    spark.table(path).delete("id IN (3, 5)")
    expectation("Spark sidecar", "u", vector_kind(path, 2))
    spark.add_columns(path, [EXTRA])
    extra = dict(row(-1, 10), source="spark")
    spark.append(path, [extra])
    spark.checkpoint(path)
    visible = [extra, *(dict(r, source=None) for r in rows if r["id"] not in (1, 3, 5))]
    check_state(readers, path, 4, EVOLVED, visible)

    ts.call("delete", path, predicate=["ge", "id", 1500])
    expectation("TypeScript sidecar", "u", vector_kind(path, 5))
    ts.call("checkpoint", path)
    check_state(readers, path, 5, EVOLVED, [r for r in visible if r["id"] < 1500])
    for reader in readers:
        changes = reader.call("changes", path, start=5, end=5)
        expectation(f"{reader.name} deleted rows", [(i, "delete") for i in range(1500, 4096)],
                    sorted((r["id"], r["_change_type"]) for r in changes))
    print("Inline and sidecar deletion vectors, checkpoints and changes passed", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--typescript-runtime", choices=["node", "bun", "deno"], default="node")
    parser.add_argument("--skip-spark", action="store_true", help="Run just the delta-rs recovery scenario.")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="delta-mixed-") as directory, closing(TypeScriptReference(args.typescript_runtime)) as ts:
        root = Path(directory)
        rust = RustReference()
        recovery(ts, rust, root / "recovery")
        if not args.skip_spark:
            with closing(SparkReference(root)) as spark:
                deletion_vectors(ts, rust, spark, root / "vectors")


if __name__ == "__main__":
    main()
