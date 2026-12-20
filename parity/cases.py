import json
import os
import shutil
from datetime import datetime
from decimal import Decimal
from time import time

from references import column_schema, log_actions, relative

SCHEMA_TYPES = {"id": "long", "value": "long", "region": "string"}


def field(name, kind, nullable=True):
    return {"name": name, "type": kind, "nullable": nullable, "metadata": {}}


def struct(*fields):
    return {"type": "struct", "fields": list(fields)}


BASE = struct(*(field(name, kind) for name, kind in SCHEMA_TYPES.items()))
REQUIRED = struct(field("id", "long", False), field("value", "long"), field("region", "string"))
REPLACEMENT = struct(field("key", "string"), field("value", "long"))


def row(id, value, region="east"):
    return {"id": id, "value": value, "region": region}


BASE_ROWS = [row(1, 10), row(2, 20, "west"), row(3, 30, None), row(4, 40)]
NEW = row(5, 50, "west")
SORTED = lambda records: sorted(records, key=lambda record: json.dumps(record, sort_keys=True))
TICK = 1735689600000

FIXTURE_CASES = {
    "22-replay-multipart": ("java", "kernel-pagination-multi-part-checkpoints", 2, 2000),
    "23-replay-v2-json": ("rust", "v2-json-sidecars-struct-stats-only", 5, 5),
    "24-replay-v2-parquet": ("rust", "v2-parquet-sidecars-struct-stats-only", 5, 5),
    "25-apply-deletion-vector": ("rust", "table-with-dv-small", 1, 8),
    "26-column-mapping-name": ("java", "data-reader-primitives-column-mapping-name", 0, 11),
    "27-column-mapping-id": ("java", "column-mapping-id", 0, 20),
    "28-read-type-widening": ("rust", "type-widening", 2, 2),
}

CREATE_CASES = {
    "01-create-empty", "02-create-with-data", "03-create-partitioned", "04-create-cdf",
    "05-create-append-only", "07-inspect-schema", "15-read-nested", "16-read-exact-numerics",
    "17-read-timestamp-ntz", "36-enforce-not-null",
}

TEMPLATES = {
    "08-open-latest": "history", "09-version-travel": "history",
    "10-timestamp-travel": "history", "18-history": "history", "48-restore": "history",
    "03-create-partitioned": None, "12-filter-partition": "partitioned",
    "13-read-null-partition": "partitioned", "34-overwrite-dynamic-partitions": "partitioned",
    "45-cdf-insert": "cdf", "46-cdf-rewrite": "cdf",
    "51-merge-clauses": "cdf",
    "21-replay-checkpoint": "checkpoint", "47-compact": "partitioned",
}


def setup(case, path, fixtures):
    if case in CREATE_CASES:
        return
    if case in FIXTURE_CASES:
        if case == "28-read-type-widening" and "widening" in fixtures:
            shutil.copytree(fixtures["widening"], path)
            return
        group, name, version, _ = FIXTURE_CASES[case]
        shutil.copytree(fixtures[group] / name, path)
        if case in ("22-replay-multipart", "23-replay-v2-json", "24-replay-v2-parquet"):
            first_commit_to_keep = 1 if case == "22-replay-multipart" else version
            for entry in (path / "_delta_log").glob("*.json"):
                if len(entry.stem) == 20 and entry.stem.isnumeric() and int(entry.stem) < first_commit_to_keep:
                    entry.unlink()
    else:
        shutil.copytree(fixtures[TEMPLATES.get(case, "base")], path)


def expectation(section, expected, actual):
    assert actual == expected, f"{section}: expected {expected!r}, got {actual!r}"
    return actual


def rejected(invoke, matches):
    try:
        invoke()
    except Exception as error:
        message = str(error).lower()
        assert any(word in message for word in matches), f"Unexpected failure: {error}"
        return True
    raise AssertionError("Expected the operation to reject")


def run_case(case, engine, path):
    def call(operation, **options):
        return engine.call(operation, path, **options)

    def snapshot(**options):
        return call("snapshot", **options)

    def rows(expected, **options):
        return expectation("rows", SORTED(expected), SORTED(snapshot(**options)["rows"]))

    def verify_version(expected):
        return expectation("version", expected, snapshot(rows=False)["version"])

    if case in {"01-create-empty", "02-create-with-data", "03-create-partitioned", "04-create-cdf", "05-create-append-only"}:
        given = [] if case == "01-create-empty" else BASE_ROWS
        call("create", schema=BASE, rows=given,
             partitions=["region"] if case == "03-create-partitioned" else [],
             cdf=case == "04-create-cdf", appendOnly=case == "05-create-append-only")
        initial = snapshot(schema=True, metadata=True)
        expectation("initial version", 0, initial["version"])
        expectation("initial rows", SORTED(given), SORTED(initial["rows"]))
        expectation("initial columns", column_schema(BASE), initial["schema"])
        if case == "03-create-partitioned":
            expectation("partition columns", ["region"], initial["metadata"]["partitions"])
            values = {action["add"]["partitionValues"]["region"] for action in log_actions(path, 0) if "add" in action}
            expectation("partition values", {None, "east", "west"}, values)
        if case == "04-create-cdf":
            expectation("change data property", "true", initial["metadata"]["properties"]["delta.enableChangeDataFeed"])
            expected = [{**item, "_change_type": "insert", "_commit_version": 0, "_commit_timestamp": True} for item in given]
            expectation("initial change feed", SORTED(expected), SORTED(call("changes", start=0, end=0)))
        if case == "05-create-append-only":
            call("append", rows=[NEW])
            rejected(lambda: call("delete", predicate=["eq", "id", 1]), ("append-only", "appendonly", "append only"))
            rows([*given, NEW])
            verify_version(1)
        return

    if case == "06-create-existing":
        rejected(lambda: call("create", schema=BASE, rows=[NEW]), ("already exist", "already exists", "already a delta"))
        rows(BASE_ROWS)
        verify_version(0)
        return

    if case == "07-inspect-schema":
        call("create", schema=REQUIRED, rows=[], partitions=["region"], description="Parity table")
        value = snapshot(schema=True, metadata=True, rows=False)
        expectation("schema", column_schema(REQUIRED), value["schema"])
        expectation("partitions", ["region"], value["metadata"]["partitions"])
        expectation("description", "Parity table", value["metadata"]["description"])
        return

    if case == "08-open-latest":
        rows([*BASE_ROWS, NEW, row(6, 60)])
        call("append", rows=[row(7, 70)])
        verify_version(3)
        rows([*BASE_ROWS, NEW, row(6, 60)], version=2)
        rows([*BASE_ROWS, NEW, row(6, 60), row(7, 70)])
        return

    if case == "09-version-travel":
        rows(BASE_ROWS, version=0)
        rows([*BASE_ROWS, NEW], version=1)
        verify_version(2)
        return

    if case == "10-timestamp-travel":
        recent = (int(time()) - 60) * 1000
        for version in range(3):
            log = path / "_delta_log" / f"{version:020d}.json"
            seconds = (recent + version * 10000) / 1000
            os.utime(log, (seconds, seconds))
        rows([*BASE_ROWS, NEW], timestamp=recent + 15000)
        rows(BASE_ROWS, timestamp=recent)
        return

    if case == "11-project-columns":
        data = snapshot(columns=["value", "id"])["rows"]
        expectation("projected rows", SORTED([{"value": item["value"], "id": item["id"]} for item in BASE_ROWS]), SORTED(data))
        assert all(list(item) == ["value", "id"] for item in data), data
        return

    if case == "12-filter-partition":
        rows([row(1, 10), row(4, 40)], predicate=["eq", "region", "east"])
        return

    if case == "13-read-null-partition":
        value = [item for item in snapshot()["rows"] if item["id"] == 3]
        expectation("null partition", [row(3, 30, None)], value)
        return

    if case == "14-limit-scan":
        values = snapshot(predicate=["ge", "id", 2], limit=2)["rows"]
        expectation("limited rows", 2, len(values))
        assert all(item["id"] >= 2 for item in values), values
        return

    if case == "15-read-nested":
        nested = struct(field("id", "long"), field("details", struct(
            field("scores", {"type": "array", "elementType": "long", "containsNull": True}),
            field("labels", {"type": "map", "keyType": "string", "valueType": "long", "valueContainsNull": True}),
        )))
        records = [{"id": 1, "details": {"scores": [1, None, 2], "labels": {"priority": 7, "small": None}}},
                   {"id": 2, "details": {"scores": [], "labels": {}}}, {"id": 3, "details": None}]
        call("create", schema=nested, rows=records)
        rows(records)
        return

    if case == "16-read-exact-numerics":
        schema = struct(field("id", "long"), field("amount", "decimal(38,10)"))
        amount = "-9876543210123456789012345678.1234567890"
        call("create", schema=schema, rows=[{"id": 9007199254740993, "amount": Decimal(amount)}])
        rows([{"id": 9007199254740993, "amount": amount}])
        return

    if case == "17-read-timestamp-ntz":
        schema = struct(field("stamp", "timestamp_ntz"))
        call("create", schema=schema, rows=[{"stamp": datetime(1969, 12, 31, 23, 59, 59, 999999)}])
        rows([{"stamp": -1}])
        return

    if case == "18-history":
        expectation("history", [[2, "WRITE"], [1, "WRITE"]], call("history", limit=2))
        return

    if case == "19-list-active-files":
        before = {name for name, _ in snapshot(files=True, rows=False)["files"]}
        assert before, "Original snapshot must contain data files"
        call("overwrite", rows=[NEW])
        after = {name for name, _ in snapshot(files=True, rows=False)["files"]}
        removed = {relative(path, entry["remove"]["path"]) for entry in log_actions(path, 1) if "remove" in entry}
        added = {relative(path, entry["add"]["path"]) for entry in log_actions(path, 1) if "add" in entry}
        expectation("tombstones", before, removed)
        expectation("active files", added, after)
        assert after and not after.intersection(before), after
        return

    if case == "20-checkpoint-classic":
        call("append", rows=[NEW])
        call("checkpoint")
        checkpoint = path / "_delta_log" / "00000000000000000001.checkpoint.parquet"
        assert checkpoint.exists(), f"No classic checkpoint at {checkpoint}"
        (path / "_delta_log" / "00000000000000000000.json").unlink()
        rows([*BASE_ROWS, NEW])
        verify_version(1)
        return

    if case == "21-replay-checkpoint":
        rows([*BASE_ROWS, NEW, row(6, 60)])
        verify_version(2)
        return

    if case in FIXTURE_CASES:
        _, _, version, count = FIXTURE_CASES[case]
        values = snapshot()
        if case == "28-read-type-widening" and (path / "_delta_log" / "00000000000000000003.json").is_file():
            version = 3
            old = snapshot(version=0, schema=True)
            expectation("pre-widening type", [["byte_long", "byte", True]], old["schema"])
            expectation("pre-widening rows", [{"byte_long": 1}], old["rows"])
            expectation("post-widening type", [["byte_long", "long", True]], snapshot(schema=True)["schema"])
        expectation("fixture version", version, values["version"])
        expectation("fixture rows", count, len(values["rows"]))
        if case == "25-apply-deletion-vector":
            expectation("live positions", list(range(1, 9)), sorted(item["value"] for item in values["rows"]))
        if case == "28-read-type-widening":
            expectation("widened integers", [1, 9223372036854775807], sorted(item["byte_long"] for item in values["rows"]))
        return values["rows"]

    if case in {"29-append", "30-concurrent-append", "31-idempotent-append"}:
        if case == "30-concurrent-append":
            call("concurrent_append", batches=[[NEW], [row(6, 60)]])
            rows([*BASE_ROWS, NEW, row(6, 60)])
            verify_version(2)
        else:
            transaction = {"appId": "parity-loader", "version": 42} if case == "31-idempotent-append" else None
            call("append", rows=[NEW], transaction=transaction)
            if transaction:
                call("append", rows=[NEW], transaction=transaction)
                expectation("transaction version", 42, call("transaction", appId="parity-loader"))
            rows([*BASE_ROWS, NEW])
            verify_version(1)
        return

    if case == "32-overwrite":
        call("overwrite", rows=[NEW])
        rows([NEW])
        rows(BASE_ROWS, version=0)
        verify_version(1)
        return

    if case == "33-overwrite-predicate":
        predicate = ["ge", "id", 3]
        rejected(lambda: call("overwrite", rows=[row(2, 0)], predicate=predicate),
                 ("constraint", "replacewhere", "predicate", "does not match", "not satisfy"))
        verify_version(0)
        call("overwrite", rows=[NEW], predicate=predicate)
        rows([*BASE_ROWS[:2], NEW])
        verify_version(1)
        return

    if case == "34-overwrite-dynamic-partitions":
        call("overwrite", rows=[NEW, row(7, 70, None)], dynamic=True)
        rows([row(1, 10), row(4, 40), NEW, row(7, 70, None)])
        verify_version(1)
        return

    if case == "35-reject-schema-mismatch":
        changed_schema = struct(*BASE["fields"], field("unexpected", "string"))
        rejected(lambda: call("append", rows=[{**NEW, "unexpected": "invalid"}], schema=changed_schema),
                 ("schema", "unknown delta column", "expected"))
        rows(BASE_ROWS)
        verify_version(0)
        return

    if case == "36-enforce-not-null":
        call("create", schema=REQUIRED, rows=[])
        rejected(lambda: call("append", rows=[row(None, 10)], schema=BASE),
                 ("null", "non-nullable"))
        rows([])
        verify_version(0)
        return

    if case == "37-overwrite-schema":
        fresh = {"key": "abc", "value": 80}
        call("overwrite", rows=[fresh], schema=REPLACEMENT, partitions=[])
        rows([fresh])
        expectation("new schema", column_schema(REPLACEMENT), snapshot(schema=True, rows=False)["schema"])
        expectation("old schema", column_schema(BASE), snapshot(schema=True, version=0, rows=False)["schema"])
        verify_version(1)
        return

    if case == "38-add-nullable-column":
        call("add_columns", fields=[field("label", "string")])
        call("append", rows=[{**NEW, "label": "added"}])
        rows([{**item, "label": None} for item in BASE_ROWS] + [{**NEW, "label": "added"}])
        verify_version(2)
        return

    if case in {"39-delete-predicate", "40-delete-all"}:
        call("delete", predicate=["eq", "id", 2] if case == "39-delete-predicate" else None)
        rows([item for item in BASE_ROWS if item["id"] != 2] if case == "39-delete-predicate" else [])
        expectation("preserved schema", column_schema(BASE), snapshot(schema=True, rows=False)["schema"])
        verify_version(1)
        return

    if case in {"41-update-expression", "46-cdf-rewrite"}:
        call("update", predicate=["eq", "id", 2], expression={"field": "value", "add": 100})
        rows([row(2, 120, "west") if item["id"] == 2 else item for item in BASE_ROWS])
        verify_version(1)
        if case == "46-cdf-rewrite":
            expected = [{**row(2, amount, "west"), "_change_type": kind, "_commit_version": 1, "_commit_timestamp": True}
                        for amount, kind in [(20, "update_preimage"), (120, "update_postimage")]]
            expectation("update changes", SORTED(expected), SORTED(call("changes", start=1, end=1)))
        return

    if case in {"42-merge-upsert", "43-merge-delete", "44-merge-composite"}:
        if case == "42-merge-upsert":
            call("merge", rows=[row(2, 200, "west"), NEW], keys=["id"])
            rows([row(1, 10), row(2, 200, "west"), row(3, 30, None), row(4, 40), NEW])
        elif case == "43-merge-delete":
            call("merge", rows=[row(2, 200, "west"), NEW], keys=["id"], matched="delete", unmatched="ignore")
            rows([row(1, 10), row(3, 30, None), row(4, 40)])
        else:
            source = [row(1, 100), row(2, 200, "east"), row(3, 300, None)]
            call("merge", rows=source, keys=["id", "region"])
            rows([row(1, 100), *BASE_ROWS[1:], *source[1:]])
        verify_version(1)
        return

    if case == "51-merge-clauses":
        source = [row(1, 0, "delete"), row(2, 3, "increment"), row(5, 7, "add"), row(7, 0, "ignore")]
        options = {
            "on": "source.id = target.id",
            "whenMatched": [
                {"action": "delete", "condition": "source.region = 'delete'"},
                {"action": "update", "condition": "source.region = 'increment'", "set": {"value": "target.value + source.value"}},
            ],
            "whenNotMatched": [{"action": "insert", "condition": "source.region = 'add'",
                                "values": {"id": "source.id", "value": "source.value", "region": "'new'"}}],
            "whenNotMatchedBySource": [
                {"action": "delete", "condition": "target.id = 4"},
                {"action": "update", "set": {"region": "'stale'"}},
            ],
        }
        call("merge_clauses", rows=source, schema=BASE, options=options)
        rows([row(2, 23, "west"), row(3, 30, "stale"), row(5, 7, "new")])
        expected = [(row(1, 10), "delete"), (row(2, 20, "west"), "update_preimage"),
                    (row(2, 23, "west"), "update_postimage"), (row(3, 30, None), "update_preimage"),
                    (row(3, 30, "stale"), "update_postimage"), (row(4, 40), "delete"), (row(5, 7, "new"), "insert")]
        expected = [{**item, "_change_type": kind, "_commit_version": 1, "_commit_timestamp": True}
                    for item, kind in expected]
        expectation("merge changes", SORTED(expected), SORTED(call("changes", start=1, end=1)))
        verify_version(1)
        return

    if case == "45-cdf-insert":
        call("append", rows=[NEW])
        expectation("insert changes", [{**NEW, "_change_type": "insert", "_commit_version": 1, "_commit_timestamp": True}],
                    call("changes", start=1, end=1))
        return

    if case == "47-compact":
        east = row(5, 50)
        call("append", rows=[east])
        call("append", rows=[row(6, 60)])
        before = len(snapshot(rows=False, files=True)["files"])
        untouched = {relative(path, action["add"]["path"]) for action in log_actions(path, 0)
                     if "add" in action and action["add"]["partitionValues"]["region"] != "east"}
        assert untouched, "Expected singleton files in other partitions"
        call("compact")
        after = snapshot(files=True)
        assert len(after["files"]) < before, (before, after["files"])
        assert untouched.issubset({name for name, _ in after["files"]}), after["files"]
        expectation("compaction commit", 3, after["version"])
        flags = [action[kind]["dataChange"] for action in log_actions(path, 3) for kind in ("add", "remove") if kind in action]
        assert flags and not any(flags), flags
        expectation("rows after compaction", SORTED([*BASE_ROWS, east, row(6, 60)]), SORTED(after["rows"]))
        return

    if case == "48-restore":
        historical = snapshot(version=0, files=True, rows=False)["files"]
        call("restore", version=0)
        rows(BASE_ROWS)
        rows([*BASE_ROWS, NEW, row(6, 60)], version=2)
        restored = snapshot(rows=False, files=True)["files"]
        expectation("restored file membership", sorted(name for name, _ in historical), sorted(name for name, _ in restored))
        verify_version(3)
        expectation("restore provenance", [[3, "RESTORE"]], call("history", limit=1))
        return

    if case == "49-set-properties":
        call("set_properties", properties={"delta.appendOnly": "true"})
        expectation("append-only property", "true", snapshot(metadata=True, rows=False)["metadata"]["properties"].get("delta.appendOnly"))
        rejected(lambda: call("delete", predicate=["eq", "id", 1]), ("append-only", "appendonly", "append only"))
        verify_version(1)
        # delta-rs exposes set but no public unset. Explicit false gives its corresponding writer behavior.
        cleared = "false" if engine.name == "delta-rs" else None
        call("set_properties", properties={"delta.appendOnly": cleared})
        expectation("cleared append-only property", cleared, snapshot(metadata=True, rows=False)["metadata"]["properties"].get("delta.appendOnly"))
        call("delete", predicate=["eq", "id", 1])
        rows(BASE_ROWS[1:])
        verify_version(3)
        return

    if case == "50-vacuum-dry-run":
        original = {name for name, _ in snapshot(files=True, rows=False)["files"]}
        call("overwrite", rows=[NEW])
        # The timestamps are made comparable in a disposable test table.
        log = path / "_delta_log" / "00000000000000000001.json"
        entries = log_actions(path, 1)
        for action in entries:
            if "remove" in action:
                action["remove"]["deletionTimestamp"] = TICK
        log.write_text("".join(json.dumps(action) + "\n" for action in entries), encoding="utf8")
        log.with_name("." + log.name + ".crc").unlink(missing_ok=True)
        for name in original:
            os.utime(path / name, (TICK / 1000, TICK / 1000))
        rejected(lambda: call("vacuum", hours=0, enforce=True), ("retention", "168 hours"))
        candidates = set(call("vacuum", hours=1, enforce=False))
        expectation("vacuum candidates", original, candidates)
        assert all((path / name).exists() for name in original), "Dry run removed data"
        rows([NEW])
        verify_version(1)
        return

    raise AssertionError(f"Missing parity case: {case}")
