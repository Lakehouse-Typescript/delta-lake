"""Deterministic local Delta logs and shared Parquet inputs for the benchmark."""
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
from uuid import NAMESPACE_URL, uuid5

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from deltalake import DeltaTable


START = 1_600_000_000_000
BASE = pa.schema([
    ("id", pa.int64()), ("value", pa.int64()), ("region", pa.string()),
    ("segment", pa.int32()), ("label", pa.string()), ("note", pa.string()),
])
WIDE = pa.schema([("id", pa.int64()), *((f"c{i:02}", pa.string() if i % 4 == 0 else pa.int32())
                                      for i in range(1, 25))])
RICH = pa.schema([
    ("id", pa.int64()), ("payload", pa.binary()), ("balance", pa.decimal128(24, 4)),
    ("event", pa.struct([("kind", pa.string()), ("weights", pa.list_(pa.int32()))])),
    ("tags", pa.list_(pa.string())),
])


def delta_schema(schema):
    def delta_type(dtype):
        for primitive, name in [(pa.int64(), "long"), (pa.int32(), "integer"), (pa.string(), "string"),
                                (pa.binary(), "binary")]:
            if dtype == primitive:
                return name
        if pa.types.is_struct(dtype):
            return delta_schema(dtype)
        if pa.types.is_list(dtype):
            return {"type": "array", "elementType": delta_type(dtype.value_type), "containsNull": dtype.value_field.nullable}
        if pa.types.is_decimal(dtype):
            return f"decimal({dtype.precision},{dtype.scale})"
        raise TypeError(dtype)

    return {"type": "struct", "fields": [
        {"name": f.name, "type": delta_type(f.type), "nullable": f.nullable, "metadata": {}} for f in schema
    ]}


def flat(count, start=0, spread=True, nullable_partition=False):
    ids = range(start, start + count)
    return pa.table({
        "id": list(ids),
        "value": [i * 17 % 65521 for i in ids],
        "region": [None if nullable_partition and i % 17 == 0 else f"r{i % 8 if spread else 0}" for i in ids],
        "segment": [i % 8 for i in ids],
        "label": [f"item-{i:09}-{i * 104729 % 999983:06}" for i in ids],
        "note": [None if i % 11 == 0 else f"note-{i % 24}" for i in ids],
    }, schema=BASE)


def wide(count):
    columns = {"id": list(range(count))}
    for index, field in enumerate(list(WIDE)[1:], 1):
        columns[field.name] = [f"β-{i % (29 + index)}" if index % 4 == 0 else (i * index) % 131071
                               for i in range(count)]
    return pa.table(columns, schema=WIDE)


def rich(count):
    return pa.table({
        "id": [9_007_199_254_740_993 + i for i in range(count)],
        "payload": [None if i % 13 == 0 else bytes((i + offset * 7) % 256 for offset in range(i % 65))
                    for i in range(count)],
        "balance": [Decimal(f"{i % 3 - 1}.{i % 10000:04d}") for i in range(count)],
        "event": [None if i % 17 == 0 else {"kind": f"k{i % 7}", "weights": [i, None, i + 5]}
                  for i in range(count)],
        "tags": [[], ["new", None], ["old", "β"], None] * (count // 4),
    }, schema=RICH)


def dump(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def commit(path, version, actions, operation="WRITE"):
    timestamp = START + 1000 * version
    file = path / "_delta_log" / f"{version:020d}.json"
    info = {"commitInfo": {"timestamp": timestamp, "operation": operation,
                           "operationParameters": {"mode": "Append"}, "isBlindAppend": True}}
    file.write_text("".join(dump(entry) + "\n" for entry in [info, *actions]), encoding="utf-8")
    os.utime(file, (timestamp / 1000, timestamp / 1000))


def data_files(path, table, partitions, rows_per_file, prefix="part"):
    groups = defaultdict(list)
    if partitions:
        for index, value in enumerate(table[partitions[0]].to_pylist()):
            groups[value].append(index)
    else:
        groups[None] = None
    adds = []
    for key, indices in groups.items():
        group = table.take(indices) if indices is not None else table
        for start in range(0, len(group), rows_per_file):
            rows = group.slice(start, rows_per_file).drop_columns(partitions)
            name = f"{prefix}-{len(adds):05}.parquet"
            file = path / name
            pq.write_table(rows, file, compression="snappy", row_group_size=64_000)
            os.utime(file, (START / 1000, START / 1000))
            bounds = {name: pc.min_max(rows[name]).as_py() for name in rows.column_names
                      if pa.types.is_integer(rows[name].type) or pa.types.is_string(rows[name].type)}
            stats = {
                "numRecords": len(rows),
                "minValues": {name: stat["min"] for name, stat in bounds.items() if stat["min"] is not None},
                "maxValues": {name: stat["max"] for name, stat in bounds.items() if stat["max"] is not None},
                "nullCount": {name: rows[name].null_count for name in bounds},
            }
            partition_values = {name: None if key is None else str(key) for name in partitions}
            adds.append({"path": name, "size": file.stat().st_size, "modificationTime": START, "dataChange": True,
                         "partitionValues": partition_values, "stats": dump(stats)})
    return adds


@dataclass
class Fixture:
    path: Path
    rows: pa.Table
    adds: list
    partitions: tuple = ()
    version: int = 0
    previous: pa.Table | None = None
    obsolete: tuple = ()


def create(path, rows, rows_per_file, partitions=()):
    (path / "_delta_log").mkdir(parents=True)
    metadata = {
        "id": str(uuid5(NAMESPACE_URL, f"delta-lake-ts-benchmark/{path.name}")),
        "format": {"provider": "parquet", "options": {}},
        "partitionColumns": list(partitions),
        "configuration": {"delta.checkpointInterval": "10000", "delta.deletedFileRetentionDuration": "interval 36500 days"},
        "schemaString": dump(delta_schema(rows.schema)), "createdTime": START,
    }
    adds = data_files(path, rows, partitions, rows_per_file)
    commit(path, 0, [{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}, {"metaData": metadata},
                     *({"add": add} for add in adds)], "CREATE TABLE")
    return Fixture(path, rows, adds, partitions), metadata


def build(root, names):
    result = {}
    for name in sorted(names):
        path = root / name
        if name in {"history", "checkpoint"}:
            old_schema = BASE.remove(BASE.get_field_index("note"))
            fixture, metadata = create(path, flat(128).drop_columns(["note"]), 128)
            all_rows = [fixture.rows]
            for version in range(1, 65):
                rows = flat(128, version * 128)
                if version < 16:
                    rows = rows.select(old_schema.names)
                adds = data_files(path, rows, (), 128, f"append-{version:03}")
                actions = [{"add": add} for add in adds]
                if version == 16:
                    actions.insert(0, {"metaData": {**metadata, "schemaString": dump(delta_schema(BASE))}})
                commit(path, version, actions)
                all_rows.append(rows)
                fixture.adds.extend(adds)
            fixture.rows = pa.concat_tables(all_rows, promote_options="default")
            fixture.version = 64
            if name == "checkpoint":
                DeltaTable(str(path), version=60).create_checkpoint()
                for version in range(61):
                    (path / "_delta_log" / f"{version:020d}.json").unlink()
        elif name == "obsolete":
            fixture, _ = create(path, flat(512), 128)
            replacement = flat(64, 10_000)
            replacement_files = data_files(path, replacement, (), 128, "replacement")
            removals = [{"remove": {
                "path": add["path"], "deletionTimestamp": START, "dataChange": True, "extendedFileMetadata": True,
                "size": add["size"], "partitionValues": add["partitionValues"],
            }} for add in fixture.adds]
            commit(path, 1, [*removals, *({"add": add} for add in replacement_files)])
            fixture.previous, fixture.rows = fixture.rows, replacement
            fixture.obsolete = tuple(add["path"] for add in fixture.adds)
            fixture.adds, fixture.version = replacement_files, 1
        else:
            setups = {
                "tiny": lambda: (flat(64), 64, ()),
                "partitioned": lambda: (flat(100_000, nullable_partition=True), 12500, ("region",)),
                "clustered": lambda: (flat(100_000), 5_000, ()),
                "numeric": lambda: (flat(48_000), 6_000, ("segment",)),
                "large": lambda: (pa.table({"id": range(1_000_000),
                                            "value": [i * 17 % 65521 for i in range(1_000_000)]}), 125_000, ()),
                "wide": lambda: (wide(24_000), 8_000, ()),
                "rich": lambda: (rich(20_000), 5_000, ()),
                "many": lambda: (flat(16_384), 16, ()),
                "smallfiles": lambda: (flat(5_120), 160, ()),
            }
            fixture, _ = create(path, *setups[name]())
        result[name] = fixture
    return result


def clone(fixture, path, *, buffered=False):
    if fixture is not None:
        shutil.copytree(fixture.path, path, copy_function=os.link)
        if buffered:
            for log in (path / "_delta_log").glob("[0-9]*.json"):
                actions = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines() if line]
                metadata = [action["metaData"] for action in actions if "metaData" in action]
                if not metadata:
                    continue
                for entry in metadata:
                    entry["configuration"]["delta-lake-ts.writeDurability"] = "buffered"
                times = log.stat()
                replacement = log.with_suffix(".tmp")
                replacement.write_text("".join(dump(action) + "\n" for action in actions), encoding="utf-8")
                os.utime(replacement, ns=(times.st_atime_ns, times.st_mtime_ns))
                replacement.replace(log)
    return path
