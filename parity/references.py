import base64
import json
import os
import shlex
import subprocess
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow as pa
from deltalake import CommitProperties, DeltaTable as RustTable, Field, Schema, Transaction, write_deltalake

HERE = Path(__file__).resolve().parent
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def canonical(value):
    if isinstance(value, datetime):
        utc = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
        delta = utc - EPOCH
        return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, bytes):
        return {"$binary": base64.b64encode(value).decode("ascii")}
    if hasattr(value, "asDict"):
        return canonical(value.asDict())
    if isinstance(value, dict):
        return {key: canonical(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [canonical(item) for item in value]
    return value


def encode_ts(value):
    if isinstance(value, datetime):
        return {"$long": str(canonical(value))}
    if type(value) is int and abs(value) > 9007199254740991:
        return {"$long": str(value)}
    if isinstance(value, dict):
        return {key: encode_ts(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [encode_ts(item) for item in value]
    return canonical(value)


def column_schema(schema):
    def logical_type(value):
        if isinstance(value, str):
            return value.replace(", ", ",")
        return {key: (
            [dict(name=field["name"], type=logical_type(field["type"]), nullable=field["nullable"], metadata={})
             for field in child] if key == "fields" else logical_type(child) if isinstance(child, (str, dict)) else child
        ) for key, child in value.items()}

    return [[field["name"], logical_type(field["type"]), field["nullable"]] for field in schema["fields"]]


def path_of(uri):
    parsed = urlparse(uri)
    return Path(unquote(parsed.path)) if parsed.scheme == "file" else Path(unquote(uri))


def relative(path, uri):
    resolved = path_of(uri)
    return resolved.relative_to(path).as_posix() if resolved.is_absolute() else resolved.as_posix()


def sql_literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, bool):
        return str(value).upper()
    if isinstance(value, (int, float)):
        return str(value)
    raise ValueError(f"Unsupported parity literal {value!r}")


def sql_predicate(predicate):
    op, column, *rest = predicate
    if op == "isnull":
        return f"{column} IS NULL"
    symbol = {"eq": "=", "ge": ">="}[op]
    return f"{column} {symbol} {sql_literal(rest[0])}"


def dynamic_predicate(rows, fields):
    groups = list(dict.fromkeys(tuple(row.get(field) for field in fields) for row in rows))
    return " OR ".join(
        "(" + " AND ".join(sql_predicate(("isnull", field) if value is None else ("eq", field, value))
                           for field, value in zip(fields, group)) + ")"
        for group in groups
    )


def log_actions(path, version):
    with (path / "_delta_log" / f"{version:020d}.json").open() as log:
        return [json.loads(line) for line in log if line.strip()]


def typescript_command(runtime, script):
    if runtime == "deno":
        return ["deno", "run", "--no-check", "--node-modules-dir=manual", "--allow-read", "--allow-write", str(script)]
    return [runtime, str(script)]


class TypeScriptReference:
    name = "typescript"

    def __init__(self, runtime="node"):
        self.process = subprocess.Popen(
            typescript_command(runtime, HERE / "typescript.mjs"), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            text=True, encoding="utf-8",
        )

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=15)

    def call(self, operation, path, **args):
        request = {"op": operation, "path": str(path), **args}
        self.process.stdin.write(json.dumps(encode_ts(request), allow_nan=False) + "\n")
        self.process.stdin.flush()
        line = self.process.stdout.readline()
        if not line:
            raise RuntimeError(f"TypeScript worker closed with status {self.process.poll()}")
        response = json.loads(line)
        if not response["ok"]:
            raise RuntimeError(f'{response["name"]}: {response["message"]}' +
                               (f' ({response["cause"]})' if response.get("cause") else ""))
        return response["value"]


class PythonReference:
    def call(self, operation, path, **args):
        return getattr(self, operation)(path, **args)


class KernelReference(PythonReference):
    name = "rust-kernel"

    def __init__(self, binary):
        self.binary = binary

    def snapshot(self, path, version=None, schema=False):
        command = [str(self.binary), str(path)]
        if version is not None:
            command.append(str(version))
        result = subprocess.run(command, capture_output=True, check=False)
        if result.returncode:
            raise RuntimeError(result.stderr.decode("utf-8", errors="replace").strip())
        stream = pa.ipc.open_stream(result.stdout)
        metadata = stream.schema.metadata
        value = {
            "version": int(metadata[b"delta.version"]),
            "rows": canonical(stream.read_all().to_pylist(maps_as_pydicts="strict")),
        }
        if schema:
            value["schema"] = column_schema(json.loads(metadata[b"delta.schema"]))
        return value


class RustReference(PythonReference):
    name = "delta-rs"

    def table(self, path):
        return RustTable(str(path))

    def changed_version(self, path):
        return self.table(path).version()

    def create(self, path, schema, rows=(), partitions=(), appendOnly=False, cdf=False,
               name=None, description=None, maxRowsPerFile=None):
        config = {}
        if appendOnly:
            config["delta.appendOnly"] = "true"
        if cdf:
            config["delta.enableChangeDataFeed"] = "true"
        if rows:
            write_deltalake(str(path), self.arrow(rows, schema), partition_by=list(partitions),
                            configuration=config, name=name, description=description)
        else:
            RustTable.create(str(path), Schema.from_json(json.dumps(schema)), partition_by=list(partitions),
                             configuration=config, name=name, description=description)

    def arrow(self, rows, schema):
        arrow = pa.schema(Schema.from_json(json.dumps(schema)).to_arrow())
        return pa.Table.from_pylist(list(rows), schema=arrow)

    def snapshot(self, path, version=None, timestamp=None, schema=False, metadata=False, files=False,
                 rows=True, predicate=None, columns=None, limit=None):
        table = self.table(path)
        if version is not None or timestamp is not None:
            table.load_as_version(version if version is not None else EPOCH + timedelta(milliseconds=timestamp))
        result = {"version": table.version()}
        if schema:
            result["schema"] = column_schema(json.loads(table.schema().to_json()))
        if metadata:
            value = table.metadata()
            result["metadata"] = {"partitions": value.partition_columns, "name": value.name,
                                  "description": value.description, "properties": value.configuration}
        if files:
            adds = pa.table(table.get_add_actions(flatten=False)).to_pylist()
            result["files"] = [[relative(path, add["path"]), canonical(add.get("partition", {}))] for add in adds]
        if rows:
            filters = None
            if predicate:
                op, column, *value = predicate
                if op == "isnull":
                    filters = [(column, "=", None)]
                else:
                    filters = [(column, {"eq": "=", "ge": ">="}[op], value[0])]
            advanced = {"columnMapping", "deletionVectors", "typeWidening", "typeWidening-preview"}
            protocol = table.protocol()
            features = set(protocol.reader_features or [])
            engine = "datafusion" if protocol.min_reader_version == 2 or features & advanced else "pyarrow"
            data = table.to_pyarrow_table(columns=columns, filters=filters, engine=engine).to_pylist(maps_as_pydicts="strict")
            result["rows"] = [self.normalize_maps(row) for row in data[:limit]]
        return canonical(result)

    def normalize_maps(self, value):
        if isinstance(value, list) and value and all(isinstance(pair, tuple) and len(pair) == 2 for pair in value):
            return {key: self.normalize_maps(item) for key, item in value}
        if isinstance(value, dict):
            return {key: self.normalize_maps(item) for key, item in value.items()}
        if isinstance(value, list):
            return [self.normalize_maps(item) for item in value]
        return canonical(value)

    def append(self, path, rows, transaction=None, maxRowsPerFile=None, schema=None):
        table = self.table(path)
        properties = None
        if transaction:
            version = table.transaction_version(transaction["appId"])
            if version is not None and version >= transaction["version"]:
                return table.version()
            properties = CommitProperties(app_transactions=[Transaction(transaction["appId"], transaction["version"])])
        actual = schema or json.loads(table.schema().to_json())
        write_deltalake(str(path), self.arrow(rows, actual), mode="append", commit_properties=properties)
        return self.changed_version(path)

    def concurrent_append(self, path, batches):
        with ThreadPoolExecutor(max_workers=len(batches)) as pool:
            return list(pool.map(lambda rows: self.append(path, rows), batches))

    def overwrite(self, path, rows, predicate=None, dynamic=False, schema=None, partitions=None):
        table = self.table(path)
        filter_sql = sql_predicate(predicate) if predicate else None
        if dynamic:
            filter_sql = dynamic_predicate(rows, table.metadata().partition_columns)
        actual = schema or json.loads(table.schema().to_json())
        write_deltalake(str(path), self.arrow(rows, actual), mode="overwrite",
                        schema_mode="overwrite" if schema else None, partition_by=partitions, predicate=filter_sql)
        return self.changed_version(path)

    def delete(self, path, predicate=None):
        self.table(path).delete(sql_predicate(predicate) if predicate else None)
        return self.changed_version(path)

    def update(self, path, predicate, expression):
        field = expression["field"]
        self.table(path).update(updates={field: f"{field} + {expression['add']}"}, predicate=sql_predicate(predicate))
        return self.changed_version(path)

    def merge(self, path, rows, keys, matched="update", unmatched="insert"):
        table = self.table(path)
        source = self.arrow(rows, json.loads(table.schema().to_json()))
        join = " AND ".join(f"target.{key} = source.{key}" for key in keys)
        merger = table.merge(source, predicate=join, source_alias="source", target_alias="target")
        if matched == "update":
            merger = merger.when_matched_update_all()
        elif matched == "delete":
            merger = merger.when_matched_delete()
        if unmatched == "insert":
            merger = merger.when_not_matched_insert_all()
        merger.execute()
        return self.changed_version(path)

    def merge_clauses(self, path, rows, schema, options):
        merger = self.table(path).merge(self.arrow(rows, schema), options["on"],
                                        source_alias="source", target_alias="target")
        for clause in options.get("whenMatched", []):
            if clause["action"] == "delete":
                merger = merger.when_matched_delete(predicate=clause.get("condition"))
            else:
                merger = merger.when_matched_update(updates=clause["set"], predicate=clause.get("condition"))
        for clause in options.get("whenNotMatched", []):
            merger = merger.when_not_matched_insert(updates=clause["values"], predicate=clause.get("condition"))
        for clause in options.get("whenNotMatchedBySource", []):
            if clause["action"] == "delete":
                merger = merger.when_not_matched_by_source_delete(predicate=clause.get("condition"))
            else:
                merger = merger.when_not_matched_by_source_update(updates=clause["set"], predicate=clause.get("condition"))
        merger.execute()
        return self.changed_version(path)

    def add_columns(self, path, fields):
        self.table(path).alter.add_columns(list(Schema.from_json(json.dumps({"type": "struct", "fields": fields})).fields))
        return self.changed_version(path)

    def history(self, path, limit):
        return [[row["version"], row["operation"]] for row in self.table(path).history(limit)]

    def checkpoint(self, path):
        self.table(path).create_checkpoint()

    def transaction(self, path, appId):
        return self.table(path).transaction_version(appId)

    def changes(self, path, start, end):
        data = pa.RecordBatchReader.from_stream(self.table(path).load_cdf(starting_version=start, ending_version=end)).read_all()
        return [{**canonical(row), "_commit_timestamp": row["_commit_timestamp"] is not None} for row in data.to_pylist()]

    def compact(self, path):
        self.table(path).optimize.compact()
        return self.changed_version(path)

    def restore(self, path, version):
        self.table(path).restore(version)
        return self.changed_version(path)

    def set_properties(self, path, properties):
        self.table(path).alter.set_table_properties(properties, raise_if_not_exists=False)
        return self.changed_version(path)

    def vacuum(self, path, hours, enforce):
        return sorted(relative(path, uri) for uri in self.table(path).vacuum(
            retention_hours=hours, dry_run=True, enforce_retention_duration=enforce, full=True,
        ))


class SparkReference(PythonReference):
    name = "spark-delta"

    def __init__(self, temp):
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
        jars = os.environ.get("DELTA_PARITY_SPARK_JARS")
        snappy = os.environ.get("DELTA_PARITY_SNAPPY_DIR")
        builder = (SparkSession.builder.master("local[2]").appName("delta-lake-parity")
                   .config("spark.ui.enabled", "false")
                   .config("spark.ui.showConsoleProgress", "false")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "8")
                   .config("spark.driver.memory", "2g")
                   .config("spark.driver.host", "127.0.0.1")
                   .config("spark.driver.bindAddress", "127.0.0.1")
                   .config("spark.sql.session.timeZone", "UTC")
                   .config("spark.sql.warehouse.dir", str(temp / "warehouse"))
                   .config("spark.local.dir", str(temp / "spark-local"))
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.databricks.delta.snapshotPartitions", "1")
                   .config("spark.databricks.delta.properties.defaults.enableDeletionVectors", "false"))
        builder = builder.config("spark.jars", jars) if jars else configure_spark_with_delta_pip(builder)
        if snappy:
            builder = builder.config("spark.driver.extraJavaOptions", shlex.quote(f"-Dorg.xerial.snappy.lib.path={snappy}"))
        self.spark = builder.getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")

    def close(self):
        self.spark.stop()

    def table(self, path):
        from delta.tables import DeltaTable
        return DeltaTable.forPath(self.spark, str(path))

    def location(self, path):
        return "delta.`" + str(path).replace("`", "``") + "`"

    def changed_version(self, path):
        return self.table(path).history(1).collect()[0]["version"]

    def dataframe(self, rows, schema):
        from pyspark.sql.types import StructType
        return self.spark.createDataFrame(list(rows), StructType.fromJson(schema))

    def create(self, path, schema, rows=(), partitions=(), appendOnly=False, cdf=False,
               name=None, description=None, maxRowsPerFile=None):
        config = {}
        if appendOnly:
            config["delta.appendOnly"] = "true"
        if cdf:
            config["delta.enableChangeDataFeed"] = "true"
        if not rows:
            from delta.tables import DeltaTable
            from pyspark.sql.types import StructType
            builder = DeltaTable.create(self.spark).location(str(path)).addColumns(StructType.fromJson(schema))
            if partitions:
                builder = builder.partitionedBy(*partitions)
            for key, value in config.items():
                builder = builder.property(key, value)
            if description:
                builder = builder.comment(description)
            builder.execute()
            return
        writer = self.dataframe(rows, schema).write.format("delta").mode("error").options(**config)
        if partitions:
            writer = writer.partitionBy(*partitions)
        if maxRowsPerFile:
            writer = writer.option("maxRecordsPerFile", maxRowsPerFile)
        writer.save(str(path))

    def snapshot(self, path, version=None, timestamp=None, schema=False, metadata=False, files=False,
                 rows=True, predicate=None, columns=None, limit=None):
        reader = self.spark.read.format("delta")
        if version is not None:
            reader = reader.option("versionAsOf", version)
        elif timestamp is not None:
            instant = EPOCH + timedelta(milliseconds=timestamp)
            reader = reader.option("timestampAsOf", instant.strftime("%Y-%m-%d %H:%M:%S.%f"))
        data = reader.load(str(path))
        requested = self.changed_version(path) if version is None else version
        result = {"version": requested}
        if schema:
            result["schema"] = column_schema(data.schema.jsonValue())
        if metadata:
            detail = self.table(path).detail().collect()[0]
            result["metadata"] = {"partitions": detail["partitionColumns"], "name": detail["name"],
                                  "description": detail["description"], "properties": detail["properties"]}
        if files:
            result["files"] = [[relative(path, uri), {}] for uri in data.inputFiles()]
        if rows:
            if predicate:
                data = data.where(sql_predicate(predicate))
            if columns is not None:
                data = data.select(*columns)
            if limit is not None:
                data = data.limit(limit)
            result["rows"] = [canonical(row) for row in data.collect()]
        return result

    def append(self, path, rows, transaction=None, maxRowsPerFile=None, schema=None):
        actual = schema or self.spark.read.format("delta").load(str(path)).schema.jsonValue()
        writer = self.dataframe(rows, actual).write.format("delta").mode("append")
        if transaction:
            writer = writer.option("txnAppId", transaction["appId"]).option("txnVersion", transaction["version"])
        if maxRowsPerFile:
            writer = writer.option("maxRecordsPerFile", maxRowsPerFile)
        writer.save(str(path))
        return self.changed_version(path)

    def concurrent_append(self, path, batches):
        with ThreadPoolExecutor(max_workers=len(batches)) as pool:
            return list(pool.map(lambda rows: self.append(path, rows), batches))

    def overwrite(self, path, rows, predicate=None, dynamic=False, schema=None, partitions=None):
        actual = schema or self.spark.read.format("delta").load(str(path)).schema.jsonValue()
        writer = self.dataframe(rows, actual).write.format("delta").mode("overwrite")
        if predicate:
            writer = writer.option("replaceWhere", sql_predicate(predicate))
        if dynamic:
            writer = writer.option("partitionOverwriteMode", "dynamic")
        if schema:
            writer = writer.option("overwriteSchema", "true")
        if partitions is not None:
            writer = writer.partitionBy(*partitions)
        writer.save(str(path))
        return self.changed_version(path)

    def delete(self, path, predicate=None):
        self.table(path).delete(sql_predicate(predicate) if predicate else None)
        return self.changed_version(path)

    def update(self, path, predicate, expression):
        field = expression["field"]
        self.table(path).update(condition=sql_predicate(predicate), set={field: f"{field} + {expression['add']}"})
        return self.changed_version(path)

    def merge(self, path, rows, keys, matched="update", unmatched="insert"):
        schema = self.spark.read.format("delta").load(str(path)).schema.jsonValue()
        source = self.dataframe(rows, schema)
        join = " AND ".join(f"target.{key} = source.{key}" for key in keys)
        merger = self.table(path).alias("target").merge(source.alias("source"), join)
        if matched == "update":
            merger = merger.whenMatchedUpdateAll()
        elif matched == "delete":
            merger = merger.whenMatchedDelete()
        if unmatched == "insert":
            merger = merger.whenNotMatchedInsertAll()
        merger.execute()
        return self.changed_version(path)

    def merge_clauses(self, path, rows, schema, options):
        source = self.dataframe(rows, schema).alias("source")
        merger = self.table(path).alias("target").merge(source, options["on"])
        for clause in options.get("whenMatched", []):
            if clause["action"] == "delete":
                merger = merger.whenMatchedDelete(condition=clause.get("condition"))
            else:
                merger = merger.whenMatchedUpdate(set=clause["set"], condition=clause.get("condition"))
        for clause in options.get("whenNotMatched", []):
            merger = merger.whenNotMatchedInsert(values=clause["values"], condition=clause.get("condition"))
        for clause in options.get("whenNotMatchedBySource", []):
            if clause["action"] == "delete":
                merger = merger.whenNotMatchedBySourceDelete(condition=clause.get("condition"))
            else:
                merger = merger.whenNotMatchedBySourceUpdate(set=clause["set"], condition=clause.get("condition"))
        merger.execute()
        return self.changed_version(path)

    def add_columns(self, path, fields):
        from pyspark.sql.types import DataType
        declarations = ", ".join(
            f"`{field['name']}` {DataType.fromDDL(field['type']).simpleString()}" for field in fields
        )
        self.spark.sql(f"ALTER TABLE {self.location(path)} ADD COLUMNS ({declarations})").collect()
        return self.changed_version(path)

    def history(self, path, limit):
        return [[row["version"], row["operation"]] for row in self.table(path).history(limit).collect()]

    def checkpoint(self, path):
        jtable = self.spark._jvm.org.apache.spark.sql.delta.DeltaLog.forTable(self.spark._jsparkSession, str(path))
        jtable.checkpoint()

    def transaction(self, path, appId):
        version = self.changed_version(path)
        for current in range(version, -1, -1):
            for action in log_actions(path, current):
                if "txn" in action and action["txn"]["appId"] == appId:
                    return action["txn"]["version"]
        return None

    def changes(self, path, start, end):
        reader = self.spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start)
        if end is not None:
            reader = reader.option("endingVersion", end)
        return [{**canonical(row), "_commit_timestamp": row["_commit_timestamp"] is not None}
                for row in reader.load(str(path)).collect()]

    def compact(self, path):
        self.table(path).optimize().executeCompaction()
        return self.changed_version(path)

    def restore(self, path, version):
        self.table(path).restoreToVersion(version)
        return self.changed_version(path)

    def set_properties(self, path, properties):
        sets = {key: value for key, value in properties.items() if value is not None}
        unsets = [key for key, value in properties.items() if value is None]
        if sets:
            items = ", ".join(f"{sql_literal(k)} = {sql_literal(v)}" for k, v in sets.items())
            self.spark.sql(f"ALTER TABLE {self.location(path)} SET TBLPROPERTIES ({items})").collect()
        if unsets:
            items = ", ".join(map(sql_literal, unsets))
            self.spark.sql(f"ALTER TABLE {self.location(path)} UNSET TBLPROPERTIES ({items})").collect()
        return self.changed_version(path)

    def vacuum(self, path, hours, enforce):
        key = "spark.databricks.delta.retentionDurationCheck.enabled"
        previous = self.spark.conf.get(key, "true")
        self.spark.conf.set(key, str(enforce).lower())
        try:
            rows = self.spark.sql(f"VACUUM {self.location(path)} RETAIN {hours} HOURS DRY RUN").collect()
            return sorted(relative(path, row[0]) for row in rows)
        finally:
            self.spark.conf.set(key, previous)

    def widening_fixture(self, path):
        from cases import field, struct
        self.create(path, struct(field("byte_long", "byte")), rows=[{"byte_long": 1}])
        self.set_properties(path, {"delta.enableTypeWidening": "true"})
        self.spark.sql(f"ALTER TABLE {self.location(path)} ALTER COLUMN byte_long TYPE BIGINT").collect()
        self.append(path, [{"byte_long": 9223372036854775807}])
