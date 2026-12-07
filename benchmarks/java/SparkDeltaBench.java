package benchmarks.java;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.tables.DeltaTable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.sql.Date;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class SparkDeltaBench {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static SparkSession spark;
  private static Prepared prepared;

  private SparkDeltaBench() {}

  public static void main(String[] args) throws Exception {
    var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    var output = new PrintWriter(System.out, true, StandardCharsets.UTF_8);
    String line;
    while ((line = input.readLine()) != null) {
      try {
        var request = JSON.readTree(line);
        Object response = handle(request);
        output.println(JSON.writeValueAsString(Map.of("ok", true, "value", response == null ? JSON.nullNode() : response)));
      } catch (Throwable error) {
        var failure = new HashMap<String, Object>();
        failure.put("ok", false);
        failure.put("error", error.toString());
        output.println(JSON.writeValueAsString(failure));
      }
    }
    if (spark != null) {spark.stop();}
  }

  private static Object handle(JsonNode request) throws Exception {
    return switch (request.path("command").asText()) {
      case "init" -> {initialize(request); yield null;}
      case "prepare" -> {prepared = prepare(request); yield null;}
      case "measure" -> measure();
      default -> throw new IllegalArgumentException("Unknown Java benchmark command");
    };
  }

  private static void initialize(JsonNode request) {
    String snappy = System.getenv("DELTA_PARITY_SNAPPY_DIR");
    if (snappy != null && !snappy.isBlank()) {System.setProperty("org.xerial.snappy.lib.path", snappy);}
    spark = SparkSession.builder().master("local[2]").appName("delta-lake-java-benchmark")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "8")
        .config("spark.driver.memory", "2g")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", request.path("warehouse").asText())
        .config("spark.local.dir", request.path("localDir").asText())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.databricks.delta.properties.defaults.enableDeletionVectors", "false")
        .getOrCreate();
    spark.sparkContext().setLogLevel("ERROR");
  }

  private static Prepared prepare(JsonNode request) throws Exception {
    var next = new Prepared();
    next.kind = request.path("kind").asText();
    next.path = request.path("path").asText();
    next.condition = request.path("condition").isNull() ? null : request.path("condition").asText();
    next.version = request.path("version").isNull() ? null : request.path("version").asLong();
    next.limit = request.path("limit").isNull() ? null : request.path("limit").asInt();
    next.rowsPerVersion = request.path("rowsPerVersion").isNull() ? null : request.path("rowsPerVersion").asLong();
    next.columns = new ArrayList<>();
    request.path("columns").forEach(column -> next.columns.add(column.asText()));
    next.schema = (StructType) DataType.fromJson(request.path("schema").toString());

    if (next.kind.equals("read") || next.kind.equals("files")) {
      next.data = spark.read().format("delta").load(next.path);
    }
    if (List.of("history", "delete", "update", "merge", "evolve", "checkpoint", "compact", "vacuum", "restore")
        .contains(next.kind)) {
      next.table = DeltaTable.forPath(spark, next.path);
    }
    if (List.of("create", "append", "overwrite", "merge").contains(next.kind)) {
      var inputRows = readInputRows(request, next.schema);
      if (!inputRows.isEmpty()) {next.source = spark.createDataFrame(inputRows, next.schema);}
    }
    return next;
  }

  private static List<Row> readInputRows(JsonNode request, StructType schema) {
    var result = new ArrayList<Row>();
    JsonNode vectors = request.get("inputColumns");
    JsonNode rows = request.get("rows");
    if (vectors != null && !vectors.isNull()) {
      int count = request.path("rowCount").asInt();
      for (int row = 0; row < count; row++) {
        Object[] values = new Object[schema.size()];
        for (int column = 0; column < schema.size(); column++) {
          StructField field = schema.apply(column);
          values[column] = convert(vectors.path(field.name()).get(row), field.dataType());
        }
        result.add(RowFactory.create(values));
      }
    } else if (rows != null && rows.isArray()) {
      for (JsonNode row : rows) {
        Object[] values = new Object[schema.size()];
        for (int column = 0; column < schema.size(); column++) {
          StructField field = schema.apply(column);
          values[column] = convert(row.get(field.name()), field.dataType());
        }
        result.add(RowFactory.create(values));
      }
    }
    return result;
  }

  private static Object convert(JsonNode node, DataType type) {
    if (node == null || node.isNull()) {return null;}
    if (type instanceof LongType) {return node.bigIntegerValue().longValueExact();}
    if (type.typeName().equals("integer")) {return node.intValue();}
    if (type.typeName().equals("short")) {return node.shortValue();}
    if (type.typeName().equals("byte")) {return node.numberValue().byteValue();}
    if (type.typeName().equals("string")) {return node.asText();}
    if (type instanceof BinaryType) {return Base64.getDecoder().decode(node.asText());}
    if (type instanceof DecimalType) {return new BigDecimal(node.asText());}
    if (type.typeName().equals("boolean")) {return node.booleanValue();}
    if (type.typeName().equals("float")) {return node.floatValue();}
    if (type.typeName().equals("double")) {return node.doubleValue();}
    if (type.typeName().equals("date")) {return Date.valueOf(node.asText());}
    if (type.typeName().equals("timestamp") || type.typeName().equals("timestamp_ntz")) {
      return Timestamp.valueOf(node.asText().replace('T', ' '));
    }
    if (type instanceof StructType struct) {
      Object[] values = new Object[struct.size()];
      for (int index = 0; index < struct.size(); index++) {
        StructField field = struct.apply(index);
        values[index] = convert(node.get(field.name()), field.dataType());
      }
      return RowFactory.create(values);
    }
    if (type instanceof ArrayType array) {
      var values = new ArrayList<>();
      node.forEach(item -> values.add(convert(item, array.elementType())));
      return values;
    }
    throw new IllegalArgumentException("Unsupported benchmark input type: " + type.catalogString());
  }

  private static Object measure() throws Exception {
    long start = System.nanoTime();
    Object raw = execute(prepared);
    double milliseconds = (System.nanoTime() - start) / 1_000_000.0;
    Object value = normalize(raw, prepared);
    return Map.of("ms", milliseconds, "value", value == null ? JSON.nullNode() : value);
  }

  private static Object execute(Prepared job) {
    switch (job.kind) {
      case "open": {
        var reader = spark.read().format("delta");
        if (job.version != null) {reader = reader.option("versionAsOf", job.version);}
        Dataset<Row> data = reader.load(job.path);
        return new OpenResult(data, List.of(data.schema().fieldNames()));
      }
      case "read": {
        Dataset<Row> data = job.data;
        if (job.condition != null) {data = data.where(job.condition);}
        String[] columns = job.columns.toArray(String[]::new);
        data = data.select(columns[0], java.util.Arrays.copyOfRange(columns, 1, columns.length));
        if (job.limit != null) {data = data.limit(job.limit);}
        return new ReadResult(data.collectAsList(), data.schema());
      }
      case "files": return job.data.inputFiles();
      case "history": return job.table.history(job.limit == null ? 20 : job.limit).collectAsList();
      case "create": {
        if (job.source == null) {
          DeltaTable.create(spark).location(job.path).addColumns(job.schema).execute();
        } else {
          job.source.write().format("delta").mode("error").option("compression", "snappy").save(job.path);
        }
        return null;
      }
      case "append": case "overwrite": {
        var writer = job.source.write().format("delta").mode(job.kind).option("compression", "snappy");
        if (job.condition != null) {writer = writer.option("replaceWhere", job.condition);}
        writer.save(job.path);
        return null;
      }
      case "delete": job.table.delete(job.condition); return null;
      case "update": job.table.updateExpr(job.condition, Map.of("value", "value + 17")); return null;
      case "merge":
        job.table.as("target").merge(job.source.as("source"), "target.id = source.id")
            .whenMatched().updateAll().whenNotMatched().insertAll().execute();
        return null;
      case "evolve":
        spark.sql("ALTER TABLE delta.`" + job.path.replace("`", "``") + "` ADD COLUMNS (campaign STRING)").collectAsList();
        return null;
      case "checkpoint": DeltaLog.forTable(spark, job.path).checkpoint(); return null;
      case "compact": job.table.optimize().executeCompaction(); return null;
      case "vacuum": {
        String key = "spark.databricks.delta.retentionDurationCheck.enabled";
        String previous = spark.conf().get(key, "true");
        spark.conf().set(key, "false");
        try {
          return spark.sql("VACUUM delta.`" + job.path.replace("`", "``") + "` RETAIN 0 HOURS DRY RUN").collectAsList();
        } finally {spark.conf().set(key, previous);}
      }
      case "restore": job.table.restoreToVersion(job.version); return null;
      default: throw new IllegalArgumentException("Unknown Java benchmark workload: " + job.kind);
    }
  }

  private static Object normalize(Object raw, Prepared job) throws Exception {
    switch (job.kind) {
      case "open": {
        var opened = (OpenResult) raw;
        long version;
        if (job.version != null) {
          long count = opened.data.count();
          if (job.rowsPerVersion == null || count % job.rowsPerVersion != 0) {
            throw new IllegalStateException("Historical snapshot row count is inconsistent");
          }
          version = count / job.rowsPerVersion - 1;
        } else {
          version = DeltaLog.forTable(spark, job.path).snapshot().version();
        }
        return List.of(opened.columns, version);
      }
      case "read": {
        var result = (ReadResult) raw;
        return fingerprint(result.rows, result.schema, job.columns);
      }
      case "history": {
        var history = (List<Row>) raw;
        var result = new ArrayList<List<Object>>(history.size());
        for (Row row : history) {result.add(List.of(row.getAs("version"), row.getAs("operation")));}
        return result;
      }
      case "files": {
        var files = new ArrayList<String>();
        for (String uri : (String[]) raw) {files.add(relative(job.path, uri));}
        Collections.sort(files);
        return files;
      }
      case "vacuum": {
        var files = new ArrayList<String>();
        for (Row row : (List<Row>) raw) {files.add(relative(job.path, row.getString(0)));}
        Collections.sort(files);
        return files;
      }
      default: return raw;
    }
  }

  private static List<Object> fingerprint(List<Row> rows, StructType schema, List<String> columns) throws Exception {
    var values = new ArrayList<String>(rows.size());
    for (Row row : rows) {
      var projected = new ArrayList<Object>(columns.size());
      for (String name : columns) {
        int index = schema.fieldIndex(name);
        projected.add(canonical(row.get(index), schema.apply(index).dataType()));
      }
      values.add(JSON.writeValueAsString(projected));
    }
    Collections.sort(values);
    var digest = MessageDigest.getInstance("SHA-256");
    for (String value : values) {
      digest.update(value.getBytes(StandardCharsets.UTF_8));
      digest.update((byte) '\n');
    }
    var hex = new StringBuilder();
    for (byte value : digest.digest()) {hex.append(String.format("%02x", value));}
    return List.of(values.size(), hex.toString());
  }

  private static Object canonical(Object value, DataType type) {
    if (value == null) {return null;}
    if (type instanceof BinaryType || value instanceof byte[]) {
      return Map.of("binary", Base64.getEncoder().encodeToString((byte[]) value));
    }
    if (type instanceof DecimalType || value instanceof BigDecimal) {return ((BigDecimal) value).toPlainString();}
    if (type instanceof StructType struct && value instanceof Row row) {
      var fields = new TreeMap<String, Object>();
      for (int index = 0; index < struct.size(); index++) {
        StructField field = struct.apply(index);
        fields.put(field.name(), canonical(row.get(index), field.dataType()));
      }
      return fields;
    }
    if (type instanceof ArrayType array) {
      var values = new ArrayList<Object>();
      if (value instanceof List<?> list) {
        for (Object item : list) {values.add(canonical(item, array.elementType()));}
      } else if (value instanceof scala.collection.Seq<?> sequence) {
        var iterator = sequence.iterator();
        while (iterator.hasNext()) {values.add(canonical(iterator.next(), array.elementType()));}
      } else {
        throw new IllegalArgumentException("Unexpected Spark array value: " + value.getClass().getName());
      }
      return values;
    }
    if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long
        || value instanceof BigInteger) {return value.toString();}
    if (value instanceof Date date) {return date.toString();}
    if (value instanceof Timestamp timestamp) {
      return timestamp.toInstant().toEpochMilli() * 1000L + timestamp.getNanos() / 1000L % 1000L;
    }
    return value;
  }

  private static String relative(String root, String uri) {
    var base = Paths.get(root).toAbsolutePath().normalize();
    var file = uri.startsWith("file:") ? Paths.get(java.net.URI.create(uri)) : Paths.get(uri);
    return base.relativize(file.toAbsolutePath().normalize()).toString().replace('\\', '/');
  }

  private static final class Prepared {
    String kind;
    String path;
    String condition;
    Long version;
    Long rowsPerVersion;
    Integer limit;
    StructType schema;
    List<String> columns;
    DeltaTable table;
    Dataset<Row> data;
    Dataset<Row> source;
  }

  private record OpenResult(Dataset<Row> data, List<String> columns) {}
  private record ReadResult(List<Row> rows, StructType schema) {}
}
