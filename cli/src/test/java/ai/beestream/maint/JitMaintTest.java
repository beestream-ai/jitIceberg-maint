/*
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */
package ai.beestream.maint;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The CLI's CPU-only parts: what CI checks on every change (the GPU paths are validated on AWS). */
class JitMaintTest {
  static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "name", Types.StringType.get()),
          Types.NestedField.required(3, "v", Types.DoubleType.get()));

  @TempDir Path dir;

  @Test
  void parsesOptionsFlagsAndPrefixes() {
    Args a = Args.parse("compact", "--table-path", "/x", "--verify", "--catalog.s3.endpoint=http://m", "extra");
    assertEquals("compact", a.command);
    assertEquals("/x", a.get("table-path"));
    assertTrue(a.flag("verify"));
    assertEquals(Map.of("s3.endpoint", "http://m"), a.prefixed("catalog."));
    assertEquals(List.of("extra"), a.positionals());
    assertThrows(Args.UsageException.class, () -> a.require("column"));
  }

  @Test
  void catalogPropertiesPerType() {
    Map<String, String> glue = Tables.catalogProperties("glue", Args.parse("x", "--warehouse", "s3://b/wh"));
    assertEquals("org.apache.iceberg.aws.glue.GlueCatalog", glue.get("catalog-impl"));
    assertEquals("s3://b/wh", glue.get("warehouse"));
    assertThrows(Args.UsageException.class, () -> Tables.catalogProperties("nope", Args.parse("x")));
  }

  @Test
  void restCatalogFromFileEnvAndFlags() throws IOException {
    Path file = dir.resolve("watsonx.properties");
    Files.writeString(
        file, "s3.endpoint=http://file\ns3.path-style-access=true\ntoken=from-file\nclient.region=us-south\n");
    Map<String, String> env = Map.of("JITMAINT_CATALOG_TOKEN", "from-env", "JITMAINT_S3_ACCESS_KEY_ID", "ak");
    Map<String, String> rest =
        Tables.catalogProperties(
            "rest",
            Args.parse(
                "x", "--uri", "https://mds/mds/iceberg", "--warehouse", "iceberg_data",
                "--catalog-file", file.toString(), "--catalog.s3.endpoint", "http://flag"),
            env);
    assertEquals("rest", rest.get("type"));
    assertEquals("https://mds/mds/iceberg", rest.get("uri"));
    assertEquals("iceberg_data", rest.get("warehouse"));
    assertEquals("true", rest.get("s3.path-style-access"));
    assertEquals("from-env", rest.get("token"));
    assertEquals("ak", rest.get("s3.access-key-id"));
    assertEquals("http://flag", rest.get("s3.endpoint"));
    assertFalse(rest.containsKey("s3.secret-access-key"));
  }

  @Test
  void jsonEscapesAndNests() {
    java.util.LinkedHashMap<String, Object> m = new java.util.LinkedHashMap<>();
    m.put("a", 1);
    m.put("b", "x\"y\n");
    m.put("c", Map.of("d", true));
    assertEquals("{\"a\": 1, \"b\": \"x\\\"y\\n\", \"c\": {\"d\": true}}", Json.of(m));
  }

  @Test
  void estimateScalesWithBytesAndRanges() {
    TableProfile p = new TableProfile("db.t", 2, 10, 53_000_000_000L, 1_000_000_000L, 0, 0, 3, 1000, 1, false, List.of());
    Map<String, String> e = Estimate.of(p, Estimate.MEASURED, true);
    assertTrue(e.get("sorted compaction, GPU").startsWith("~102 s"), e.toString());
    assertTrue(e.containsKey("convert equality deletes"));
    assertTrue(e.get("sorted compaction, GPU saves").contains("x cost"));
    assertEquals(0.0, Estimate.dollars(0, 3.0));
    assertEquals(3.0, Estimate.dollars(3600, 3.0), 1e-9);
  }

  @Test
  void profileFingerprintAndErasureOnARealTable() throws IOException {
    Table table = table(dir.resolve("t").toString(), 1000);
    TableProfile p = TableProfile.of(table);
    assertEquals(1, p.dataFiles());
    assertEquals(1000, p.rows());
    assertEquals(0, p.deleteFiles());
    assertTrue(p.unsupported().isEmpty());
    Verify.Fingerprint f = Verify.fingerprint(table);
    assertEquals(1000, f.rows());
    assertEquals(f, Verify.fingerprint(table));
    Verify.Erasure e = Verify.erasure(table, "id", Set.of(0L, 7L, 5000L));
    assertEquals(2, e.rowsRead());
    assertEquals(2, e.rowsStored());
    assertFalse(e.complete());
  }

  @Test
  void keysAreTypedAsTheColumn() throws IOException {
    Table table = table(dir.resolve("k").toString(), 10);
    Path keys = dir.resolve("keys.txt");
    Files.writeString(keys, "3\n3\n\n9\n");
    assertEquals(List.of(3L, 9L), JitMaint.keys(table, "id", keys.toString()));
    assertEquals(List.of("3", "9"), JitMaint.keys(table, "name", keys.toString()));
    assertThrows(Args.UsageException.class, () -> JitMaint.keys(table, "v", keys.toString()));
  }

  @Test
  void helpAndUnknownCommand() {
    assertEquals(0, JitMaint.run("help"));
    assertEquals(2, JitMaint.run("nope"));
  }

  static Table table(String location, int rows) throws IOException {
    return table(location, rows, 2);
  }

  static Table table(String location, int rows, int formatVersion) throws IOException {
    Table table =
        new HadoopTables(new Configuration())
            .create(SCHEMA, PartitionSpec.unpartitioned(), Map.of(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion)), location);
    OutputFile out = table.io().newOutputFile(location + "/data/f0.parquet");
    FileAppender<Record> appender =
        Parquet.write(out).schema(SCHEMA).createWriterFunc(type -> GenericParquetWriter.create(SCHEMA, type)).build();
    try (appender) {
      for (int i = 0; i < rows; i++) {
        GenericRecord r = GenericRecord.create(SCHEMA);
        r.setField("id", (long) i);
        r.setField("name", "n" + i);
        r.setField("v", i * 0.5);
        appender.add(r);
      }
    }
    DataFile file =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withInputFile(out.toInputFile())
            .withMetrics(appender.metrics())
            .withFormat(FileFormat.PARQUET)
            .build();
    table.newAppend().appendFile(file).commit();
    return table;
  }
}
