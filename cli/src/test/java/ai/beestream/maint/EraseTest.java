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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** {@code erase} on a v3 table, with an engine that makes the GPU engine's commits through Iceberg's own API. */
class EraseTest {
  private static final List<Object> KEYS = List.of(7L, 500L);

  @TempDir Path dir;
  private Table table;

  @BeforeEach
  void createTable() throws IOException {
    table = JitMaintTest.table(dir.resolve("t").toString(), 1000, 3);
  }

  @Test
  void removesTheFilesThatHeldErasedRows() throws IOException {
    Set<String> before = files();
    StockEngine engine = new StockEngine();

    String result = erase(engine);

    assertEquals(1, engine.replacedData.size());
    assertEquals(1, engine.replacedDeletes.size());
    assertTrue(before.containsAll(engine.replacedData));
    for (String replaced : engine.replaced()) {
      assertFalse(exists(replaced), "still stored: " + replaced);
    }
    assertTrue(result.contains("\"verified\": \"yes"), result);
    assertEquals(998, Verify.fingerprint(table).rows());
  }

  @Test
  void verificationFailsWhileAReplacedFileIsStored() {
    StockEngine engine = new StockEngine();
    engine.deleteKeys(table, "id", KEYS);
    engine.compact(table, false);
    Set<String> recorded = TableFiles.recorded(table);
    table.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1).retainLast(1).commit();

    Verify.Erasure expired = Verify.erasure(table, "id", Set.copyOf(KEYS), recorded);
    assertEquals(new Verify.Erasure(0, 0, 0, 2), expired);
    assertFalse(expired.complete());

    TableFiles.deleteUnreferenced(table, recorded);
    assertTrue(Verify.erasure(table, "id", Set.copyOf(KEYS), recorded).complete());
  }

  @Test
  void removesFilesAnEarlierCompactionLeftBehind() throws IOException {
    StockEngine earlier = new StockEngine();
    earlier.deleteKeys(table, "id", KEYS);
    earlier.compact(table, false);
    table.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1).retainLast(1).commit();
    for (String replaced : earlier.replaced()) {
      assertTrue(exists(replaced), "snapshot expiry alone now removes " + replaced);
    }

    erase(new StockEngine());

    for (String replaced : earlier.replaced()) {
      assertFalse(exists(replaced), "still stored: " + replaced);
    }
  }

  @Test
  void keepsFilesATagReferencesAndReportsTheErasureIncomplete() throws IOException {
    long tagged = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createTag("audit", tagged).commit();
    StockEngine engine = new StockEngine();

    assertThrows(IllegalStateException.class, () -> erase(engine));

    for (String data : engine.replacedData) {
      assertTrue(exists(data), "the tag's file was deleted: " + data);
    }
    for (String deletes : engine.replacedDeletes) {
      assertFalse(exists(deletes), "still stored: " + deletes);
    }
    long rows = 0;
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).useSnapshot(tagged).build()) {
      for (Record ignored : records) {
        rows++;
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    assertEquals(1000, rows);

    table.manageSnapshots().removeTag("audit").commit();
    erase(new StockEngine());
    for (String data : engine.replacedData) {
      assertFalse(exists(data), "still stored once the tag is gone: " + data);
    }
  }

  private String erase(Engine engine) throws IOException {
    Path json = dir.resolve("erase.json");
    JitMaint.erase(Args.parse("erase", "--json", json.toString()), table, "id", KEYS, engine);
    return Files.readString(json);
  }

  private boolean exists(String location) {
    return table.io().newInputFile(location).exists();
  }

  private Set<String> files() throws IOException {
    Set<String> files = new HashSet<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(t -> files.add(t.file().location()));
    }
    return files;
  }

  /** The GPU engine's two erasure commits: a row delta adding deletion vectors, and a rewrite of every file. */
  private static final class StockEngine implements Engine {
    final List<String> replacedData = new ArrayList<>();
    final List<String> replacedDeletes = new ArrayList<>();
    private int written = 0;

    List<String> replaced() {
      List<String> all = new ArrayList<>(replacedData);
      all.addAll(replacedDeletes);
      return all;
    }

    @Override
    public Map<String, Object> deleteKeys(Table table, String column, Collection<?> keys) {
      table.refresh();
      OutputFileFactory files = OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();
      BaseDVFileWriter vectors = new BaseDVFileWriter(files, path -> null);
      try (vectors;
          CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
        for (FileScanTask task : tasks) {
          long position = 0;
          try (CloseableIterable<Record> rows =
              Parquet.read(table.io().newInputFile(task.file().location()))
                  .project(table.schema())
                  .createReaderFunc(fs -> GenericParquetReaders.buildReader(table.schema(), fs))
                  .build()) {
            for (Record row : rows) {
              if (keys.contains(row.getField(column))) {
                vectors.delete(task.file().location(), position, task.spec(), task.file().partition());
              }
              position++;
            }
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      RowDelta delta = table.newRowDelta();
      vectors.result().deleteFiles().forEach(delta::addDeletes);
      delta.commit();
      return Map.of();
    }

    @Override
    public Map<String, Object> compact(Table table, boolean sorted) {
      table.refresh();
      RewriteFiles rewrite = table.newRewrite().validateFromSnapshot(table.currentSnapshot().snapshotId());
      OutputFile out =
          table.io().newOutputFile(table.location() + "/data/c" + System.nanoTime() + "-" + written++ + ".parquet");
      FileAppender<Record> appender;
      try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles();
          CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
        for (FileScanTask task : tasks) {
          rewrite.deleteFile(task.file());
          replacedData.add(task.file().location());
          for (DeleteFile delete : task.deletes()) {
            rewrite.deleteFile(delete);
            replacedDeletes.add(delete.location());
          }
        }
        appender =
            Parquet.write(out)
                .schema(table.schema())
                .createWriterFunc(type -> GenericParquetWriter.create(table.schema(), type))
                .build();
        try (appender) {
          appender.addAll(rows);
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      DataFile file =
          DataFiles.builder(table.spec())
              .withInputFile(out.toInputFile())
              .withMetrics(appender.metrics())
              .withFormat(FileFormat.PARQUET)
              .build();
      rewrite.addFile(file).commit();
      return Map.of();
    }

    @Override
    public String device() {
      return "none";
    }

    @Override
    public boolean gpu() {
      return false;
    }

    @Override
    public Map<String, Object> convert(Table table) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Map<String, Object> stats(Table table, String... columns) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void generate(String warehouse, int files, long rowsPerFile) {
      throw new UnsupportedOperationException();
    }
  }
}
