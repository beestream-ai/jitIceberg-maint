/*
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */
package ai.beestream.maint;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

/**
 * Answers a maintenance command checks against, read on the CPU with Iceberg's own record reader, never with the
 * GPU that did the work.
 */
final class Verify {
  private Verify() {}

  /** A table's rows (deletes applied) and a checksum over its numeric columns: equal before and after. */
  record Fingerprint(long rows, long checksum) {}

  static Fingerprint fingerprint(Table table) {
    table.refresh();
    List<String> numeric = new ArrayList<>();
    for (Types.NestedField f : table.schema().columns()) {
      switch (f.type().typeId()) {
        case INTEGER, LONG, FLOAT, DOUBLE, DATE, DECIMAL -> numeric.add(f.name());
        default -> {}
      }
    }
    long rows = 0;
    long sum = 0;
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).select(numeric).build()) {
      for (Record r : records) {
        rows++;
        for (String c : numeric) {
          sum += Objects.hashCode(r.getField(c)) * 31L + c.hashCode();
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return new Fingerprint(rows, sum);
  }

  /**
   * Erased keys still present: as the table reads them (deletes applied), and as its live files store them; and the
   * files the current snapshot no longer reads that are still on storage.
   */
  record Erasure(long rowsRead, long rowsStored, long deleteFilesLeft, long replacedFilesLeft) {
    boolean complete() {
      return rowsRead == 0 && rowsStored == 0 && deleteFilesLeft == 0 && replacedFilesLeft == 0;
    }
  }

  static Erasure erasure(Table table, String column, Set<Object> keys) {
    return erasure(table, column, keys, Set.of());
  }

  /** {@code recorded}: the files the table's snapshots knew before the expiry ({@link TableFiles#recorded}). */
  static Erasure erasure(Table table, String column, Set<Object> keys, Set<String> recorded) {
    table.refresh();
    long read = 0;
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).select(column).build()) {
      for (Record r : records) {
        if (keys.contains(r.getField(column))) {
          read++;
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    // physical: every live data file read as plain Parquet, no delete applied
    Schema projection = table.schema().select(column);
    long stored = 0;
    long deletesLeft = 0;
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        deletesLeft += task.deletes().size();
        try (CloseableIterable<Record> raw =
            Parquet.read(table.io().newInputFile(task.file().location()))
                .project(projection)
                .createReaderFunc(fs -> GenericParquetReaders.buildReader(projection, fs))
                .build()) {
          for (Record r : raw) {
            if (keys.contains(r.getField(column))) {
              stored++;
            }
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    Set<String> replaced = new HashSet<>(recorded);
    replaced.removeAll(TableFiles.current(table));
    long replacedLeft = replaced.parallelStream().filter(f -> table.io().newInputFile(f).exists()).count();
    return new Erasure(read, stored, deletesLeft, replacedLeft);
  }
}
