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
import java.util.Set;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * What a table's metadata says about the maintenance it needs, read without touching any data file: its live
 * data files and the delete files of each kind that apply to them, and whether the GPU rewrite supports it.
 */
record TableProfile(
    String name,
    int formatVersion,
    long dataFiles,
    long dataBytes,
    long rows,
    long positionDeleteFiles,
    long deletionVectors,
    long equalityDeleteFiles,
    long deleteRecords,
    int partitionSpecs,
    boolean sorted,
    List<String> unsupported) {

  static TableProfile of(Table table) {
    long files = 0;
    long bytes = 0;
    long rows = 0;
    Set<String> positions = new HashSet<>();
    Set<String> vectors = new HashSet<>();
    Set<String> equality = new HashSet<>();
    long deleteRecords = 0;
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        files++;
        bytes += task.file().fileSizeInBytes();
        rows += task.file().recordCount();
        for (DeleteFile delete : task.deletes()) {
          boolean fresh;
          if (delete.content() == FileContent.EQUALITY_DELETES) {
            fresh = equality.add(delete.location());
          } else if (delete.format() == FileFormat.PUFFIN) {
            // a deletion vector is a blob of a Puffin file: count the blob (one per data file)
            fresh = vectors.add(delete.location() + "@" + delete.contentOffset());
          } else {
            fresh = positions.add(delete.location());
          }
          if (fresh) {
            deleteRecords += delete.recordCount();
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return new TableProfile(
        table.name(),
        TableUtil.formatVersion(table),
        files,
        bytes,
        rows,
        positions.size(),
        vectors.size(),
        equality.size(),
        deleteRecords,
        table.specs().size(),
        table.sortOrder().isSorted(),
        unsupported(table));
  }

  long deleteFiles() {
    return positionDeleteFiles + deletionVectors + equalityDeleteFiles;
  }

  /**
   * Why the GPU cannot rewrite the table as Spark's bin-pack would (the same rules as the engine's Spark rewrite
   * provider): an evolved partition spec, and column types the device writer does not write. Sorted tables use
   * {@code compact --sorted}.
   */
  static List<String> unsupported(Table table) {
    List<String> reasons = new ArrayList<>();
    if (table.specs().size() > 1) {
      reasons.add("its partition spec evolved (files of an older spec need Spark's repartitioning)");
    }
    for (Types.NestedField field : table.schema().columns()) {
      Type type = field.type();
      switch (type.typeId()) {
        case INTEGER, LONG, FLOAT, DOUBLE, DATE, TIMESTAMP, STRING -> {}
        case DECIMAL -> {
          if (((Types.DecimalType) type).precision() > 18) {
            reasons.add(field.name() + " is a decimal of over 18 digits");
          }
        }
        default -> reasons.add(field.name() + " is a " + type + " column");
      }
    }
    return reasons;
  }
}
