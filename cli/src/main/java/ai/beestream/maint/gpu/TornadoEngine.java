/*
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */
package ai.beestream.maint.gpu;

import ai.beestream.maint.Engine;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.iceberg.Table;
import org.apache.iceberg.tornadovm.CpuMergeOnReadScan;
import org.apache.iceberg.tornadovm.DeviceMergeOnReadScan;
import org.apache.iceberg.tornadovm.bench.GenerateTables;

/**
 * The engine's maintenance operations (jitIceberg's {@code iceberg-tornadovm}): {@link DeviceMergeOnReadScan} on
 * the GPU, and its CPU twin {@link CpuMergeOnReadScan} for the conversion when no GPU is usable. Every operation
 * is one Iceberg commit, validated against the snapshot it planned.
 */
public final class TornadoEngine implements Engine {
  private final boolean available = DeviceMergeOnReadScan.isAvailable();

  @Override
  public String device() {
    return available
        ? "GPU (TornadoVM + cuDF)"
        : "no usable GPU (TornadoVM, CUDA driver or libcudf missing): conversion runs on the CPU twin";
  }

  @Override
  public boolean gpu() {
    return available;
  }

  @Override
  public Map<String, Object> compact(Table table, boolean sorted) {
    requireGpu("compact");
    DeviceMergeOnReadScan scan = DeviceMergeOnReadScan.of(table);
    try {
      long start = System.nanoTime();
      DeviceMergeOnReadScan.RewriteResult r = sorted ? scan.rewriteDataFilesSorted() : scan.rewriteDataFiles();
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("seconds", seconds(start));
      out.put("data_files_removed", r.dataFilesRemoved());
      out.put("delete_files_removed", r.deleteFilesRemoved());
      out.put("data_files_added", r.dataFilesAdded());
      out.put("rows", r.rows());
      out.put("device", "gpu");
      return out;
    } finally {
      scan.close();
    }
  }

  @Override
  public Map<String, Object> convert(Table table) {
    long start = System.nanoTime();
    DeviceMergeOnReadScan.ConversionResult r;
    String device;
    if (available) {
      DeviceMergeOnReadScan scan = DeviceMergeOnReadScan.of(table);
      try {
        r = scan.convertEqualityDeletes();
      } finally {
        scan.close();
      }
      device = "gpu";
    } else {
      r = CpuMergeOnReadScan.of(table, Runtime.getRuntime().availableProcessors()).convertEqualityDeletes();
      device = "cpu-twin";
    }
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("seconds", seconds(start));
    out.put("data_files", r.dataFiles());
    out.put("equality_deletes_removed", r.equalityDeletesRemoved());
    out.put("position_deletes_replaced", r.positionDeletesReplaced());
    out.put("vectors_added", r.vectorsAdded());
    out.put("deleted_rows", r.deletedRows());
    out.put("device", device);
    return out;
  }

  @Override
  public Map<String, Object> deleteKeys(Table table, String column, Collection<?> keys) {
    requireGpu("delete-keys");
    DeviceMergeOnReadScan scan = DeviceMergeOnReadScan.of(table);
    try {
      long start = System.nanoTime();
      DeviceMergeOnReadScan.ConversionResult r = scan.deleteKeys(column, keys);
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("seconds", seconds(start));
      out.put("keys", keys.size());
      out.put("data_files", r.dataFiles());
      out.put("vectors_added", r.vectorsAdded());
      out.put("deleted_rows", r.deletedRows());
      out.put("device", "gpu");
      return out;
    } finally {
      scan.close();
    }
  }

  @Override
  public Map<String, Object> stats(Table table, String... columns) {
    requireGpu("stats");
    DeviceMergeOnReadScan scan = DeviceMergeOnReadScan.of(table);
    try {
      long start = System.nanoTime();
      Map<String, Long> ndv = scan.computeTableStats(columns);
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("seconds", seconds(start));
      ndv.forEach((c, n) -> out.put("ndv_" + c, n));
      out.put("device", "gpu");
      return out;
    } finally {
      scan.close();
    }
  }

  @Override
  public void generate(String warehouse, int files, long rowsPerFile) {
    try {
      GenerateTables.main(
          new String[] {
            warehouse,
            Integer.toString(files),
            Long.toString(rowsPerFile),
            Integer.toString(Runtime.getRuntime().availableProcessors())
          });
    } catch (Exception e) {
      throw new IllegalStateException("could not write the quickstart tables under " + warehouse, e);
    }
  }

  private void requireGpu(String command) {
    if (!available) {
      throw new IllegalStateException(
          "'" + command + "' needs a GPU and none is usable here (run 'jitmaint qualify'); "
              + "for compaction without a GPU, run Spark's CALL system.rewrite_data_files");
    }
  }

  private static double seconds(long start) {
    return Math.round((System.nanoTime() - start) / 1e7) / 100.0;
  }
}
